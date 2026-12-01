"""Broad query workloads and exhaustive scientific-name retrieval controls."""

import gzip
import hashlib
import io
import math
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

from pydantic import AwareDatetime, Field, model_validator
from vinf_core.files import atomic_model, file_hash, read_model
from vinf_core.models import Model, VinfError
from vinf_core.records import SpeciesRecord, Taxonomy
from vinf_lucene.comparison import compare, search_actions
from vinf_lucene.models import Comparison
from vinf_search.models import QueryCase, QuerySet
from vinf_spark.models import FishBaseSpecies
from vinf_spark.selection import json_rows

from vinf.corpus_analysis import CorpusAnalysis, Distribution, distribution


class ReferenceDocument(Model):
    source_id: str
    scientific_name: str
    taxonomy: Taxonomy
    environments: tuple[str, ...]
    climate: str | None
    iucn_code: str | None
    linked: bool
    source_sha256: str


class FactRule(Model):
    environments: tuple[str, ...] = ()
    exclude_environments: tuple[str, ...] = ()
    climates: tuple[str, ...] = ()
    families: tuple[str, ...] = ()
    iucn: tuple[str, ...] = ()

    def matches(self, record: SpeciesRecord | ReferenceDocument):
        return (
            set(self.environments) <= set(record.environments)
            and not set(self.exclude_environments) & set(record.environments)
            and (not self.climates or record.climate in self.climates)
            and (not self.families or record.taxonomy.family in self.families)
            and (not self.iucn or record.iucn_code in self.iucn)
        )


class BenchmarkCase(QueryCase):
    id: str
    group: str
    reference: FactRule | None = None


class BenchmarkProtocol(Model):
    description: str
    repetitions: int = Field(default=3, ge=1)
    top_k: int = Field(default=10, ge=1, le=100)
    lookup_order_seed: str = "fish-species-evaluation-20261201"
    cases: tuple[BenchmarkCase, ...]

    @model_validator(mode="after")
    def unique_ids(self):
        if not self.cases or len({c.id for c in self.cases}) != len(self.cases):
            raise ValueError("Benchmark cases require non-empty, unique IDs.")
        return self


class ReferenceMetric(Model):
    case_id: str
    engine: str
    reference_documents: int
    relevant_in_top_k: int
    precision_at_k: float
    recall_at_k: float
    ndcg_at_k: float


def reference_metric(case_id: str, engine: str, found, expected: set[str], k: int):
    if not expected or len(found) > k or len(set(found)) != len(found):
        raise VinfError("Invalid reference set or duplicate top-k identities.")
    labels = [int(sid in expected) for sid in found]
    dcg = sum(label / math.log2(rank + 2) for rank, label in enumerate(labels))
    ideal = sum(1 / math.log2(rank + 2) for rank in range(min(k, len(expected))))
    return ReferenceMetric(
        case_id=case_id,
        engine=engine,
        reference_documents=len(expected),
        relevant_in_top_k=sum(labels),
        precision_at_k=sum(labels) / k,
        recall_at_k=sum(labels) / len(expected),
        ndcg_at_k=dcg / ideal,
    )


class LookupRun(Model):
    engine: str
    rank: int | None
    total_matches: int
    elapsed_ms: float
    top_source_ids: tuple[str, ...]


class LookupObservation(Model):
    source_id: str
    scientific_name: str
    linked: bool
    query: str
    runs: tuple[LookupRun, ...]


class LookupSummary(Model):
    engine: str
    stratum: str
    queries: int
    hit_at_1: float
    hit_at_5: float
    hit_at_10: float
    mrr_at_10: float
    latency_ms: Distribution


class ExactControl(Model):
    case_id: str
    query: str
    total_matches: int
    reference_documents: int
    top_source_ids: tuple[str, ...]
    top_k: ReferenceMetric


class BenchmarkResult(Model):
    created_at: AwareDatetime
    protocol_sha256: str
    census_sha256: str
    comparison: Comparison
    reference_metrics: tuple[ReferenceMetric, ...]
    reference_documents_sha256: str
    exact_controls: tuple[ExactControl, ...]
    lookup_queries: int
    lookup_observations_sha256: str
    lookup_summaries: tuple[LookupSummary, ...]
    elapsed_seconds: float


def run_benchmark(
    root: Path,
    old_index: Path,
    new_index: Path,
    fishbase: Path,
    linked: Path,
    output: Path,
    progress=lambda message: None,
):
    started = time.monotonic()
    census_path, protocol_path = (
        root / "reports/evaluation/corpus.json",
        root / "evaluation/benchmark.json",
    )
    census = read_model(census_path, CorpusAnalysis)
    for artifact in census.inputs:
        if file_hash(root / artifact.path) != artifact.sha256:
            raise VinfError("Corpus inputs changed; collect the corpus census again.")
    protocol = read_model(protocol_path, BenchmarkProtocol)
    species = [
        FishBaseSpecies.model_validate(row) for row in json_rows(fishbase / "species")
    ]
    linked_ids = {row["fishbase"]["source_id"] for row in json_rows(linked / "records")}
    if len(species) != census.documents or len(linked_ids) != census.linked:
        raise VinfError("Benchmark input counts differ from the corpus census.")
    references = tuple(
        ReferenceDocument(
            source_id=fish.source_id,
            scientific_name=fish.record.scientific_name,
            taxonomy=fish.record.taxonomy,
            environments=fish.record.environments,
            climate=fish.record.climate,
            iucn_code=fish.record.iucn_code,
            linked=fish.source_id in linked_ids,
            source_sha256=fish.source.sha256,
        )
        for fish in species
    )
    # Freeze all reference sets before observing any ranked search result.
    expected = {
        case.id: {
            record.source_id for record in references if case.reference.matches(record)
        }
        for case in protocol.cases
        if case.reference is not None
    }
    if any(not ids for ids in expected.values()):
        raise VinfError("A structured reference task has no expected records.")
    output.parent.mkdir(parents=True, exist_ok=True)
    reference_path = output.parent / "reference-documents.jsonl.gz"
    reference_path.write_bytes(
        gzip.compress(
            (
                "\n".join(record.model_dump_json() for record in references) + "\n"
            ).encode(),
            mtime=0,
        )
    )
    queries = QuerySet(
        queries=tuple(
            QueryCase(query=c.query, question=c.question, description=c.description)
            for c in protocol.cases
        )
    )
    comparison = compare(
        old_index,
        new_index,
        queries,
        top_k=protocol.top_k,
        repetitions=protocol.repetitions,
        progress=progress,
    )
    metrics = tuple(
        reference_metric(
            case.id, run.engine, run.top_source_ids, expected[case.id], protocol.top_k
        )
        for case, result in zip(protocol.cases, comparison.cases, strict=True)
        if case.reference is not None
        for run in result.runs
    )
    from vinf_lucene.search import search

    controls = []
    for case in protocol.cases:
        rule = case.reference
        if rule is None or rule.climates:
            continue
        terms = [f"environment:{value}" for value in rule.environments]
        terms += [f"NOT environment:{value}" for value in rule.exclude_environments]
        for field, values in (("family", rule.families), ("iucn", rule.iucn)):
            if values:
                terms.append(
                    "(" + " OR ".join(f"{field}:{value}" for value in values) + ")"
                )
        query = " AND ".join(terms)
        found = search(new_index, query, limit=protocol.top_k)
        controls.append(
            ExactControl(
                case_id=case.id,
                query=query,
                total_matches=found.total_matches,
                top_source_ids=tuple(h.source_id for h in found.hits),
                reference_documents=len(expected[case.id]),
                top_k=reference_metric(
                    case.id,
                    "Lucene exact fields",
                    tuple(h.source_id for h in found.hits),
                    expected[case.id],
                    protocol.top_k,
                ),
            )
        )
    species.sort(
        key=lambda f: hashlib.sha256(
            f"{protocol.lookup_order_seed}:{f.source_id}".encode()
        ).digest()
    )
    # The complete records are not needed during query execution.
    targets = [
        (f.source_id, f.record.scientific_name, f.source_id in linked_ids)
        for f in species
    ]
    del species
    for sid, name, _ in targets[:10]:
        query = '"' + name.replace('"', '\\"') + '"'
        for _, action in search_actions(old_index, new_index, query, 10):
            action()
    output.parent.mkdir(parents=True, exist_ok=True)
    observation_path = output.parent / "lookups.jsonl.gz"
    summaries = defaultdict(list)
    with (
        observation_path.open("wb") as raw,
        gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as compressed,
        io.TextIOWrapper(compressed, encoding="utf-8") as stream,
    ):
        for number, (sid, name, is_linked) in enumerate(targets):
            query = '"' + name.replace('"', '\\"') + '"'
            actions = search_actions(old_index, new_index, query, 10)
            rotation = number % len(actions)
            observations = []
            for label, action in actions[rotation:] + actions[:rotation]:
                before = time.perf_counter()
                result = action()
                elapsed = (time.perf_counter() - before) * 1000
                ids = tuple(hit.source_id for hit in result.hits)
                rank = ids.index(sid) + 1 if sid in ids else None
                run = LookupRun(
                    engine=label,
                    rank=rank,
                    total_matches=result.total_matches,
                    elapsed_ms=round(elapsed, 4),
                    top_source_ids=ids,
                )
                observations.append(run)
                for stratum in ("all", "linked" if is_linked else "unlinked"):
                    summaries[label, stratum].append((rank, elapsed))
            stream.write(
                LookupObservation(
                    source_id=sid,
                    scientific_name=name,
                    linked=is_linked,
                    query=query,
                    runs=tuple(sorted(observations, key=lambda r: r.engine)),
                ).model_dump_json()
                + "\n"
            )
            if (number + 1) % 500 == 0 or number + 1 == len(targets):
                progress(f"Scientific-name controls {number + 1:,}/{len(targets):,}")
    aggregates = []
    for (engine, stratum), runs in sorted(summaries.items()):
        size = len(runs)
        aggregates.append(
            LookupSummary(
                engine=engine,
                stratum=stratum,
                queries=size,
                hit_at_1=sum(rank == 1 for rank, _ in runs) / size,
                hit_at_5=sum(rank is not None and rank <= 5 for rank, _ in runs) / size,
                hit_at_10=sum(rank is not None for rank, _ in runs) / size,
                mrr_at_10=sum(1 / rank for rank, _ in runs if rank) / size,
                latency_ms=distribution(elapsed for _, elapsed in runs),
            )
        )
    if comparison.documents != census.documents:
        raise VinfError("Search indexes do not match the census document count.")
    result = BenchmarkResult(
        created_at=datetime.now(UTC),
        protocol_sha256=file_hash(protocol_path),
        census_sha256=file_hash(census_path),
        comparison=comparison,
        reference_metrics=metrics,
        reference_documents_sha256=file_hash(reference_path),
        exact_controls=tuple(controls),
        lookup_queries=len(targets),
        lookup_observations_sha256=file_hash(observation_path),
        lookup_summaries=tuple(aggregates),
        elapsed_seconds=round(time.monotonic() - started, 3),
    )
    atomic_model(output, result)
    return result
