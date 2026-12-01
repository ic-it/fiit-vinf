"""Frozen retrieval runs and explicit, evidence-based relevance judgments."""

import gzip
import io
import json
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator
from vinf_core.files import atomic_model, file_hash, read_model
from vinf_core.models import Model, VinfError
from vinf_lucene.models import (
    Comparison,
    FieldDefinition,
    IndexAudit,
    InputArtifact,
    Manifest,
)
from vinf_search.models import QueryCase, QuerySet
from vinf_spark.models import FishBaseSpecies, StageReport, WikiPage


class EvaluationCase(QueryCase):
    id: str
    task: Literal["discovery", "lookup"]
    criterion: str
    expected_source_id: str | None = None


class Protocol(Model):
    description: str
    cases: tuple[EvaluationCase, ...]

    @model_validator(mode="after")
    def check_cases(self):
        if len({case.id for case in self.cases}) != len(self.cases):
            raise ValueError("Evaluation case IDs must be unique.")
        for case in self.cases:
            if (case.task == "lookup") != bool(case.expected_source_id):
                raise ValueError("Only lookup cases require an expected FishBase ID.")
        return self


class Snapshot(Model):
    protocol_sha256: str
    evidence_sha256: str
    comparison: Comparison


class Evidence(Model):
    fishbase: FishBaseSpecies
    wikipedia: WikiPage | None = None


class Judgment(Model):
    case_id: str
    source_id: str
    relevant: bool
    reason: str = Field(min_length=20)


class Judgments(Model):
    assessed_on: date
    method: str
    labels: tuple[Judgment, ...]


class ExternalHit(Model):
    title: str
    url: str
    identified: bool
    basis: str
    destination_access: Literal["opened", "security_challenge"]


class ExternalControl(Model):
    case_id: str
    query: str
    google_search_url: str
    google_top_five_titles: tuple[str, ...]
    google: ExternalHit
    fishbase: ExternalHit


class ExternalObservations(Model):
    observed_on: date
    method: str
    controls: tuple[ExternalControl, ...]


class ReportContext(Model):
    captured_on: date
    fishbase_pages: int
    accepted_pages: int
    rejected_pages: int
    duplicate_records: int
    unique_species: int
    html_original_bytes: int
    html_gzip_bytes: int
    wiki_xml_pages: int
    wiki_main_pages: int
    wiki_candidates: int
    wiki_bzip2_bytes: int
    wiki_xml_bytes: int
    linked_species: int
    unmatched_species: int
    review_pairs: int
    family_unavailable: int
    conservation_differences: int
    old_index_bytes: int
    lucene_index_bytes: int
    index_build_seconds: float
    native_versions: str
    spark_version: str
    spark_master: str
    spark_partitions: int
    fields: tuple[FieldDefinition, ...]
    artifacts: tuple[InputArtifact, ...]


class Metric(Model):
    case_id: str
    engine: str
    metric: Literal["P@5", "Hit@1"]
    value: float
    relevant: int
    denominator: int


def collect(
    protocol_path: Path,
    old_index: Path,
    index: Path,
    fishbase: Path,
    linked: Path,
    output: Path,
):
    from vinf_lucene.comparison import compare
    from vinf_spark.selection import json_rows

    protocol = read_model(protocol_path, Protocol)
    cases = QuerySet(
        queries=tuple(
            QueryCase(**{key: getattr(case, key) for key in QueryCase.model_fields})
            for case in protocol.cases
        )
    )
    comparison = compare(old_index, index, cases, top_k=5, repetitions=5)
    wanted = {
        sid
        for case in comparison.cases
        for run in case.runs
        for sid in run.top_source_ids
    }
    wiki = {}
    for row in json_rows(linked / "records"):
        sid = row["fishbase"]["source_id"]
        if sid in wanted:
            wiki[sid] = WikiPage.model_validate(
                {key: row["wikipedia"][key] for key in WikiPage.model_fields}
            )
    output.parent.mkdir(parents=True, exist_ok=True)
    evidence_path = output.parent / "evidence.jsonl.gz"
    found = set()
    with (
        evidence_path.open("wb") as raw,
        gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as compressed,
        io.TextIOWrapper(compressed, encoding="utf-8") as stream,
    ):
        for row in json_rows(fishbase / "species"):
            fish = FishBaseSpecies.model_validate(row)
            if fish.source_id in wanted:
                stream.write(
                    Evidence(
                        fishbase=fish, wikipedia=wiki.get(fish.source_id)
                    ).model_dump_json()
                    + "\n"
                )
                found.add(fish.source_id)
    if found != wanted:
        raise VinfError("Evaluation source evidence is incomplete.")
    value = Snapshot(
        protocol_sha256=file_hash(protocol_path),
        evidence_sha256=file_hash(evidence_path),
        comparison=comparison,
    )
    atomic_model(output, value)
    capture_context(
        protocol_path.parent.parent,
        fishbase,
        linked,
        index,
        old_index,
        output.parent / "context.json",
    )
    return value


def capture_context(
    root: Path, fishbase: Path, linked: Path, index: Path, old_index: Path, output: Path
):
    from vinf_spark.selection import json_rows

    fish = read_model(fishbase / "manifest.json", StageReport)
    join = read_model(linked / "manifest.json", StageReport)
    wiki_manifest = Path(join.inputs[1]) / "manifest.json"
    wiki = read_model(wiki_manifest, StageReport)
    native = read_model(index / "manifest.json", Manifest)
    audit = read_model(root / "reports/consultation4/audit.json", IndexAudit)
    spark_audit_path = root / "reports/consultation3/audit.json"
    spark_audit = json.loads(spark_audit_path.read_text())
    if (
        audit.errors
        or not audit.lucene_check_index_clean
        or audit.lucene_manifest_sha256 != file_hash(index / "manifest.json")
        or spark_audit["fishbase_manifest_sha256"]
        != file_hash(fishbase / "manifest.json")
        or spark_audit["wikipedia_manifest_sha256"] != file_hash(wiki_manifest)
        or spark_audit["join_manifest_sha256"] != file_hash(linked / "manifest.json")
    ):
        raise VinfError(
            "Refresh the Spark/Lucene audits before collecting evaluation context."
        )
    state = json.loads(
        (Path(fish.inputs[0]).parents[1] / "crawl/state.json").read_text()
    )
    family = Counter()
    different = 0
    for row in json_rows(linked / "records"):
        family[row["family_check"]] += 1
        a = row["fishbase"]["record"].get("iucn_code")
        b = row["wikipedia"].get("status")
        different += int(bool(a and b and a != b))
    paths = (
        fishbase / "manifest.json",
        wiki_manifest,
        linked / "manifest.json",
        old_index / "manifest.json",
        index / "manifest.json",
        spark_audit_path,
        root / "reports/consultation4/audit.json",
    )
    value = ReportContext(
        captured_on=date.today(),
        fishbase_pages=fish.rows,
        accepted_pages=fish.counts["accepted"],
        rejected_pages=fish.counts["rejected"],
        duplicate_records=fish.counts["duplicates"],
        unique_species=fish.counts["unique_species"],
        html_original_bytes=state["html_bytes"],
        html_gzip_bytes=state["stored_html_bytes"],
        wiki_xml_pages=spark_audit["xml_pages"],
        wiki_main_pages=wiki.rows,
        wiki_candidates=join.counts["wiki_species_candidates"],
        wiki_bzip2_bytes=spark_audit["xml_bzip2_bytes"],
        wiki_xml_bytes=spark_audit["xml_original_bytes"],
        linked_species=join.rows,
        unmatched_species=join.counts["unmatched_species"],
        review_pairs=join.counts["ambiguous_candidates"]
        + join.counts["taxonomy_conflicts"],
        family_unavailable=family["not_available"],
        conservation_differences=different,
        old_index_bytes=audit.old_index_payload_bytes,
        lucene_index_bytes=native.index_bytes,
        index_build_seconds=native.elapsed_seconds,
        native_versions=f"PyLucene {native.pylucene_version} / Lucene {native.lucene_version} / Java {native.java_version}",
        spark_version=fish.spark_version,
        spark_master=fish.master,
        spark_partitions=fish.partitions,
        fields=native.fields,
        artifacts=tuple(
            InputArtifact(path=str(path.relative_to(root)), sha256=file_hash(path))
            for path in paths
        ),
    )
    atomic_model(output, value)
    return value


def assess(protocol: Protocol, snapshot: Snapshot, judgments: Judgments):
    if snapshot.comparison.top_k != 5:
        raise VinfError("This evaluation requires top-five result snapshots.")
    labels = {}
    cases = {case.id: case for case in protocol.cases}
    for label in judgments.labels:
        key = label.case_id, label.source_id
        if key in labels or label.case_id not in cases:
            raise VinfError(f"Duplicate or unknown relevance label: {key}")
        if cases[label.case_id].task != "discovery":
            raise VinfError(
                "Known-item controls use expected IDs, not relevance labels."
            )
        labels[key] = label.relevant
    if len(protocol.cases) != len(snapshot.comparison.cases):
        raise VinfError("The result snapshot does not match the protocol.")
    used = set()
    metrics = []
    for case, result in zip(protocol.cases, snapshot.comparison.cases, strict=True):
        if case.query != result.query or case.question != result.question:
            raise VinfError(f"Changed query in evaluation case {case.id}.")
        for run in result.runs:
            if len(run.top_source_ids) > 5 or len(run.top_source_ids) != len(
                run.top_names
            ):
                raise VinfError("Invalid top-five result list.")
            if len(set(run.top_source_ids)) != len(run.top_source_ids):
                raise VinfError("Duplicate species in a result list.")
            if case.task == "lookup":
                relevant = int(
                    bool(run.top_source_ids)
                    and run.top_source_ids[0] == case.expected_source_id
                )
                metric, denominator = "Hit@1", 1
            else:
                relevant = 0
                for source_id in run.top_source_ids:
                    key = case.id, source_id
                    if key not in labels:
                        raise VinfError(f"Missing relevance judgment: {key}")
                    relevant += labels[key]
                    used.add(key)
                metric, denominator = "P@5", 5
            metrics.append(
                Metric(
                    case_id=case.id,
                    engine=run.engine,
                    metric=metric,
                    value=relevant / denominator,
                    relevant=relevant,
                    denominator=denominator,
                )
            )
    if used != labels.keys():
        raise VinfError("Judgments include species outside the frozen result pool.")
    return tuple(metrics)


def validate_external(protocol: Protocol, observations: ExternalObservations):
    expected = {case.id: case.query for case in protocol.cases if case.task == "lookup"}
    if len(observations.controls) != len(expected):
        raise VinfError(
            "External observations must cover every known-item control once."
        )
    found = {row.case_id: row.query for row in observations.controls}
    if found != expected:
        raise VinfError("External query texts or control IDs differ from the protocol.")
