"""Frozen thematic Google observations, source evidence and explicit judgments."""

import gzip
import math
from datetime import date
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, Field, model_validator
from vinf_core.files import atomic_model, file_hash, read_model
from vinf_core.models import Model, VinfError
from vinf_lucene.inputs import records

from vinf.benchmark import BenchmarkResult
from vinf.evaluation import Evidence


class ThematicCase(Model):
    id: str
    benchmark_case_id: str
    question: str
    local_query: str
    google_query: str
    criterion: str


class ThematicProtocol(Model):
    observed_on: date
    description: str
    top_k: Literal[5]
    google_mode: str
    rubric: dict[str, str]
    metrics: str
    cases: tuple[ThematicCase, ...]

    @model_validator(mode="after")
    def unique_cases(self):
        if len(self.cases) != 20 or len({c.id for c in self.cases}) != 20:
            raise ValueError("The thematic study requires 20 unique cases.")
        return self


class LocalCase(Model):
    case_id: str
    query: str
    total_matches: int
    source_ids: tuple[str, ...]
    names: tuple[str, ...]


class LocalPool(Model):
    protocol_sha256: str
    benchmark_sha256: str
    evidence_sha256: str
    cases: tuple[LocalCase, ...]


class GoogleHit(Model):
    rank: int = Field(ge=1, le=5)
    title: str
    displayed_source: str
    source_url: str | None = None
    url_basis: Literal["browser_landing", "matched_title_and_publisher", "not_resolved"]
    inspected: Literal["body", "abstract", "indexed_extract", "unavailable"]
    access_note: str
    evidence_url: str | None = None


class GoogleCase(Model):
    case_id: str
    query: str
    search_url: str
    observed_at: AwareDatetime
    signed_out: bool
    displayed_location: str
    hits: tuple[GoogleHit, ...]


class GoogleObservations(Model):
    method: str
    cases: tuple[GoogleCase, ...]


class GradedJudgment(Model):
    case_id: str
    item: str
    grade: int | None = Field(ge=0, le=2)
    reason: str = Field(min_length=30)


class GradedJudgments(Model):
    method: str
    labels: tuple[GradedJudgment, ...]


class ThematicMetric(Model):
    case_id: str
    engine: str
    full: int
    partial: int
    off_topic: int
    unverified: int
    precision_lower: float
    precision_upper: float
    hit_lower: float
    hit_upper: float
    pooled_ndcg: float | None


def metrics(case_id, engine, grades, pool):
    if len(grades) > 5:
        raise VinfError("Thematic metrics require at most five ranked items.")
    full, unknown = grades.count(2), grades.count(None)
    ndcg = None
    if None not in pool:
        dcg = sum((2**g - 1) / math.log2(rank + 2) for rank, g in enumerate(grades))
        ideal = sum(
            (2**g - 1) / math.log2(rank + 2)
            for rank, g in enumerate(sorted(pool, reverse=True)[:5])
        )
        ndcg = dcg / ideal if ideal else 0.0
    return ThematicMetric(
        case_id=case_id,
        engine=engine,
        full=full,
        partial=grades.count(1),
        off_topic=grades.count(0),
        unverified=unknown,
        precision_lower=full / 5,
        precision_upper=(full + unknown) / 5,
        hit_lower=float(full > 0),
        hit_upper=float(full + unknown > 0),
        pooled_ndcg=ndcg,
    )


def collect_local(root: Path, fishbase: Path, linked: Path):
    directory = root / "reports/evaluation"
    protocol_path = root / "evaluation/google-protocol.json"
    protocol = read_model(protocol_path, ThematicProtocol)
    benchmark_path = directory / "benchmark.json"
    benchmark = read_model(benchmark_path, BenchmarkResult)
    results = {c.query: c for c in benchmark.comparison.cases}
    cases = []
    for case in protocol.cases:
        run = next(
            r for r in results[case.local_query].runs if r.engine == "Lucene enriched"
        )
        cases.append(
            LocalCase(
                case_id=case.id,
                query=case.local_query,
                total_matches=run.total_matches,
                source_ids=run.top_source_ids[:5],
                names=run.top_names[:5],
            )
        )
    wanted = {sid for c in cases for sid in c.source_ids}
    found = set()
    evidence = []
    for fish, wiki in records(fishbase, linked):
        if fish.source_id in wanted:
            found.add(fish.source_id)
            evidence.append(Evidence(fishbase=fish, wikipedia=wiki).model_dump_json())
    if wanted != found:
        raise VinfError("Thematic local source evidence is incomplete.")
    evidence_path = directory / "google-local-evidence.jsonl.gz"
    evidence_path.write_bytes(
        gzip.compress(("\n".join(evidence) + "\n").encode(), mtime=0)
    )
    value = LocalPool(
        protocol_sha256=file_hash(protocol_path),
        benchmark_sha256=file_hash(benchmark_path),
        evidence_sha256=file_hash(evidence_path),
        cases=tuple(cases),
    )
    atomic_model(directory / "google-local.json", value)
    return value


def assess_thematic(protocol, local, google, judgments):
    cases = {c.id: c for c in protocol.cases}
    local_cases = {c.case_id: c for c in local.cases}
    web_cases = {c.case_id: c for c in google.cases}
    if (
        len(local.cases) != 20
        or len(google.cases) != 20
        or cases.keys() != local_cases.keys()
        or cases.keys() != web_cases.keys()
    ):
        raise VinfError("Thematic observations must cover every case exactly once.")
    labels = {}
    for label in judgments.labels:
        key = label.case_id, label.item
        if key in labels or label.case_id not in cases:
            raise VinfError(f"Duplicate or unknown thematic judgment: {key}")
        labels[key] = label
    used, output = set(), []
    for case in protocol.cases:
        native, web = local_cases[case.id], web_cases[case.id]
        if (
            native.query != case.local_query
            or web.query != case.google_query
            or len(native.source_ids) != len(native.names)
            or len(native.source_ids) > protocol.top_k
            or len(set(native.source_ids)) != len(native.source_ids)
            or tuple(h.rank for h in web.hits) != (1, 2, 3, 4, 5)
        ):
            raise VinfError(f"Changed query or invalid ranked list: {case.id}")
        local_keys = [f"local:{sid}" for sid in native.source_ids]
        google_keys = [f"google:{h.rank}" for h in web.hits]
        for item in local_keys + google_keys:
            if (case.id, item) not in labels:
                raise VinfError(f"Missing thematic judgment: {case.id}/{item}")
            used.add((case.id, item))
        local_grades = [labels[case.id, k].grade for k in local_keys]
        google_grades = [labels[case.id, k].grade for k in google_keys]
        if None in local_grades or any(
            (h.inspected == "unavailable") != (g is None)
            for h, g in zip(web.hits, google_grades, strict=True)
        ):
            raise VinfError("Access status and thematic judgment disagree.")
        pool = local_grades + google_grades
        output.extend(
            (
                metrics(case.id, "Lucene enriched", local_grades, pool),
                metrics(case.id, "Google Web", google_grades, pool),
            )
        )
    if used != labels.keys():
        raise VinfError("Thematic judgments include items outside the frozen pool.")
    return tuple(output)
