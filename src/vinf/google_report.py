"""Recalculate and render the frozen thematic Web comparison without network access."""

import gzip
import statistics
from collections import Counter
from pathlib import Path

from vinf_core.files import atomic_bytes, atomic_model, file_hash, read_model
from vinf_core.models import Model, VinfError

from vinf.benchmark import BenchmarkResult
from vinf.evaluation import Evidence
from vinf.google_evaluation import (
    GoogleObservations,
    GradedJudgments,
    LocalPool,
    ThematicMetric,
    ThematicProtocol,
    assess_thematic,
)
from vinf.lucene_report import cell


class ThematicAssessment(Model):
    protocol_sha256: str
    local_sha256: str
    observations_sha256: str
    judgments_sha256: str
    metrics: tuple[ThematicMetric, ...]


def interval(lower, upper):
    return f"{lower:.2f}" if lower == upper else f"{lower:.2f}–{upper:.2f}"


def google_sections(root: Path):
    directory = root / "reports/evaluation"
    protocol_path = root / "evaluation/google-protocol.json"
    observations_path = root / "evaluation/google-observations.json"
    judgments_path = root / "evaluation/google-judgments.json"
    local_path = directory / "google-local.json"
    protocol = read_model(protocol_path, ThematicProtocol)
    local = read_model(local_path, LocalPool)
    google = read_model(observations_path, GoogleObservations)
    judgments = read_model(judgments_path, GradedJudgments)
    benchmark = read_model(directory / "benchmark.json", BenchmarkResult)
    if (
        local.protocol_sha256 != file_hash(protocol_path)
        or local.benchmark_sha256 != file_hash(directory / "benchmark.json")
        or local.evidence_sha256
        != file_hash(directory / "google-local-evidence.jsonl.gz")
    ):
        raise VinfError("The thematic protocol, native rankings or evidence changed.")
    evidence = {}
    with gzip.open(directory / "google-local-evidence.jsonl.gz", "rt") as stream:
        for line in stream:
            record = Evidence.model_validate_json(line)
            sid = record.fishbase.source_id
            if sid in evidence:
                raise VinfError(f"Duplicate thematic source record: {sid}")
            evidence[sid] = record
    expected = {c.query: c for c in benchmark.comparison.cases}
    wanted = set()
    for case in local.cases:
        run = next(
            r for r in expected[case.query].runs if r.engine == "Lucene enriched"
        )
        if (
            case.source_ids != run.top_source_ids[:5]
            or case.names != run.top_names[:5]
            or case.total_matches != run.total_matches
        ):
            raise VinfError("Thematic local ranks differ from the frozen benchmark.")
        for sid, name in zip(case.source_ids, case.names, strict=True):
            wanted.add(sid)
            if (
                sid not in evidence
                or evidence[sid].fishbase.record.scientific_name != name
            ):
                raise VinfError(f"Missing or inconsistent thematic evidence: {sid}")
    if evidence.keys() != wanted:
        raise VinfError("Thematic evidence includes records outside the result pool.")
    if any(c.observed_at.date() != protocol.observed_on for c in google.cases):
        raise VinfError("Google observations differ from the protocol date.")
    metrics = assess_thematic(protocol, local, google, judgments)
    assessment = ThematicAssessment(
        protocol_sha256=file_hash(protocol_path),
        local_sha256=file_hash(local_path),
        observations_sha256=file_hash(observations_path),
        judgments_sha256=file_hash(judgments_path),
        metrics=metrics,
    )
    atomic_model(directory / "google-metrics.json", assessment)
    score = {(m.case_id, m.engine): m for m in metrics}
    labels = {(j.case_id, j.item): j for j in judgments.labels}
    local_cases = {c.case_id: c for c in local.cases}
    web_cases = {c.case_id: c for c in google.cases}
    access = Counter(h.inspected for c in google.cases for h in c.hits)
    complete = tuple(
        c.id
        for c in protocol.cases
        if score[c.id, "Google Web"].pooled_ndcg is not None
    )
    lines = [
        "===== Twenty thematic Google comparisons =====",
        "",
        protocol.description,
        "",
        google.method,
        "",
        "Google received English keyword formulations, not our Boolean expressions. Both query forms are listed in the full report. These formulations were fixed once and were not tuned against Google results. Collection used Web mode (udm=web, hl=en); all 20 pages were observed signed out with Netherlands displayed in the footer. This setting is an observation, not a guarantee of geographic neutrality or repeatable live rankings.",
        "",
        "The information needs ask for named fish examples. Google returns web pages, sometimes covering many species; a local result is one combined FishBase/accepted-Wikipedia species document. A multi-species web page can fully qualify. The two corpora, document units, query syntax and inspection depth differ, so this is a task-usefulness comparison, not a controlled ranking contest.",
        "",
        judgments.method,
        "",
        "^ Grade ^ Meaning ^",
    ]
    for key, meaning in protocol.rubric.items():
        lines.append(f"| {key} | {cell(meaning)} |")
    lines += [
        "",
        protocol.metrics,
        "",
        f"Google content inspection: {access['body']} page bodies/body sections, {access['abstract']} public abstracts/previews, {access['indexed_extract']} substantive indexed extracts and {access['unavailable']} unverified items. All 100 native result positions were assessed against saved source packets ({len(evidence)} distinct species). Source URL provenance distinguishes actual browser landings from later title/publisher matches; the latter are not redirect traces. Full copyrighted web pages and opaque session links are not redistributed.",
        "",
        "Partial grades describe the inspected evidence. An abstract or extract may omit useful facts from the complete publication. The intervals below vary only the unverified items; they are not bounds on the relevance of every unread paragraph or on future Google results. Access restrictions were not bypassed. The assessment is one non-blind project pass, without independent expert labels or agreement statistics.",
        "",
        "^ System, all 20 needs ^ Fully answers ^ Partial ^ Does not answer ^ Unverified ^ Macro P@5 lower–upper ^ Hit@5 lower–upper ^",
    ]
    for engine in ("Lucene enriched", "Google Web"):
        rows = [m for m in metrics if m.engine == engine]
        values = [
            sum(getattr(m, k) for m in rows)
            for k in ("full", "partial", "off_topic", "unverified")
        ]
        precision = interval(
            statistics.mean(m.precision_lower for m in rows),
            statistics.mean(m.precision_upper for m in rows),
        )
        hit = interval(
            statistics.mean(m.hit_lower for m in rows),
            statistics.mean(m.hit_upper for m in rows),
        )
        lines.append(
            f"| {engine} | "
            + " | ".join(map(str, values))
            + f" | {precision} | {hit} |"
        )
    lines += [
        "",
        "^ Need ^ Topic ^ Lucene P@5 ^ Google P@5 lower–upper ^ Google unverified ^",
    ]
    for case in protocol.cases:
        native, web = (score[case.id, e] for e in ("Lucene enriched", "Google Web"))
        lines.append(
            f"| {case.id} | {cell(case.question)} | {native.precision_lower:.2f} | {interval(web.precision_lower, web.precision_upper)} | {web.unverified} |"
        )
    lines += [
        "",
        f"Only {len(complete)} complete pools support graded pooled nDCG@5: {', '.join(complete)}. The pool treats the ten ranked result items as distinct documents; separate publisher/abstract URLs can describe the same paper. This metric does not measure source or species diversity. Complete-case means are conditional on this access-selected subset and must not be presented as a 20-query average:",
        "",
        "^ Complete case ^ Lucene pooled nDCG@5 ^ Google pooled nDCG@5 ^",
    ]
    for cid in complete:
        lines.append(
            f"| {cid} | {score[cid, 'Lucene enriched'].pooled_ndcg:.4f} | {score[cid, 'Google Web'].pooled_ndcg:.4f} |"
        )
    if complete:
        means = [
            statistics.mean(score[cid, e].pooled_ndcg for cid in complete)
            for e in ("Lucene enriched", "Google Web")
        ]
        lines.append(
            f"| Conditional mean, {len(complete)} pools | {means[0]:.4f} | {means[1]:.4f} |"
        )
    lines += [
        "",
        "The local weaknesses are substantive: g07 rank 1 is a plankton-tow sampling statement rather than a feeding relationship; g09 rank 4 sleeps at night; g11 returns electric-catfish identities without an explicit discharge explanation; g15 often contains flood habitat and reproduction separately; g16 rank 5 is explicitly non-parasitic. This shows why Boolean word co-occurrence is not semantic question answering. Google supplies clearer electrogenesis explanations for g11 and one more fully answering result for flood-associated reproduction (g15). Its g16 results instead often concern parasites of fish, reversing the requested role.",
        "",
        "The measurements favour the specialised local collection for some fixed entity-oriented tasks, while Google also finds useful reviews and richer explanations. They do not establish that the local system is generally better than Google. The original five name controls remain a separate identity/access check; they are not the thematic experiment. Neither the parser nor the index/ranking was changed during this comparison.",
        "",
        "[[user:icit:google_comparison|Full thematic queries, criteria, all 200 ranked judgments and source/access notes]]",
        "",
    ]
    details = [
        "====== Thematic Google comparison - 1 December 2026 ======",
        "",
        "[[user:icit:start|Project]] · [[user:icit:konzultacia5|Fifth consultation]] · [[user:icit:odovzdanie2|Second submission]]",
        "",
        *lines,
        "===== Fixed queries and ranked evidence =====",
        "",
    ]
    for case in protocol.cases:
        native, web = local_cases[case.id], web_cases[case.id]
        details += [
            f"==== {case.id}: {cell(case.question)} ====",
            "",
            case.criterion,
            "",
            "<code text>",
            f"Lucene: {case.local_query}",
            f"Google: {case.google_query}",
            "</code>",
            "",
            f"Google observed at {web.observed_at.isoformat()} (UTC). [[{web.search_url}|Rerun query (live rankings can change)]]. Native total matches: {native.total_matches:,}; ranks copied unchanged from benchmark case {case.benchmark_case_id}.",
            "",
            "^ Rank ^ Local combined species document ^ Grade ^ Saved-source reason ^",
        ]
        for rank, (sid, name) in enumerate(
            zip(native.source_ids, native.names, strict=True), 1
        ):
            label = labels[case.id, f"local:{sid}"]
            packet = evidence[sid]
            link = f"[[{packet.fishbase.source.url}|{cell(name)} ({sid})]]"
            if packet.wikipedia:
                link += f"; [[{packet.wikipedia.url}|accepted Wikipedia]]"
            details.append(
                f"| {rank} | {link} | {label.grade} | {cell(label.reason)} |"
            )
        details += [
            "",
            "^ Rank ^ Observed Google title/source ^ Grade ^ Inspection and URL basis ^ Reason ^",
        ]
        for hit in web.hits:
            label = labels[case.id, f"google:{hit.rank}"]
            link = (
                f"[[{hit.source_url}|{cell(hit.title)}]]"
                if hit.source_url
                else cell(hit.title)
            )
            link += f"; {cell(hit.displayed_source)}"
            scope = cell(f"{hit.inspected}; {hit.url_basis}. {hit.access_note}")
            if hit.evidence_url:
                scope += f" [[{hit.evidence_url}|Inspected same-publication evidence]]"
            details.append(
                f"| {hit.rank} | {link} | {label.grade if label.grade is not None else 'unverified'} | {scope} | {cell(label.reason)} |"
            )
        details.append("")
    details += [
        "===== Offline reproduction =====",
        "",
        "<code bash>",
        "uv sync --locked",
        "uv run vinf evaluate report",
        "</code>",
        "",
        "Combine the current source and evidence archives. Reporting reads frozen protocol, rankings, saved source packets and explicit judgments; validates their hashes and pool membership; then recalculates metrics. It does not contact Google, assign relevance automatically or require Java. Collecting new Google results remains a separate observation step, and new ranked items require assessment.",
        "",
        "^ Thematic input ^ SHA-256 ^",
    ]
    for name in (
        protocol_path,
        observations_path,
        judgments_path,
        local_path,
        directory / "google-local-evidence.jsonl.gz",
    ):
        details.append(f"| {name.relative_to(root)} | ''{file_hash(name)}'' |")
    path = root / "wiki/google-comparison.dokuwiki.txt"
    atomic_bytes(path, ("\n".join(details).rstrip() + "\n").encode())
    return lines, path
