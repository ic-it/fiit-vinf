"""Text tables for the complete corpus census and broad retrieval controls."""

import gzip
import math
import statistics
from collections import Counter
from pathlib import Path

from vinf_core.files import file_hash, read_model
from vinf_core.models import VinfError

from vinf.benchmark import (
    BenchmarkProtocol,
    BenchmarkResult,
    LookupObservation,
    ReferenceDocument,
    reference_metric,
)
from vinf.corpus_analysis import CorpusAnalysis, distribution
from vinf.evaluation import ReportContext
from vinf.lucene_report import cell


def analysis_sections(root: Path):
    directory = root / "reports/evaluation"
    census = read_model(directory / "corpus.json", CorpusAnalysis)
    result = read_model(directory / "benchmark.json", BenchmarkResult)
    protocol = read_model(root / "evaluation/benchmark.json", BenchmarkProtocol)
    context = read_model(directory / "context.json", ReportContext)
    fingerprints = {p.path: p.sha256 for p in context.artifacts}
    if (
        result.comparison.old_index.sha256
        != fingerprints["data/fishbase/indexed/manifest.json"]
        or result.comparison.lucene_index.sha256
        != fingerprints["data/lucene/indexed/manifest.json"]
        or any(
            p.path in fingerprints and fingerprints[p.path] != p.sha256
            for p in census.inputs
        )
    ):
        raise VinfError(
            "Expanded evaluation inputs differ from the audited submission corpus."
        )
    if (
        result.census_sha256 != file_hash(directory / "corpus.json")
        or result.protocol_sha256 != file_hash(root / "evaluation/benchmark.json")
        or result.lookup_observations_sha256
        != file_hash(directory / "lookups.jsonl.gz")
        or result.reference_documents_sha256
        != file_hash(directory / "reference-documents.jsonl.gz")
        or result.comparison.documents != census.documents
        or result.lookup_queries != census.documents
        or len(result.comparison.cases) != len(protocol.cases)
    ):
        raise VinfError("The expanded evaluation artifacts do not match.")
    with gzip.open(directory / "reference-documents.jsonl.gz", "rt") as stream:
        documents = [ReferenceDocument.model_validate_json(line) for line in stream]
    by_id = {doc.source_id: doc for doc in documents}
    if (
        len(documents) != census.documents
        or len(by_id) != census.documents
        or sum(doc.linked for doc in documents) != census.linked
    ):
        raise VinfError(
            "The complete attribute projection is inconsistent with the census."
        )
    references = {
        case.id: {doc.source_id for doc in documents if case.reference.matches(doc)}
        for case in protocol.cases
        if case.reference
    }
    calculated = []
    for case, observed in zip(protocol.cases, result.comparison.cases, strict=True):
        if case.query != observed.query or case.question != observed.question:
            raise VinfError("A broad workload query changed after measurement.")
        if case.reference:
            for run in observed.runs:
                calculated.append(
                    reference_metric(
                        case.id,
                        run.engine,
                        run.top_source_ids,
                        references[case.id],
                        protocol.top_k,
                    )
                )
    if tuple(calculated) != result.reference_metrics:
        raise VinfError("Reference metrics disagree with the frozen ranked lists.")
    for control in result.exact_controls:
        if control.top_k != reference_metric(
            control.case_id,
            "Lucene exact fields",
            control.top_source_ids,
            references[control.case_id],
            protocol.top_k,
        ) or control.reference_documents != len(references[control.case_id]):
            raise VinfError(
                "An exact-field diagnostic has inconsistent reference metrics."
            )
    seen, lookup_totals = set(), Counter()
    with gzip.open(directory / "lookups.jsonl.gz", "rt") as stream:
        for line in stream:
            row = LookupObservation.model_validate_json(line)
            if (
                row.source_id not in by_id
                or row.scientific_name != by_id[row.source_id].scientific_name
                or row.linked != by_id[row.source_id].linked
            ):
                raise VinfError(
                    "Lookup target differs from the saved source attributes."
                )
            if row.source_id in seen:
                raise VinfError("Duplicate scientific-name lookup target.")
            seen.add(row.source_id)
            if len(row.runs) != 3 or len({r.engine for r in row.runs}) != 3:
                raise VinfError("A scientific-name target lacks an engine result.")
            for run in row.runs:
                rank = (
                    run.top_source_ids.index(row.source_id) + 1
                    if row.source_id in run.top_source_ids
                    else None
                )
                if rank != run.rank:
                    raise VinfError("Recorded lookup rank differs from its result IDs.")
                lookup_totals[run.engine, "queries"] += 1
                lookup_totals[run.engine, "first"] += int(rank == 1)
    if len(seen) != census.documents:
        raise VinfError(
            "Scientific-name observations do not cover the complete corpus."
        )
    for summary in result.lookup_summaries:
        if summary.stratum == "all" and (
            summary.queries != lookup_totals[summary.engine, "queries"]
            or not math.isclose(
                summary.hit_at_1,
                lookup_totals[summary.engine, "first"] / summary.queries,
            )
        ):
            raise VinfError("Lookup aggregate differs from frozen observations.")
    engines = tuple(r.engine for r in result.comparison.cases[0].runs)
    lines = [
        "===== Complete corpus census =====",
        "",
        f"Measured on {census.created_at.date()} by streaming all {census.documents:,} saved FishBase species, {census.linked:,} accepted links and {census.wiki_pages:,} extracted main-namespace Wikipedia pages. This is a census of the saved partial corpora, not an estimate of either complete website. Each input manifest and JSON part has a recorded SHA-256; a change during collection aborts the census.",
        "",
        "^ FishBase field ^ Present ^ Missing ^ Coverage ^",
    ]
    for field in census.fishbase_fields:
        lines.append(
            f"| {field.field} | {field.present:,} | {field.denominator - field.present:,} | {100 * field.present / field.denominator:.2f}% |"
        )
    lines += [
        "",
        "^ Wikipedia field among accepted links ^ Present ^ Missing ^ Coverage ^",
    ]
    for field in census.wikipedia_fields:
        lines.append(
            f"| {field.field} | {field.present:,} | {field.denominator - field.present:,} | {100 * field.present / field.denominator:.2f}% |"
        )
    for dimension in (
        "extraction outcomes",
        "environment combinations",
        "climate",
        "FishBase IUCN",
    ):
        lines += ["", f"^ {dimension} ^ Records ^"]
        for item in census.frequencies[dimension]:
            lines.append(f"| {cell(item.value)} | {item.count:,} |")
    families = sorted(
        (g for g in census.groups if g.dimension == "family"),
        key=lambda g: (-g.documents, g.value),
    )
    lines += [
        "",
        f"The corpus contains {len([g for g in families if g.value != 'missing']):,} explicit FishBase families. Coverage by the 15 largest family groups:",
        "",
        "^ Family ^ Source species ^ Linked ^ Link coverage ^",
    ]
    for group in families[:15]:
        lines.append(
            f"| {group.value} | {group.documents:,} | {group.linked:,} | {100 * group.linked / group.documents:.2f}% |"
        )
    lines += [
        "",
        "The archive includes every family/order/climate/environment group. Small groups should not be interpreted as stable population estimates; the crawl is not a random sample of fish species.",
        "",
        "^ Reason for no accepted link in the selected pages ^ Species ^",
    ]
    for item in census.unmatched_diagnostics:
        lines.append(f"| {item.value} | {item.count:,} |")
    lines += [
        "",
        "Name-title matching in this diagnostic uses the source scientific/common names. A matching title is evidence for review, not sufficient identity evidence. Absence from the selected blocks does not establish absence from all Wikipedia. Redirect following, synonymy and additional template support are potential follow-up work; none was silently changed during evaluation.",
        "",
        "===== What Wikipedia contributes =====",
        "",
        "^ Measurement ^ Value ^",
    ]
    for label, value in [
        ("FishBase distinct word forms", f"{census.fishbase_vocabulary:,}"),
        (
            "Wikipedia distinct word forms in indexed Wiki fields",
            f"{census.wikipedia_vocabulary:,}",
        ),
        (
            "Wikipedia word forms absent from the entire FishBase text corpus",
            f"{census.wiki_new_corpus_terms:,}",
        ),
        (
            "Mean distinct new words per linked record",
            f"{census.wiki_added_terms_per_record.total / census.linked:.2f}",
        ),
        (
            "Median / p95 distinct new words per linked record",
            f"{census.wiki_added_terms_per_record.p50:g} / {census.wiki_added_terms_per_record.p95:g}",
        ),
        ("Both conservation codes present", f"{census.conservation_both_present:,}"),
        (
            "Equal / different non-empty conservation code pairs",
            f"{census.conservation_equal:,} / {census.conservation_different:,}",
        ),
        (
            "Wiki assessment present where FishBase is missing or NE",
            f"{census.assessments_added_to_unassessed:,}",
        ),
    ]:
        lines.append(f"| {label} | {value} |")
    lines += [
        "",
        "Vocabulary uses the shared Unicode word tokenizer on names/sections versus Wiki lead/categories/authority. It is an interpretable lexical proxy, not Lucene's term dictionary or a count of new facts. Different conservation codes can reflect assessment dates/systems, revisions or linking/extraction problems; neither value is overwritten. Family checks remain unavailable and are reported above.",
        "",
        "^ Text / measurement distribution ^ N ^ Median ^ p95 ^ Minimum ^ Maximum ^",
    ]
    for label, dist in census.distributions.items():
        if dist.count:
            lines.append(
                f"| {label} | {dist.count:,} | {dist.p50:g} | {dist.p95:g} | {dist.minimum:g} | {dist.maximum:g} |"
            )
    lines += [
        "",
        "Length statistics mix the source measurement types (for example TL and SL); they are descriptive and are not a calibrated cross-species size comparison. Percentiles use linear interpolation of ordered observed values.",
        "",
        "===== Exhaustive scientific-name controls =====",
        "",
        f"Every one of the {result.lookup_queries:,} source identities is queried as its quoted scientific name on all three backends: {3 * result.lookup_queries:,} measured searches. The expected result is that exact FishBase ID. Targets are ordered by a fixed seeded hash; engine order rotates per target. Ten targets warm each backend first; then one measured invocation per target/backend includes index opening and result construction, with JVM startup excluded. Cache state is not controlled; reported p95 is across different lookup targets, not a repeated-request service guarantee.",
        "",
        "^ Backend ^ Stratum ^ Queries ^ Hit@1 ^ Hit@5 ^ Hit@10 ^ MRR@10 ^ Median ms ^ p95 ms ^",
    ]
    for row in result.lookup_summaries:
        lines.append(
            f"| {row.engine} | {row.stratum} | {row.queries:,} | {row.hit_at_1:.4f} | {row.hit_at_5:.4f} | {row.hit_at_10:.4f} | {row.mrr_at_10:.4f} | {row.latency_ms.p50:.3f} | {row.latency_ms.p95:.3f} |"
        )
    lines += [
        "",
        "These are exhaustive identity/coverage regression controls: the scientific names originate in the indexed source itself. They test neither unseen queries, spelling tolerance, synonym resolution nor semantic discovery quality. MRR@10 is the mean reciprocal target rank, with targets outside the first ten contributing zero.",
        "",
        "===== Broad workload and complete attribute reference sets =====",
        "",
        f"The frozen protocol contains {len(protocol.cases)} unique queries: 36 thematic/syntax observations and 24 classification tasks. Each backend receives one warm-up and {protocol.repetitions} measured repetitions per query, retaining the top {protocol.top_k}. The workload includes words, literal phrases, hyphens, alternatives, exclusions, long conditions and two intended negative controls. Queries were fixed before this extended run; five reuse the earlier discovery examples, so this is not a held-out test. Latency p50/p95 below describe the distribution of per-query medians.",
        "",
        "For the 24 classification tasks, reference membership is calculated for every source record from its saved environment/climate/family/IUCN attributes before retrieving rankings. The unfielded search query is deliberately compared with the requested field: a word in a bibliography or a CITES section need not satisfy the FishBase IUCN classification. These are complete operational reference sets for extracted data, not independent human judgments or biological truth. Missing classifications are not inferred. No field-filter feature was added to the old search.",
        "",
        "P@10 = matching reference IDs in the first ten / 10, with missing slots counting zero. Recall@10 = those IDs / all reference IDs; it is not recall of the complete result set. Binary nDCG@10 weights matches by 1/log2(rank+1) and divides by the ideal list for that task. Scores are macro-averaged over the 24 fixed tasks, not weighted by family size.",
        "",
        "^ Backend ^ Reference tasks ^ Mean P@10 ^ Mean Recall@10 ^ Mean nDCG@10 ^ Workload median ms ^ Workload p95 ms ^ Zero-result queries ^",
    ]
    for engine in engines:
        metrics = [m for m in result.reference_metrics if m.engine == engine]
        runs = [
            r for c in result.comparison.cases for r in c.runs if r.engine == engine
        ]
        times = distribution(r.median_ms for r in runs)
        lines.append(
            f"| {engine} | {len(metrics)} | {statistics.mean(m.precision_at_k for m in metrics):.4f} | {statistics.mean(m.recall_at_k for m in metrics):.4f} | {statistics.mean(m.ndcg_at_k for m in metrics):.4f} | {times.p50:.3f} | {times.p95:.3f} | {sum(r.total_matches == 0 for r in runs)} / {len(runs)} |"
        )
    indexed = {(m.case_id, m.engine): m for m in result.reference_metrics}
    changes = Counter()
    for case in protocol.cases:
        if case.reference:
            delta = (
                indexed[case.id, engines[2]].ndcg_at_k
                - indexed[case.id, engines[1]].ndcg_at_k
            )
            changes[
                "better" if delta > 1e-9 else "worse" if delta < -1e-9 else "equal"
            ] += 1
    lines += [
        "",
        f"Wikipedia enrichment versus Lucene FishBase-only: {changes['better']} classification tasks improve nDCG@10, {changes['worse']} worsen and {changes['equal']} tie. Improvement on these targets is not assumed. Different analyzers and per-field scoring also prevent attributing every old/new difference to the library alone.",
        "",
        "^ Reference task / requested source classification ^ Reference IDs ^ Old P@10 / nDCG ^ Lucene FishBase P@10 / nDCG ^ Enriched P@10 / nDCG ^",
    ]
    for case in protocol.cases:
        if case.reference:
            values = [indexed[case.id, e] for e in engines]
            lines.append(
                f"| {case.id}: {cell(case.question)} | {values[0].reference_documents:,} | "
                + " | ".join(
                    f"{v.precision_at_k:.2f} / {v.ndcg_at_k:.3f}" for v in values
                )
                + " |"
            )
    lines += [
        "",
        "==== Exact-field diagnostic controls ====",
        "",
        "After observing differences between text search and source classifications, the existing Lucene keyword fields were checked on every supported reference task. These are diagnostic checks, not a held-out improvement experiment. Climate has no exact keyword field and is omitted here. Equal counts plus correct top-ten results do not alone prove equality of every matching identity; the separate native audit checks all stored field values.",
        "",
        "^ Case ^ Existing keyword query ^ Matches / reference IDs ^ P@10 ^",
    ]
    for control in result.exact_controls:
        lines.append(
            f"| {control.case_id} | {cell(control.query)} | {control.total_matches:,} / {control.reference_documents:,} | {control.top_k.precision_at_k:.2f} |"
        )
    lines += [
        "",
        "For example, the word Endangered also occurs in Critically Endangered, while the reference task asks specifically for FishBase EN; iucn:EN expresses the narrower condition. Wiki text/category mentions of Serranidae can refer to a different classification than the saved FishBase family; family:Serranidae targets that FishBase attribute. A poor score against this target does not establish that the alternative source's taxonomy is biologically wrong. Scientific-name full-text matches can also occur in another species description, so an identity target need not rank first. None of the search implementations was tuned to the measured results.",
    ]
    lines += [
        "",
        "==== Every workload query ====",
        "",
        "Columns contain exact match counts and local median latency. Ordered top-ten IDs/names and the complete attribute projection needed to recompute reference sets are retained in the archive; no relevance score is assigned to the 36 unjudged workload cases.",
        "",
        "^ Case / group ^ Query ^ Old matches / ms ^ Lucene FishBase matches / ms ^ Enriched matches / ms ^",
    ]
    for case, observed in zip(protocol.cases, result.comparison.cases, strict=True):
        lines.append(
            f"| {case.id} / {case.group} | {cell(case.query)} | "
            + " | ".join(
                f"{r.total_matches:,} / {r.median_ms:.3f}" for r in observed.runs
            )
            + " |"
        )
    lines += [
        "",
        "A data-cleaning weakness is visible in the workload: the phrase life cycle matches the entire FishBase corpus. The saved More information sections retain navigation about life cycles and other topics. Such matches do not establish that each species has substantive life-cycle information. This template text should be excluded in a future extraction/index rebuild; it was retained in all compared snapshots for this evaluation.",
        "",
        "The five individually assessed discovery queries and five observed Google/FishBase controls form a separate evidence set. They are not multiplied into hundreds of independent judgments by these automatic checks. No claim of external-search superiority follows from the expanded local measurements.",
        "",
        "<code bash>",
        "uv run vinf evaluate corpus",
        "uv run vinf evaluate benchmark",
        "uv run vinf evaluate report",
        "</code>",
        "",
        "Corpus and benchmark commands require the full saved inputs. Report reproduction uses the frozen census, ranked lists, projected source attributes and compressed per-target lookup observations; it recomputes reference sets without the full corpus or JVM after dependency installation.",
        "",
    ]
    return lines
