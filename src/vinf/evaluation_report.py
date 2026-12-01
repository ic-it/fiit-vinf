"""Render coursework reports from frozen observations, evidence and judgments."""

import gzip
import json
import re
import statistics
from pathlib import Path

from vinf_core.files import atomic_bytes, file_hash, read_model
from vinf_core.models import VinfError

from vinf.evaluation import (
    Evidence,
    ExternalObservations,
    Judgments,
    Protocol,
    ReportContext,
    Snapshot,
    assess,
    validate_external,
)
from vinf.lucene_report import REPOSITORY, cell

SOURCE_ZIP = "vinf_source_google_20261201.zip"
EVIDENCE_ZIP = "vinf_evaluation_google_20261201.zip"


def build_reports(root: Path):
    directory = root / "reports/evaluation"
    protocol_path = root / "evaluation/protocol.json"
    protocol = read_model(protocol_path, Protocol)
    snapshot = read_model(directory / "local.json", Snapshot)
    judgments = read_model(root / "evaluation/judgments.json", Judgments)
    external = read_model(root / "evaluation/external.json", ExternalObservations)
    context = read_model(directory / "context.json", ReportContext)
    test_result = re.search(
        r"Ran (\d+) tests in [^\n]+\n\nOK(?:\s|$)",
        (directory / "tests.txt").read_text(),
    )
    if test_result is None:
        raise VinfError("A passing recorded test run is required for publication.")
    if snapshot.protocol_sha256 != file_hash(protocol_path):
        raise VinfError("The protocol changed after collection. Collect results again.")
    if snapshot.evidence_sha256 != file_hash(directory / "evidence.jsonl.gz"):
        raise VinfError("Evaluation evidence checksum mismatch.")
    fingerprints = {p.path: p.sha256 for p in context.artifacts}
    comparison = snapshot.comparison
    if (
        fingerprints["data/fishbase/indexed/manifest.json"]
        != comparison.old_index.sha256
        or fingerprints["data/lucene/indexed/manifest.json"]
        != comparison.lucene_index.sha256
        or comparison.documents != context.unique_species
    ):
        raise VinfError("The corpus context does not match the collected indexes.")
    evidence = {}
    with gzip.open(directory / "evidence.jsonl.gz", "rt") as stream:
        for line in stream:
            record = Evidence.model_validate_json(line)
            sid = record.fishbase.source_id
            if sid in evidence:
                raise VinfError(f"Duplicate evidence record: {sid}")
            evidence[sid] = record
    for result in comparison.cases:
        for run in result.runs:
            for sid, name in zip(run.top_source_ids, run.top_names, strict=True):
                if (
                    sid not in evidence
                    or evidence[sid].fishbase.record.scientific_name != name
                ):
                    raise VinfError(f"Missing or inconsistent source evidence: {sid}")
    metrics = assess(protocol, snapshot, judgments)
    validate_external(protocol, external)
    score = {(row.case_id, row.engine): row for row in metrics}
    labels = {(row.case_id, row.source_id): row for row in judgments.labels}
    engines = tuple(run.engine for run in comparison.cases[0].runs)
    lines = [
        "====== Fifth consultation - Search evaluation ======",
        "",
        "[[user:icit:start|Project]] · [[user:icit:odovzdanie2|Second submission]] · [[user:icit:konzultacia4|PyLucene design]]",
        "",
        f"Evaluation recorded on {external.observed_on}. Source: [[{REPOSITORY}|ic-it/fiit-vinf]]. The application is demonstrated through its independent Typer/Rich commands.",
        "",
        "===== Questions, criteria and measures =====",
        "",
        "This smaller assessed/external component complements the complete corpus and broad workload statistics above. Five established discovery queries test multi-condition fish-description retrieval on the same local corpus. Five known-item scientific-name controls compare our backends, Google and the native FishBase search form on queries each interface can express. The known-item controls are the five species examples already published in the first submission; they are easy positive checks, not a representative discovery benchmark.",
        "",
        "The discovery query texts are unchanged from consultation 4. Labels address the information need, not only token co-occurrence: they require facts about the returned species. Each unique species in the pooled top-five results receives one binary judgment per query, shared across all three engines. Missing support receives 0; this is not a claim that the biological property is false. Explanations and source packets are provided below/in the evidence archive.",
        "",
        judgments.method,
        "",
        "P@5 = relevant species among the first five / 5. Missing result slots would count as 0. The macro mean gives each discovery query equal weight. Hit@1 = 1 when the first known-item result identifies the requested species, otherwise 0. Google identity is assessed from the visible title/snippet; destination accessibility is a separate observation. These individually assessed queries do not supply full-corpus semantic recall or inter-assessor agreement.",
        "",
        "===== Local comparison: relevance and latency =====",
        "",
        f"All three indexes/scopes search the same {comparison.documents:,} FishBase identities. Runs are self-written BM25, Lucene using FishBase fields, and Lucene using FishBase plus Wikipedia fields. There is one warm-up followed by {comparison.repetitions} repetitions per query/backend. Times are local medians in milliseconds, including index opening and result construction, with JVM startup excluded. Cache state is not controlled; external network time is not mixed with local latency. Analysers, field statistics and phrase scoring differ between the old and new backends.",
        "",
        "^ Query ^ Self-written BM25 P@5 ^ Lucene FishBase P@5 ^ Lucene enriched P@5 ^",
    ]
    discovery = [
        (case, run)
        for case, run in zip(protocol.cases, comparison.cases, strict=True)
        if case.task == "discovery"
    ]
    for case, _ in discovery:
        lines.append(
            "| "
            + " | ".join(
                [case.id] + [f"{score[case.id, e].value:.2f}" for e in engines]
            )
            + " |"
        )
    means = [
        statistics.mean(score[case.id, engine].value for case, _ in discovery)
        for engine in engines
    ]
    lines.append(
        "| Macro mean | " + " | ".join(f"{value:.2f}" for value in means) + " |"
    )
    lines += [
        "",
        "The observed difference is limited to this small pooled sample. Wikipedia enrichment changes the ranking and improves the q1 top-five score here; most other queries already have a fully relevant top five. These measurements do not establish a general advantage over other search systems.",
        "",
    ]
    for case, result in discovery:
        lines += [
            f"==== {case.id}: {case.question} ====",
            "",
            "<code text>",
            case.query,
            "</code>",
            "",
            case.description,
            "",
            "Relevance criterion: " + case.criterion,
            "",
            "^ Engine ^ Matches ^ P@5 ^ Median ms ^ Ordered top five (FishBase ID; relevance 1/0) ^",
        ]
        for run in result.runs:
            top = "; ".join(
                f"{i}. {name} ({sid}; {int(labels[case.id, sid].relevant)})"
                for i, (sid, name) in enumerate(
                    zip(run.top_source_ids, run.top_names, strict=True), 1
                )
            )
            lines.append(
                f"| {run.engine} | {run.total_matches:,} | {score[case.id, run.engine].value:.2f} | {run.median_ms:.3f} | {cell(top)} |"
            )
        lines += ["", "^ Species / source ^ Relevant ^ Evidence-based reason ^"]
        for label in judgments.labels:
            if label.case_id != case.id:
                continue
            fish = evidence[label.source_id].fishbase
            lines.append(
                f"| [[{fish.source.url}|{fish.record.scientific_name} ({fish.source_id})]] | {int(label.relevant)} | {cell(label.reason)} |"
            )
        lines.append("")
    lines += [
        "===== Comparison with Google and native FishBase =====",
        "",
        external.method,
        "",
        "FishBase's inspected entry page offers scientific/common-name forms and specialised territory/ecosystem/topic controls. It does not expose an equivalent arbitrary Boolean full-text form for these five discovery queries. An unsupported discovery query is marked not comparable, rather than scored as zero. The following five separate name controls provide an actual native-domain comparison. These are lookup results, not substitutes for the discovery P@5 experiment.",
        "",
        "^ Control / exact query ^ Old BM25 first ID ^ Lucene FishBase first ID ^ Lucene enriched first ID ^",
    ]
    for case, result in zip(protocol.cases, comparison.cases, strict=True):
        if case.task == "lookup":
            lines.append(
                "| "
                + " | ".join(
                    [case.query]
                    + [
                        (run.top_source_ids[0] if run.top_source_ids else "none")
                        + f" (Hit@1={score[case.id, run.engine].value:.0f})"
                        for run in result.runs
                    ]
                )
                + " |"
            )
    lines += [
        "",
        "^ Exact query ^ Google first organic result ^ Native FishBase result ^ Identification at rank one (Google / FishBase) ^",
    ]
    for control in external.controls:
        google_url = (
            control.google_search_url
            if control.google.destination_access == "security_challenge"
            else control.google.url
        )
        lines.append(
            f"| {control.query} | [[{google_url}|{cell(control.google.title)}]] | [[{control.fishbase.url}|{cell(control.fishbase.title)}]] | {int(control.google.identified)} / {int(control.fishbase.identified)} |"
        )
    lines += ["", "^ System ^ Mean Hit@1 over five name controls ^"]
    for engine in engines:
        values = [
            row.value
            for row in metrics
            if row.engine == engine and row.metric == "Hit@1"
        ]
        lines.append(f"| {engine} | {statistics.mean(values):.2f} |")
    for name in ("google", "fishbase"):
        values = [int(getattr(row, name).identified) for row in external.controls]
        lines.append(f"| {name.title()} | {statistics.mean(values):.2f} |")
    lines += [
        "",
        "Google's first destination for Gadus macrocephalus (European Commission) and Plectrochilus wieneri (GBIF) presented security challenges. Their names were identifiable in the search results, but the destination contents were not inspected and no challenges were solved. The Myliobatis result opened a translated FishBase page. These observations distinguish result identification from source accessibility.",
        "",
        "^ Control ^ First five Google organic result titles, in observed order ^",
    ]
    for control in external.controls:
        lines.append(
            f"| {control.case_id} | {cell('; '.join(f'{i}. {title}' for i, title in enumerate(control.google_top_five_titles, 1)))} |"
        )
    lines += [
        "",
        "===== Interpretation and remaining limitations =====",
        "",
        "The five known-item queries succeed at rank one in all systems in this run. They do not prove equal discovery quality: Google searches the Web, FishBase searches its current catalogue, and our system searches a frozen partial collection. No external latency benchmark is claimed. The self-written index is particularly inexpensive for these tiny name lookups; Lucene's local medians are lower for the five longer discovery queries. Performance depends on query, implementation and cache state.",
        "",
        "Two q1 results illustrate semantic false positives: Symbolophorus boops matches a geographic boundary/reference wording rather than an established tropical climate; Argyropelecus lychnus matches Tropical in its common name. For q4, Neolissochilus pnar mentions another blind fish in Wikipedia, but its own FishBase short description independently confirms absent external eyes in adults. Reading the source changes the assessment; token matches alone are insufficient.",
        "",
        f"Entity-linking limitations remain separate from retrieval relevance. All {context.family_unavailable:,} accepted links have family_check=not_available: inherited Wikipedia taxonomy templates are not resolved. There are {context.conservation_differences} unequal non-empty conservation-code pairs; both sources' values are retained. The labels here do not certify every entity link. Automatic taxonomic synonym reconciliation, numerical range filters and natural-language question answering are not implemented.",
        "",
        "===== Reproduction and deliverables =====",
        "",
        f"The recorded complete suite passed {test_result[1]} tests. The refreshed native audit checked all 9,724 FishBase records, all 5,157 Wikipedia enrichments and Lucene CheckIndex without errors. Test/audit logs are included in the evidence archive.",
        "",
        "<code bash>",
        "uv run vinf spark status",
        "uv run vinf lucene status",
        "uv run vinf lucene query 'source_id:16239 AND wiki_authority:Rainboth' --limit 1 --explain",
        "uv run vinf evaluate collect",
        "uv run vinf evaluate report",
        "</code>",
        "",
        "collect reads the full saved indexes and source snapshots, executes the fixed local queries, and writes a new result snapshot plus compressed evidence. It does not query Google or FishBase. External observations and relevance labels are explicit JSON inputs, never fabricated by the metric calculator. New results outside the judged pool stop reporting until their judgments are supplied. Reporting from the included frozen snapshot/context/evidence needs no JVM or external network after Python dependencies are installed.",
        "",
        f"Frozen files: {len(judgments.labels)} query/species judgments; {len(evidence)} distinct source records including name-control results. Protocol SHA-256: ''{snapshot.protocol_sha256}''. Evidence SHA-256: ''{snapshot.evidence_sha256}''.",
        "",
        f"  * [[{REPOSITORY}|Current GitHub repository]]",
        f"  * {{{{user:icit:{SOURCE_ZIP}|Current source, documentation and tests}}}}",
        f"  * {{{{user:icit:{EVIDENCE_ZIP}|Evaluation snapshots, judgments, source evidence and offline example}}}}",
        "",
        "The full raw corpus and full indexes remain local. FishBase source extracts retain their attribution and non-commercial licence; Wikipedia extracts retain their CC BY-SA attribution and revision provenance. The source-code archive excludes the full datasets and native build cache.",
        "",
    ]
    from vinf.analysis_report import analysis_sections
    from vinf.google_report import google_sections

    position = lines.index("===== Questions, criteria and measures =====")
    lines[position:position] = analysis_sections(root)
    thematic_lines, thematic_path = google_sections(root)
    position = lines.index("===== Questions, criteria and measures =====")
    lines[position:position] = thematic_lines
    final = [
        "====== Second submission - Fish species search ======",
        "",
        f"Prepared on {external.observed_on}. [[user:icit:start|Project]] · [[user:icit:konzultacia5|Evaluation consultation]] · [[{REPOSITORY}|GitHub]]",
        "",
        "===== Goal and completed application =====",
        "",
        "Search FishBase species descriptions with words, phrases, Boolean conditions, exact fields and spelling tolerance. Wikipedia supplies additional descriptions, categories, taxonomic authority and conservation status for accepted species links. Each result remains a FishBase species record with links back to both sources. The application uses independent Python libraries and Typer/Rich commands, file storage and optional compression, without a database or graphical UI.",
        "",
        "===== Processing architecture and transition to Spark =====",
        "",
        "<code text>",
        "FishBase raw HTML.gz + catalogue -> Spark mapPartitions / FishBase REGEX profile",
        "                                -> outcomes + one species per FishBase ID",
        "Wikipedia XML.bz2 blocks         -> Spark workers / streaming REGEX extraction",
        "                                -> main-namespace page records",
        "FishBase species + Wiki pages   -> exact scientific-name DataFrame join",
        "                                -> linked / review / unmatched JSON.gz",
        "Original parsed FishBase        -> self-written positional index -> original search",
        "All species + accepted links    -> native PyLucene index -> enriched search",
        "Saved indexes + fixed queries   -> frozen evaluation -> judgments -> text reports",
        "</code>",
        "",
        f"The Spark extension reuses the first-submission FishBaseProfile and shared Pydantic DTOs. mapPartitions executes the REGEX extractor on workers; a DataFrame window chooses the newest saved page per FishBase ID, breaking ties by UUID. The measured Spark environment is {context.spark_version}, {context.spark_master}, with {context.spark_partitions} output/shuffle partitions. This is a local Spark execution, not a measured multi-machine deployment. Large extraction RDDs use DISK_ONLY; the driver collects aggregates and limited examples. Remote executors would require the same dependencies and access to source paths.",
        "",
        "===== Corpus and compression =====",
        "",
        "^ Measurement ^ Value ^",
    ]
    for label, value in [
        ("Saved FishBase HTML pages", context.fishbase_pages),
        ("Accepted summary pages", context.accepted_pages),
        ("Rejected pages", context.rejected_pages),
        ("Duplicate species records removed", context.duplicate_records),
        ("Unique FishBase species / indexed documents", context.unique_species),
        ("Original HTML body bytes", context.html_original_bytes),
        ("Gzip HTML body bytes", context.html_gzip_bytes),
        ("Selected Wikipedia XML pages, all namespaces", context.wiki_xml_pages),
        (
            "Extracted main-namespace pages, including redirects",
            context.wiki_main_pages,
        ),
        (
            "Wikipedia eligible named-taxon candidates, all organisms",
            context.wiki_candidates,
        ),
        ("Selected original bzip2 bytes", context.wiki_bzip2_bytes),
        ("Uncompressed XML bytes", context.wiki_xml_bytes),
        ("Unique accepted Wikipedia pages / linked species", context.linked_species),
        ("Unmatched species", context.unmatched_species),
        ("Review candidate pairs", context.review_pairs),
        ("Old index payload bytes", context.old_index_bytes),
        ("Lucene index payload bytes", context.lucene_index_bytes),
    ]:
        final.append(f"| {label} | {value:,} |")
    final += [
        "",
        "FishBase is a stopped partial crawl, not a complete mirror. The Wikipedia text corpus is selected original multistream blocks located through the complete title/offset index, not the entire English Wikipedia XML. Neighbouring pages are included. HTML sizes exclude crawl frontier/control files. Index payload sizes exclude manifests, source datasets and SDK/compiler dependencies. Raw/parsed streams are read in memory; index files use their native representation.",
        "",
        "===== Wikipedia extraction and cleaning =====",
        "",
        "The official English Wikipedia 20261101 multistream title/offset index was scanned for scientific/common names from the FishBase corpus. Redirect targets guided additional block selection. Exact HTTP ranges, byte counts and hashes preserve the original bzip2 members. Spark workers stream decompression, frame one XML page at a time with a 256 KiB input chunk, and use REGEX rather than an XML/HTML DOM parser or a rendering API.",
        "",
        "Extraction keeps main-namespace IDs, title, revision/time/hash and supported Speciesbox/Taxobox scientific-name fields, lead description (up to 4,000 characters), categories, authority and conservation status/system. Cleaning removes references, markup and supported nested templates, resolves link display text and normalises whitespace. This limited cleaning can lose values inside unhandled templates such as conversions. It does not reconstruct inherited taxonomy; these limits are retained rather than presented as completed features.",
        "",
        "===== Integration and conflict policy =====",
        "",
        "The join key is the explicitly extracted scientific taxon, normalised with Unicode NFKC, casefold and collapsed whitespace. Titles/common names retrieve candidates but do not establish identity. Redirects lead to article retrieval; redirect/disambiguation pages themselves are excluded from accepted candidates. Different scientific names are not silently treated as taxonomic synonyms.",
        "",
        f"Spark computes candidate counts per scientific key. Multiple candidates are marked ambiguous; differing explicit non-empty families are marked taxonomy_conflict. Other candidates are accepted. Actual result: {context.linked_species:,} links to {context.linked_species:,} unique Wikipedia pages ({100 * context.linked_species / context.unique_species:.2f}% of FishBase species), {context.unmatched_species:,} unmatched species, and four ambiguous pairs for two species. Orestias elegans has fish and plant candidates; Petrocephalus soudanensis also has two candidates with the same extracted taxon. Review and unmatched outputs are retained.",
        "",
        f"The explicit family safeguard is implemented, but family_check is not_available for all {context.family_unavailable:,} accepted links. Therefore zero reported taxonomy conflicts is not evidence that family classifications agree. Missing data remains unknown. Conservation-code differences ({context.conservation_differences} pairs with both values present) are retained as separate FishBase/Wikipedia values and are not automatically adjudicated. Source system, page/revision/hash and URLs support review. This is a deterministic linking rule with known limitations, not a taxonomic authority.",
        "",
        "The Lucene builder indexes every FishBase species and adds Wikipedia only for accepted links. Wikipedia lead, categories and authority enrich full-text retrieval; its status supplies a separate exact filter. Scientific names establish identity; page IDs, revisions and content hashes preserve provenance. Source-specific statuses are not overwritten. Source snapshots are immutable inputs to indexing.",
        "",
        "===== PyLucene schema and query behaviour =====",
        "",
        f"{context.native_versions}. This is native JCC/JNI access to Lucene IndexWriter, FSDirectory and IndexSearcher. Measured index construction took {context.index_build_seconds:.3f} seconds, excluding native dependency installation. StandardAnalyzer lowercases/tokenises without stemming or stop-word removal. Exact fields use KeywordAnalyzer. BM25 uses k1=1.2 and b=0.75. Each source text is stored once in its own field, without a duplicate aggregate fulltext field.",
        "",
        "^ Field ^ Lucene type ^ Stored ^ Reason ^",
    ]
    for field in context.fields:
        final.append(
            f"| {field.name} | {field.kind} | {'yes' if field.stored else 'no'} | {cell(field.reason)} |"
        )
    final += [
        "",
        "Default search uses implicit AND. Supported queries include Boolean groups/exclusions, positional PhraseQuery, FuzzyQuery and exact keyword fields. Phrases follow analysed token positions and ignore analysed punctuation; the original backend retains stricter literal phrases. Fuzzy search tolerates spelling edits, not biological synonyms. Numeric range filters are not implemented; Range is an example in the assignment's query-type list. Explicit field prefixes select that field, while --scope controls only the default text fields.",
        "",
        "<code bash>",
        "uv run vinf lucene query 'marine (Pacific OR Atlantic) -freshwater'",
        "uv run vinf lucene query '\"coral reefs\"' --explain",
        "uv run vinf lucene query 'scientific_name:Aaptosyaz~1'",
        "uv run vinf lucene query 'family:Cyprinidae AND environment:freshwater'",
        "uv run vinf lucene query 'wiki_authority:Hamilton'",
        "</code>",
        "",
        "===== Evaluation: old/new index and external systems =====",
        "",
    ]
    # Keep the second submission self-contained, including all actual result tables.
    final += lines[lines.index("===== Complete corpus census =====") :]
    final += [
        "===== Verification and provenance =====",
        "",
        "The saved Spark audit compared all 9,724 deduplicated records/provenance with sequential extraction and checked all selected main-namespace XML IDs. The saved Lucene audit compared all 9,724 stored FishBase records and 5,157 Wikipedia enrichments with inputs, checked equal old/new identity sets and passed native CheckIndex. These are technical consistency checks, not a complete biological truth evaluation. Evaluation reporting verifies frozen protocol/evidence hashes, complete non-duplicated labels, source identities and corpus/index fingerprints.",
        "",
        "^ Input artifact ^ SHA-256 ^",
    ]
    for artifact in context.artifacts:
        final.append(f"| {artifact.path} | ''{artifact.sha256}'' |")
    outputs = [
        root / "wiki/konzultacia5.dokuwiki.txt",
        root / "wiki/odovzdanie2.dokuwiki.txt",
    ]
    for path, content in zip(outputs, (lines, final), strict=True):
        atomic_bytes(path, ("\n".join(content).rstrip() + "\n").encode())
    atomic_bytes(
        directory / "metrics.json",
        (json.dumps([m.model_dump() for m in metrics], indent=2) + "\n").encode(),
    )
    return (*outputs, thematic_path)
