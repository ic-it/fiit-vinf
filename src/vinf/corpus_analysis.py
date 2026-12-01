"""A streaming census of saved extractions and accepted entity links."""

from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

from pydantic import AwareDatetime
from vinf_core.files import atomic_model, file_hash
from vinf_core.models import Model, VinfError
from vinf_core.records import species_key
from vinf_core.text import words
from vinf_lucene.inputs import records
from vinf_lucene.models import InputArtifact
from vinf_spark.models import WikiPage
from vinf_spark.selection import json_rows


class Distribution(Model):
    count: int
    total: float
    minimum: float | None
    p50: float | None
    p95: float | None
    maximum: float | None


def distribution(values):
    ordered = sorted(values)

    def percentile(q):
        position = (len(ordered) - 1) * q
        lower = int(position)
        return ordered[lower] + (
            ordered[min(lower + 1, len(ordered) - 1)] - ordered[lower]
        ) * (position - lower)

    return Distribution(
        count=len(ordered),
        total=sum(ordered),
        minimum=ordered[0] if ordered else None,
        p50=percentile(0.5) if ordered else None,
        p95=percentile(0.95) if ordered else None,
        maximum=ordered[-1] if ordered else None,
    )


class Count(Model):
    value: str
    count: int


def counts(counter):
    return tuple(
        Count(value=str(k), count=v)
        for k, v in sorted(counter.items(), key=lambda p: (-p[1], str(p[0])))
    )


class FieldCoverage(Model):
    field: str
    denominator: int
    present: int


class GroupCoverage(Model):
    dimension: str
    value: str
    documents: int
    linked: int


class StatusDifference(Model):
    source_id: str
    name: str
    fishbase: str
    wikipedia: str
    wiki_system: str


class CorpusAnalysis(Model):
    created_at: AwareDatetime
    inputs: tuple[InputArtifact, ...]
    documents: int
    linked: int
    wiki_pages: int
    fishbase_fields: tuple[FieldCoverage, ...]
    wikipedia_fields: tuple[FieldCoverage, ...]
    groups: tuple[GroupCoverage, ...]
    frequencies: dict[str, tuple[Count, ...]]
    distributions: dict[str, Distribution]
    fishbase_vocabulary: int
    wikipedia_vocabulary: int
    wiki_new_corpus_terms: int
    wiki_added_terms_per_record: Distribution
    conservation_both_present: int
    conservation_equal: int
    conservation_different: int
    assessments_added_to_unassessed: int
    mismatch_examples: tuple[StatusDifference, ...]
    unmatched_diagnostics: tuple[Count, ...]


def artifacts(root: Path, directories: tuple[Path, ...]):
    paths = []
    for directory in directories:
        paths.append(directory / "manifest.json")
        paths.extend(sorted(directory.glob("*/part-*.json*")))
    return tuple(
        InputArtifact(path=str(p.relative_to(root)), sha256=file_hash(p)) for p in paths
    )


def census(
    root: Path,
    fishbase: Path,
    linked: Path,
    output: Path,
    progress=lambda message: None,
):
    from vinf_core.files import read_model
    from vinf_spark.models import StageReport

    join = read_model(linked / "manifest.json", StageReport)
    wikipedia = Path(join.inputs[1])
    inputs = artifacts(root, (fishbase, wikipedia, linked))
    fish_fields, wiki_fields, frequencies, groups = (
        Counter(),
        Counter(),
        defaultdict(Counter),
        defaultdict(Counter),
    )
    sizes = defaultdict(list)
    base_vocabulary, wiki_vocabulary, accepted, fish_keys, title_owners = (
        set(),
        set(),
        set(),
        {},
        defaultdict(set),
    )
    added, mismatches = [], []
    linked_count = both = same = different = gained = total = 0
    for fish, wiki in records(fishbase, linked):
        total += 1
        record, sid = fish.record, fish.source_id
        fish_keys[sid] = record.species_key
        title_owners[record.species_key].add(sid)
        if record.common_name:
            title_owners[species_key(record.common_name)].add(sid)
        fields = {
            "scientific_name": record.scientific_name,
            "common_name": record.common_name,
            "class": record.taxonomy.class_name,
            "order": record.taxonomy.order,
            "family": record.taxonomy.family,
            "environments": record.environments,
            "climate": record.climate,
            "max_length": record.max_length,
            "iucn_code": record.iucn_code,
            "distribution": record.distribution,
            "biology": record.biology,
        }
        fish_fields.update(k for k, value in fields.items() if value)
        base_words = words(
            " ".join(
                [
                    record.scientific_name,
                    record.common_name or "",
                    *(s.text for s in record.sections),
                ]
            )
        )
        base_vocabulary.update(base_words)
        sizes["FishBase text words"].append(len(base_words))
        if record.max_length:
            sizes["Maximum length, cm (mixed measurement types)"].append(
                record.max_length.centimetres
            )
        for section in record.sections:
            frequencies["sections"][section.name] += 1
        frequencies["FishBase IUCN"][record.iucn_code or "missing"] += 1
        frequencies["climate"][record.climate or "missing"] += 1
        frequencies["environment combinations"][
            " + ".join(sorted(record.environments)) or "missing"
        ] += 1
        frequencies["warnings"].update(record.warnings)
        for dimension, value in (
            ("family", record.taxonomy.family),
            ("order", record.taxonomy.order),
            ("climate", record.climate),
            ("environment", " + ".join(sorted(record.environments))),
        ):
            group = groups[dimension, value or "missing"]
            group["documents"] += 1
            group["linked"] += int(wiki is not None)
        if wiki is None:
            continue
        accepted.add(sid)
        linked_count += 1
        wiki_fields.update(
            k
            for k in (
                "description",
                "categories",
                "authority",
                "status",
                "status_system",
                "family",
                "order",
                "genus",
                "revision_id",
            )
            if getattr(wiki, k)
        )
        wiki_words = words(
            " ".join([wiki.description, *wiki.categories, wiki.authority or ""])
        )
        wiki_vocabulary.update(wiki_words)
        added.append(len(set(wiki_words) - set(base_words)))
        sizes["Wikipedia added words"].append(len(wiki_words))
        sizes["Wikipedia lead characters"].append(len(wiki.description))
        frequencies["Wikipedia status"][wiki.status or "missing"] += 1
        frequencies["Wikipedia status system"][wiki.status_system or "missing"] += 1
        frequencies["status pairs"][
            f"{record.iucn_code or 'missing'} / {wiki.status or 'missing'}"
        ] += 1
        a, b = record.iucn_code, wiki.status
        if a and b:
            both += 1
            same += int(a == b)
            different += int(a != b)
            if a != b and len(mismatches) < 12:
                mismatches.append(
                    StatusDifference(
                        source_id=sid,
                        name=record.scientific_name,
                        fishbase=a,
                        wikipedia=b,
                        wiki_system=wiki.status_system or "missing",
                    )
                )
        gained += int(a in (None, "NE") and b not in (None, "NE"))
    progress("Scanning all saved Wikipedia pages and unmatched-link reasons")
    candidate_counts, title_kinds, wiki_counts = Counter(), defaultdict(set), Counter()
    pages = 0
    for row in json_rows(wikipedia / "pages"):
        wiki = WikiPage.model_validate(row)
        pages += 1
        wiki_counts["redirect"] += int(bool(wiki.redirect))
        wiki_counts["disambiguation"] += int(wiki.disambiguation)
        if wiki.species_key and not wiki.redirect and not wiki.disambiguation:
            candidate_counts[wiki.species_key] += 1
            wiki_counts["eligible taxon candidate"] += 1
        for sid in title_owners.get(species_key(wiki.title.replace("_", " ")), ()):
            title_kinds[sid].add("redirect" if wiki.redirect else "article")
    diagnostics = Counter()
    for sid, key in fish_keys.items():
        if sid in accepted:
            continue
        if candidate_counts[key] > 1:
            reason = "multiple explicit scientific-name candidates"
        elif candidate_counts[key]:
            reason = "explicit candidate withheld from accepted links"
        elif "article" in title_kinds[sid]:
            reason = "matching source name title, no eligible matching taxon"
        elif "redirect" in title_kinds[sid]:
            reason = "matching source name redirect, no eligible matching taxon"
        else:
            reason = "no source name title or scientific key in selected pages"
        diagnostics[reason] += 1
    frequencies["Wikipedia page classes"] = wiki_counts
    for row in json_rows(fishbase / "outcomes"):
        frequencies["extraction outcomes"][f"{row['status']}: {row['reason']}"] += 1
    if (
        total != join.counts["fishbase_species"]
        or linked_count != join.rows
        or pages != read_model(wikipedia / "manifest.json", StageReport).rows
    ):
        raise VinfError("Census counts differ from the saved stage manifests.")
    if inputs != artifacts(root, (fishbase, wikipedia, linked)):
        raise VinfError("An input changed during corpus analysis.")
    result = CorpusAnalysis(
        created_at=datetime.now(UTC),
        inputs=inputs,
        documents=total,
        linked=linked_count,
        wiki_pages=pages,
        fishbase_fields=tuple(
            FieldCoverage(field=k, denominator=total, present=fish_fields[k])
            for k in fields
        ),
        wikipedia_fields=tuple(
            FieldCoverage(field=k, denominator=linked_count, present=wiki_fields[k])
            for k in (
                "description",
                "categories",
                "authority",
                "status",
                "status_system",
                "family",
                "order",
                "genus",
                "revision_id",
            )
        ),
        groups=tuple(
            GroupCoverage(dimension=k[0], value=k[1], **v)
            for k, v in sorted(groups.items())
        ),
        frequencies={k: counts(v) for k, v in frequencies.items()},
        distributions={k: distribution(v) for k, v in sizes.items()},
        fishbase_vocabulary=len(base_vocabulary),
        wikipedia_vocabulary=len(wiki_vocabulary),
        wiki_new_corpus_terms=len(wiki_vocabulary - base_vocabulary),
        wiki_added_terms_per_record=distribution(added),
        conservation_both_present=both,
        conservation_equal=same,
        conservation_different=different,
        assessments_added_to_unassessed=gained,
        mismatch_examples=tuple(mismatches),
        unmatched_diagnostics=counts(diagnostics),
    )
    atomic_model(output, result)
    return result
