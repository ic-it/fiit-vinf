"""Package only the explicit final-evaluation evidence and a small native demo."""

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from vinf_core.files import file_hash

from scripts.package_lucene_demo import write_sample

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "dist/vinf_evaluation_google_20261201.zip"
FILES = (
    "evaluation/protocol.json",
    "evaluation/judgments.json",
    "evaluation/external.json",
    "evaluation/benchmark.json",
    "evaluation/google-protocol.json",
    "evaluation/google-observations.json",
    "evaluation/google-judgments.json",
    "reports/evaluation/google-local.json",
    "reports/evaluation/google-local-evidence.jsonl.gz",
    "reports/evaluation/google-metrics.json",
    "reports/evaluation/corpus.json",
    "reports/evaluation/benchmark.json",
    "reports/evaluation/reference-documents.jsonl.gz",
    "reports/evaluation/lookups.jsonl.gz",
    "reports/evaluation/expanded-audit.json",
    "reports/evaluation/local.json",
    "reports/evaluation/context.json",
    "reports/evaluation/evidence.jsonl.gz",
    "reports/evaluation/metrics.json",
    "reports/evaluation/tests.txt",
    "reports/evaluation/native-audit-output.json",
    "reports/evaluation/reproduction.json",
    "reports/consultation3/audit.json",
    "reports/consultation4/audit.json",
    "wiki/konzultacia5.dokuwiki.txt",
    "wiki/odovzdanie2.dokuwiki.txt",
    "wiki/consultation5-speaker-notes.txt",
    "wiki/google-comparison.dokuwiki.txt",
)
README = """Expanded corpus and thematic Google evaluation - 1 December 2026

Unzip vinf_source_google_20261201.zip into a clean directory, then extract this archive
into the same directory. It contains frozen results and selected source records,
not the full crawl, full Wikipedia text corpus or full indexes.

Reproduce the English text reports and metrics without Java/network after setup:
    uv sync --locked
    uv run vinf evaluate report

evaluation/ contains the protocol, explicit judgments and browser observations.
reports/evaluation/ contains the original ten-query/three-backend snapshot, 43 relevance
labels' source evidence, context/provenance, metrics, test log and reproduction
check. The gzip evidence is a copied subset, not a new crawl or extraction run.
The expanded corpus census covers every saved species and Wikipedia page. The
60-query workload includes 24 classification tasks with reference sets rebuilt
from reference-documents.jsonl.gz (all 9,724 projected source records, no full text).
lookups.jsonl.gz records every scientific-name query on all three backends.
These automatic checks do not replace independent semantic relevance judgments.
See the reports for the separate tasks, actual outcomes and limitations.

The new thematic study adds 20 Google Web observations (100 organic result items),
20 frozen enriched Lucene top-five lists and 200 explicit graded judgments. The
Google result order was captured before grading. Source-body/abstract/indexed-
extract access and unresolved items are distinguished; private opaque session
links and full copyrighted web copies are excluded. google-local-evidence.jsonl.gz
holds the saved local species packets. google-metrics.json contains 40 metric
rows with unverified-item bounds; pooled nDCG is only available for the three
complete pools. google-comparison.dokuwiki.txt explains the method and every label.
These are exploratory cross-corpus observations, not independent expert judgments
or evidence that the local system generally outperforms Google. Reporting reads
these explicit inputs and never conducts searches or creates relevance labels.

For a separate native index/search example with four real FishBase records and
three accepted Wikipedia links, use the lucene-demo directory:
    uv run python scripts/install_pylucene.py
    uv run vinf --project lucene-demo lucene build
    uv run vinf --project lucene-demo lucene query 'Aaptosyax AND grypus'

Native setup requires a C++ compiler and JDK 17; README.md describes the tested
macOS arm64/Python 3.12 environment. The build cache/SDK is not included.

Full-corpus evaluate collect requires the original full indexes, Spark snapshots
and their audits. It never submits external searches or creates relevance labels.
Google/FishBase observations are dated browser observations, not live API output.

FishBase extracts retain source URLs/attribution and their non-commercial licence.
Wikipedia extracts retain source URLs, revision/hash and CC BY-SA attribution.
"""


def main():
    import tempfile

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="evaluation-demo-") as temporary:
        demo = Path(temporary)
        write_sample(demo)
        with ZipFile(OUTPUT, "w", compression=ZIP_DEFLATED, compresslevel=9) as archive:
            for name in FILES:
                archive.write(ROOT / name, name)
            for path in sorted(demo.rglob("*")):
                if path.is_file() and path.name != ".lock":
                    archive.write(path, Path("lucene-demo") / path.relative_to(demo))
            archive.writestr("README-evaluation.txt", README)
    with ZipFile(OUTPUT) as archive:
        if archive.testzip() is not None:
            raise ValueError("Evidence archive verification failed.")
    print(f"{OUTPUT}\nBytes: {OUTPUT.stat().st_size}\nSHA-256: {file_hash(OUTPUT)}")


if __name__ == "__main__":
    main()
