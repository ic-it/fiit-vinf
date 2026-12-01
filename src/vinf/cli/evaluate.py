"""Collect retrieval runs separately from reviewing and reporting relevance."""

from pathlib import Path
from typing import Annotated

import typer

from vinf.cli.common import active_project, console, guarded

app = typer.Typer(
    no_args_is_help=True,
    help="Collect frozen search runs and report explicit relevance judgments.",
)


def _root():
    project = active_project()
    return project.root if project else Path.cwd()


@app.command()
@guarded
def collect(output: Annotated[Path | None, typer.Option()] = None):
    """Run ten fixed cases on three local backends; do not contact external sites."""
    from vinf.evaluation import collect as run

    root = _root()
    project = active_project(required=True)
    result = run(
        root / "evaluation/protocol.json",
        project.resolve(project.config.indexed),
        project.resolve(project.config.lucene.indexed),
        project.resolve(project.config.lucene.fishbase),
        project.resolve(project.config.lucene.linked),
        output or root / "reports/evaluation/local.json",
    )
    console.print(
        f"Saved {len(result.comparison.cases)} cases, three backends, top five."
    )
    console.print("Review the result pool and judgments before generating the report.")


@app.command()
@guarded
def report():
    """Validate complete judgments and render English text tables without starting Java."""
    from vinf.evaluation_report import build_reports

    for path in build_reports(_root()):
        console.print(str(path), markup=False)
