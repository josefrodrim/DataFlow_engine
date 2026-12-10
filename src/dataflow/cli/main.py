"""``dataflow`` command-line interface.

Commands are thin adapters: they parse arguments, call the core modules and render
results. Exit codes: 0 success, 1 pipeline/quality failure, 2 usage or configuration
error.
"""

from __future__ import annotations

import functools
import json
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any

import typer
from pydantic import ValidationError
from rich.console import Console

from dataflow import __version__
from dataflow.exceptions import DataFlowError
from dataflow.log import configure_logging

app = typer.Typer(
    name="dataflow",
    help="DataFlow Engine: local-first ETL, data quality and profiling on Polars and DuckDB.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
)
console = Console()
err_console = Console(stderr=True)

DEFAULT_RUNS_DIR = Path(".dataflow/runs")


def handle_errors[**P, R](func: Callable[P, R]) -> Callable[P, R]:
    """Turn framework errors into a clean message and exit code 2."""

    @functools.wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return func(*args, **kwargs)
        except DataFlowError as exc:
            err_console.print(f"[bold red]Error:[/bold red] {exc.message}", highlight=False)
            raise typer.Exit(code=2) from exc
        except ValidationError as exc:
            problems = "; ".join(
                f"{'.'.join(map(str, e['loc'])) or 'value'}: {e['msg']}" for e in exc.errors()
            )
            err_console.print(f"[bold red]Invalid input:[/bold red] {problems}", highlight=False)
            raise typer.Exit(code=2) from exc

    return wrapper


def parse_pairs(values: list[str] | None, option: str) -> dict[str, str]:
    """Parse repeated ``key=value`` options."""
    result: dict[str, str] = {}
    for item in values or []:
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise typer.BadParameter(f"expected KEY=VALUE, got {item!r}", param_hint=option)
        result[key.strip()] = value
    return result


def write_json(payload: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    console.print(f"[dim]Wrote {path}[/dim]")


def version_callback(value: bool) -> None:
    if value:
        console.print(f"dataflow-engine {__version__}")
        raise typer.Exit()


@app.callback()
def main(
    log_level: Annotated[
        str, typer.Option(help="Logging level.", envvar="DATAFLOW_LOG_LEVEL")
    ] = "WARNING",
    log_format: Annotated[
        str, typer.Option(help="Log format: text or json.", envvar="DATAFLOW_LOG_FORMAT")
    ] = "text",
    version: Annotated[
        bool,
        typer.Option("--version", callback=version_callback, is_eager=True, help="Show version."),
    ] = False,
) -> None:
    """Configure logging for every command."""
    if log_format not in {"text", "json"}:
        raise typer.BadParameter("must be 'text' or 'json'", param_hint="--log-format")
    configure_logging(log_level, "json" if log_format == "json" else "text")


# --------------------------------------------------------------------------- init


@app.command()
@handle_errors
def init(
    directory: Annotated[Path, typer.Argument(help="Project directory.")] = Path(),
    force: Annotated[bool, typer.Option(help="Overwrite existing template files.")] = False,
    sample_rows: Annotated[
        int, typer.Option(help="Also generate sample data with this many rows (0 = skip).")
    ] = 0,
) -> None:
    """Create a starter project (pipelines/, quality/, data/, output/)."""
    from dataflow.cli.scaffold import scaffold_project

    created = scaffold_project(directory, force=force)
    for path in created:
        console.print(f"[green]created[/green] {path}")
    if sample_rows:
        from dataflow.generate import generate_all

        for kind, path in generate_all(directory / "data", sample_rows).items():
            console.print(f"[green]generated[/green] {kind}: {path}")
    console.print(f"Project ready in [bold]{directory.resolve()}[/bold]")


# ------------------------------------------------------------------- validate / run


VarOption = Annotated[
    list[str] | None, typer.Option("--var", "-v", help="Override a pipeline variable: KEY=VALUE.")
]


@app.command()
@handle_errors
def validate(
    pipeline: Annotated[Path, typer.Argument(help="Pipeline YAML file.")],
    var: VarOption = None,
) -> None:
    """Validate a pipeline file and print its execution plan."""
    from dataflow.cli.render import plan_table
    from dataflow.config import load_pipeline
    from dataflow.pipeline import build_plan

    config = load_pipeline(pipeline, parse_pairs(var, "--var"))
    plan = build_plan(config)
    console.print(plan_table(plan))
    console.print(
        f"[green]Valid[/green] pipeline [bold]{config.name}[/bold]: {len(config.sources)} sources, "
        f"{len(config.steps)} steps, {len(config.quality)} quality checks, "
        f"{len(config.sinks)} sinks (backend: {config.settings.backend})"
    )


@app.command()
@handle_errors
def run(
    pipeline: Annotated[Path, typer.Argument(help="Pipeline YAML file.")],
    var: VarOption = None,
    backend: Annotated[
        str | None, typer.Option(help="Override the backend: polars or duckdb.")
    ] = None,
    runs_dir: Annotated[
        Path, typer.Option(help="Where run summaries are stored.")
    ] = DEFAULT_RUNS_DIR,
    summary_json: Annotated[
        Path | None, typer.Option(help="Also write the run summary to this JSON file.")
    ] = None,
) -> None:
    """Execute a pipeline."""
    from dataflow.cli.render import summary_table
    from dataflow.config import load_pipeline
    from dataflow.pipeline import PipelineRunner, RunStatus, RunStore

    config = load_pipeline(pipeline, parse_pairs(var, "--var"))
    if backend is not None and backend not in {"polars", "duckdb"}:
        raise typer.BadParameter("must be 'polars' or 'duckdb'", param_hint="--backend")
    runner = PipelineRunner(config, base_dir=pipeline.resolve().parent, backend=backend)
    with console.status(f"Running pipeline {config.name}..."):
        summary = runner.run()
    console.print(summary_table(summary))
    stored = RunStore(runs_dir).save(summary)
    console.print(f"[dim]Run summary saved to {stored}[/dim]")
    if summary_json:
        write_json(summary.to_dict(), summary_json)
    if summary.status is not RunStatus.SUCCESS:
        err_console.print(f"[bold red]Pipeline failed:[/bold red] {summary.error}")
        raise typer.Exit(code=1)


# ------------------------------------------------------------- profile / quality

FormatOption = Annotated[
    str | None, typer.Option("--format", "-f", help="Input format (csv, json, jsonl, parquet).")
]
DelimiterOption = Annotated[str, typer.Option(help="CSV delimiter.")]
EncodingOption = Annotated[str, typer.Option(help="Text encoding of CSV/JSON input.")]


def _read(dataset: Path, fmt: str | None, delimiter: str, encoding: str) -> Any:
    from dataflow.io import ReadOptions, read_dataset

    return read_dataset(dataset, fmt, ReadOptions(delimiter=delimiter, encoding=encoding))


@app.command()
@handle_errors
def profile(
    dataset: Annotated[Path, typer.Argument(help="Dataset file or partitioned directory.")],
    fmt: FormatOption = None,
    delimiter: DelimiterOption = ",",
    encoding: EncodingOption = "utf-8",
    bins: Annotated[int, typer.Option(min=1, max=200, help="Histogram bins.")] = 10,
    output: Annotated[
        Path | None, typer.Option("--output", "-o", help="Write JSON profile.")
    ] = None,
) -> None:
    """Profile a dataset: statistics, quantiles, distributions, cardinality."""
    from dataflow.cli.render import print_tables, profile_tables
    from dataflow.profiling import profile_dataset

    frame = _read(dataset, fmt, delimiter, encoding)
    result = profile_dataset(frame, dataset.name, bins=bins)
    print_tables(console, profile_tables(result))
    if output:
        write_json(result.to_dict(), output)


@app.command()
@handle_errors
def quality(
    dataset: Annotated[Path, typer.Argument(help="Dataset file or partitioned directory.")],
    rules: Annotated[
        Path | None, typer.Option("--rules", "-r", help="YAML file with a 'rules' list.")
    ] = None,
    reference: Annotated[
        list[str] | None,
        typer.Option(help="Reference dataset for referential rules: NAME=PATH."),
    ] = None,
    fmt: FormatOption = None,
    delimiter: DelimiterOption = ",",
    encoding: EncodingOption = "utf-8",
    output: Annotated[
        Path | None, typer.Option("--output", "-o", help="Write JSON report.")
    ] = None,
) -> None:
    """Run data-quality rules (or baseline checks) and report the results."""
    from dataflow.cli.render import quality_table
    from dataflow.config import load_yaml
    from dataflow.exceptions import ConfigError
    from dataflow.io import read_dataset
    from dataflow.quality import parse_rules, run_quality_checks

    frame = _read(dataset, fmt, delimiter, encoding)
    rule_list = None
    if rules is not None:
        raw = load_yaml(rules).get("rules")
        if not isinstance(raw, list):
            raise ConfigError(f"{rules} must contain a 'rules' list")
        try:
            rule_list = parse_rules(raw)
        except ValidationError as exc:
            raise ConfigError(f"Invalid rules in {rules}: {exc}") from exc
    references = parse_pairs(reference, "--reference")
    report = run_quality_checks(
        frame,
        rule_list,
        dataset=dataset.name,
        reference_loader=lambda name: read_dataset(references.get(name, name)),
    )
    console.print(quality_table(report))
    if output:
        write_json(report.to_dict(), output)
    if not report.passed:
        raise typer.Exit(code=1)


@app.command()
@handle_errors
def schema(
    dataset: Annotated[Path, typer.Argument(help="Dataset file or directory.")],
    fmt: FormatOption = None,
    delimiter: DelimiterOption = ",",
    encoding: EncodingOption = "utf-8",
) -> None:
    """Print the inferred schema of a dataset without loading it fully."""
    from rich.table import Table

    from dataflow.io import ReadOptions, infer_schema

    inferred = infer_schema(dataset, fmt, ReadOptions(delimiter=delimiter, encoding=encoding))
    table = Table(title=f"Schema - {dataset.name}", header_style="bold")
    table.add_column("column")
    table.add_column("dtype")
    for name, dtype in inferred.items():
        table.add_row(name, dtype)
    console.print(table)


# --------------------------------------------------------------------------- query


@app.command()
@handle_errors
def query(
    sql: Annotated[str, typer.Argument(help="SQL query (DuckDB dialect).")],
    table: Annotated[
        list[str] | None,
        typer.Option("--table", "-t", help="Register a file as a table: NAME=PATH."),
    ] = None,
    directory: Annotated[
        Path | None,
        typer.Option("--dir", "-d", help="Register every data file in a directory by file stem."),
    ] = None,
    limit: Annotated[int | None, typer.Option(help="Maximum rows to return.")] = None,
    output: Annotated[
        Path | None,
        typer.Option("--output", "-o", help="Write the result (format from extension)."),
    ] = None,
    explain: Annotated[
        bool, typer.Option(help="Print the query plan instead of running it.")
    ] = False,
) -> None:
    """Run SQL against local files.

    Without --table/--dir, files in ./data (if present) are registered automatically.
    """
    from dataflow.cli.render import frame_table
    from dataflow.io import write_dataset
    from dataflow.sql import SQLEngine

    tables = parse_pairs(table, "--table")
    with SQLEngine() as engine:
        for name, path in tables.items():
            engine.register(name, path)
        if directory is not None:
            engine.register_directory(directory)
        elif not tables and Path("data").is_dir():
            engine.register_directory("data")
        if explain:
            console.print(engine.explain(sql))
            return
        result = engine.query(sql, limit=limit)
    console.print(frame_table(result))
    if output:
        files = write_dataset(result, output)
        console.print(f"[dim]Wrote {', '.join(map(str, files))}[/dim]")


# ------------------------------------------------------------------------ generate


@app.command()
@handle_errors
def generate(
    rows: Annotated[int, typer.Option(min=1, help="Rows for inventory and shipments.")] = 100_000,
    output: Annotated[Path, typer.Option("--output", "-o", help="Output directory.")] = Path(
        "data"
    ),
    seed: Annotated[int, typer.Option(help="Random seed (same seed, same data).")] = 42,
    fmt: Annotated[
        str, typer.Option("--format", "-f", help="csv, json, jsonl or parquet.")
    ] = "parquet",
    dirty_ratio: Annotated[
        float, typer.Option(min=0.0, max=0.5, help="Fraction of rows with injected defects.")
    ] = 0.0,
    kind: Annotated[
        list[str] | None,
        typer.Option(help="Datasets to generate (products, warehouses, inventory, shipments)."),
    ] = None,
) -> None:
    """Generate reproducible synthetic inventory and logistics datasets."""
    from dataflow.core.types import FileFormat
    from dataflow.generate import DATASET_KINDS, generate_all

    kinds = tuple(kind) if kind else DATASET_KINDS
    unknown = set(kinds) - set(DATASET_KINDS)
    if unknown:
        raise typer.BadParameter(f"unknown dataset kinds {sorted(unknown)}", param_hint="--kind")
    try:
        file_format = FileFormat(fmt)
    except ValueError:
        raise typer.BadParameter(f"unsupported format {fmt!r}", param_hint="--format") from None
    with console.status("Generating synthetic data..."):
        written = generate_all(
            output,
            rows,
            seed=seed,
            fmt=file_format,
            dirty_ratio=dirty_ratio,
            kinds=kinds,  # type: ignore[arg-type]
        )
    for name, path in written.items():
        console.print(f"[green]generated[/green] {name}: {path}")


# ----------------------------------------------------------------------- benchmark


@app.command()
@handle_errors
def benchmark(
    rows: Annotated[
        int, typer.Option(min=1_000, help="Rows in the synthetic dataset.")
    ] = 1_000_000,
    engine: Annotated[
        list[str] | None, typer.Option(help="Engines to compare (pandas, polars, duckdb).")
    ] = None,
    task: Annotated[list[str] | None, typer.Option(help="Benchmark tasks to run.")] = None,
    repeat: Annotated[int, typer.Option(min=1, max=50, help="Measured repetitions per task.")] = 3,
    warmup: Annotated[int, typer.Option(min=0, max=10, help="Unmeasured warm-up runs.")] = 1,
    seed: Annotated[int, typer.Option(help="Dataset seed.")] = 42,
    workdir: Annotated[Path, typer.Option(help="Where benchmark input files are written.")] = Path(
        ".dataflow/benchmarks"
    ),
    output: Annotated[
        Path | None, typer.Option("--output", "-o", help="Write results JSON here.")
    ] = None,
) -> None:
    """Compare Pandas, Polars and DuckDB on common ETL tasks."""
    from dataflow.benchmark import BenchmarkConfig, run_benchmark
    from dataflow.benchmark.report import results_table

    config = BenchmarkConfig(
        rows=rows,
        engines=engine or ["pandas", "polars", "duckdb"],
        tasks=task or None,
        repeat=repeat,
        warmup=warmup,
        seed=seed,
        workdir=workdir,
    )
    with console.status(f"Benchmarking {rows:,} rows..."):
        report = run_benchmark(config, progress=console.log)
    console.print(results_table(report))
    target = output or workdir / f"results-{report.run_id}.json"
    write_json(report.to_dict(), target)


# --------------------------------------------------------------------------- serve


@app.command()
@handle_errors
def serve(
    workspace: Annotated[
        Path, typer.Option(help="Directory the API may read from and write to.")
    ] = Path(),
    host: Annotated[str, typer.Option(help="Bind address.")] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=1, max=65535, help="Port.")] = 8000,
) -> None:
    """Start the REST API (requires the 'api' extra)."""
    try:
        import uvicorn

        from dataflow.api.app import create_app
    except ImportError as exc:  # pragma: no cover - depends on installed extras
        err_console.print(
            "[red]The API requires optional dependencies:[/red] pip install 'dataflow-engine[api]'"
        )
        raise typer.Exit(code=2) from exc
    uvicorn.run(create_app(workspace), host=host, port=port)
