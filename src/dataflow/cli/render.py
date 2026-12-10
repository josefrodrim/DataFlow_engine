"""Rich rendering helpers for CLI output (presentation only, no business logic)."""

from __future__ import annotations

from typing import Any

import polars as pl
from rich.console import Console
from rich.table import Table

from dataflow.pipeline.dag import ExecutionPlan
from dataflow.pipeline.models import RunSummary
from dataflow.profiling.profiler import DatasetProfile
from dataflow.quality.engine import QualityReport

STATUS_STYLE = {
    "success": "green",
    "warning": "yellow",
    "failed": "red",
    "skipped": "dim",
    "pending": "dim",
    "running": "cyan",
}


def _fmt(value: Any, digits: int = 4) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return (
            f"{value:,.{digits}g}"
            if abs(value) < 1e-3 and value
            else f"{value:,.{digits}f}".rstrip("0").rstrip(".")
        )
    if isinstance(value, int) and not isinstance(value, bool):
        return f"{value:,}"
    return str(value)


def human_bytes(value: int | None) -> str:
    if value is None:
        return "-"
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            return f"{size:,.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TiB"  # pragma: no cover


def frame_table(frame: pl.DataFrame, title: str | None = None, max_rows: int = 50) -> Table:
    table = Table(title=title, show_lines=False, header_style="bold")
    for name, dtype in frame.schema.items():
        table.add_column(f"{name}\n[dim]{dtype}[/dim]", overflow="fold")
    for row in frame.head(max_rows).iter_rows():
        table.add_row(*(_fmt(v) for v in row))
    if frame.height > max_rows:
        table.caption = f"showing {max_rows} of {frame.height:,} rows"
    return table


def plan_table(plan: ExecutionPlan) -> Table:
    table = Table(title="Execution plan", header_style="bold")
    table.add_column("#", justify="right")
    table.add_column("node")
    table.add_column("depends on")
    for index, node_id in enumerate(plan.order, start=1):
        table.add_row(str(index), node_id, ", ".join(sorted(plan.dependencies[node_id])) or "-")
    return table


def summary_table(summary: RunSummary) -> Table:
    table = Table(title=f"Run {summary.run_id} - {summary.pipeline}", header_style="bold")
    for column in ("node", "status", "rows", "duration (s)", "attempts", "message"):
        table.add_column(column, overflow="fold")
    for node in summary.nodes:
        style = STATUS_STYLE.get(node.status.value, "")
        message = node.error or ""
        if not message and "quality" in node.details:
            q = node.details["quality"]
            message = f"{q['rules_passed']}/{q['rules']} rules passed"
        table.add_row(
            node.node_id,
            f"[{style}]{node.status.value}[/{style}]",
            _fmt(node.rows),
            f"{node.duration_seconds:.3f}",
            str(node.attempts),
            message,
        )
    style = STATUS_STYLE.get(summary.status.value, "")
    table.caption = (
        f"[{style}]{summary.status.value.upper()}[/{style}] in {summary.duration_seconds:.3f}s | "
        f"read {summary.rows_read:,} rows | wrote {summary.rows_written:,} rows | "
        f"{summary.throughput_rows_per_second:,.0f} rows/s | "
        f"peak RSS {human_bytes(summary.peak_memory_bytes)}"
    )
    return table


def quality_table(report: QualityReport) -> Table:
    table = Table(
        title=f"Data quality - {report.dataset} ({report.row_count:,} rows)", header_style="bold"
    )
    for column in ("rule", "severity", "status", "failed", "ratio", "message", "sample"):
        table.add_column(column, overflow="fold")
    for result in report.results:
        if result.passed:
            status = "[green]pass[/green]"
        elif result.severity == "warning":
            status = "[yellow]warn[/yellow]"
        else:
            status = "[red]fail[/red]"
        table.add_row(
            result.rule,
            result.severity,
            status,
            _fmt(result.failed_rows),
            f"{result.failure_ratio:.2%}",
            result.message,
            ", ".join(map(str, result.sample[:3])),
        )
    s = report.summary()
    table.caption = (
        f"{'PASSED' if s['passed'] else 'FAILED'}: {s['rules_passed']}/{s['rules']} rules passed, "
        f"{s['errors']} errors, {s['warnings']} warnings, score {s['score']:.2%}"
    )
    return table


def profile_tables(profile: DatasetProfile) -> list[Table]:
    overview = Table(title=f"Profile - {profile.dataset}", header_style="bold", show_header=False)
    overview.add_column("metric")
    overview.add_column("value")
    for label, value in (
        ("rows", _fmt(profile.row_count)),
        ("columns", _fmt(profile.column_count)),
        ("estimated size", human_bytes(profile.estimated_size_bytes)),
        ("duplicate rows", _fmt(profile.duplicate_rows)),
        ("missing cells", f"{profile.total_null_cells:,} ({profile.missing_cell_ratio:.2%})"),
    ):
        overview.add_row(label, value)

    columns = Table(title="Columns", header_style="bold")
    for column in (
        "column",
        "dtype",
        "nulls",
        "distinct",
        "min",
        "p50",
        "max",
        "mean",
        "std",
        "top",
    ):
        columns.add_column(column, overflow="fold")
    for col in profile.columns:
        top = ", ".join(f"{v.value}({v.count})" for v in col.top_values[:3])
        columns.add_row(
            col.name,
            col.dtype,
            f"{col.null_count:,} ({col.null_ratio:.1%})",
            _fmt(col.distinct_count),
            _fmt(col.min),
            _fmt(col.quantiles.get("p50")),
            _fmt(col.max),
            _fmt(col.mean),
            _fmt(col.std),
            top,
        )
    return [overview, columns]


def print_tables(console: Console, tables: list[Table]) -> None:
    for table in tables:
        console.print(table)
