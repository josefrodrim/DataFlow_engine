"""Benchmark report rendering and loading."""

from __future__ import annotations

import json
from pathlib import Path

from rich.table import Table

from dataflow.benchmark.runner import BenchmarkReport


def results_table(report: BenchmarkReport) -> Table:
    from dataflow.cli.render import human_bytes

    env = report.environment
    table = Table(
        title=f"Benchmark {report.run_id} - {report.config['rows']:,} rows, "
        f"{report.config['repeat']} repetitions",
        header_style="bold",
    )
    for column in (
        "task",
        "engine",
        "median (s)",
        "min (s)",
        "rows/s",
        "peak mem",
        "CPU %",
        "status",
    ):
        table.add_column(column)
    for result in sorted(report.results, key=lambda r: (r.task, r.median_seconds or float("inf"))):
        table.add_row(
            result.task,
            result.engine,
            f"{result.median_seconds:.4f}" if result.median_seconds is not None else "-",
            f"{result.min_seconds:.4f}" if result.min_seconds is not None else "-",
            f"{result.throughput_rows_per_second:,.0f}"
            if result.throughput_rows_per_second
            else "-",
            human_bytes(result.peak_memory_bytes),
            f"{result.median_cpu_percent:.0f}" if result.median_cpu_percent is not None else "-",
            result.status,
        )
    errors = [f"{r.engine}/{r.task}: {r.error}" for r in report.results if r.error]
    versions = ", ".join(f"{k} {v}" for k, v in env.get("versions", {}).items() if v)
    table.caption = (
        f"Python {env.get('python')} on {env.get('platform')} "
        f"({env.get('cpu_count')} CPUs) | {versions}"
    )
    if errors:
        table.caption += "\n" + "\n".join(errors)
    return table


def load_reports(directory: str | Path) -> list[BenchmarkReport]:
    """Load ``results-*.json`` files from ``directory`` (newest first)."""
    root = Path(directory)
    if not root.is_dir():
        return []
    reports = []
    for path in sorted(root.glob("results-*.json"), reverse=True):
        try:
            reports.append(BenchmarkReport.model_validate(json.loads(path.read_text("utf-8"))))
        except (ValueError, OSError):
            continue
    return reports
