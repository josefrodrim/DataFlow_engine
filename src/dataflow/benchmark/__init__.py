"""Reproducible Pandas vs Polars vs DuckDB benchmarks on synthetic logistics data."""

from dataflow.benchmark.runner import (
    BenchmarkConfig,
    BenchmarkReport,
    BenchmarkResult,
    run_benchmark,
)
from dataflow.benchmark.tasks import ENGINES, TASKS

__all__ = [
    "ENGINES",
    "TASKS",
    "BenchmarkConfig",
    "BenchmarkReport",
    "BenchmarkResult",
    "run_benchmark",
]
