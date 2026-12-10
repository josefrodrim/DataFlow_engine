"""Reproducible benchmark entry point (equivalent to `dataflow benchmark`).

Usage:
    uv run python benchmarks/run_benchmarks.py --rows 1000000 --repeat 5

Results are written to benchmarks/results/results-<timestamp>.json.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from rich.console import Console

from dataflow.benchmark import ENGINES, TASKS, BenchmarkConfig, run_benchmark
from dataflow.benchmark.report import results_table

HERE = Path(__file__).resolve().parent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--engine", action="append", choices=ENGINES)
    parser.add_argument("--task", action="append", choices=list(TASKS))
    args = parser.parse_args()

    console = Console()
    config = BenchmarkConfig(
        rows=args.rows,
        engines=args.engine or list(ENGINES),
        tasks=args.task,
        repeat=args.repeat,
        warmup=args.warmup,
        seed=args.seed,
        workdir=HERE / ".cache",
    )
    report = run_benchmark(config, progress=console.log)
    console.print(results_table(report))
    out = HERE / "results" / f"results-{report.run_id}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report.to_json(), encoding="utf-8")
    console.print(f"Wrote {out}")


if __name__ == "__main__":
    main()
