from __future__ import annotations

import json
from pathlib import Path

import pytest
from pydantic import ValidationError
from rich.console import Console

from dataflow.benchmark import ENGINES, TASKS, BenchmarkConfig, run_benchmark
from dataflow.benchmark.report import load_reports, results_table
from dataflow.benchmark.runner import BenchmarkResult, Measurement, measure_task, prepare_inputs
from dataflow.benchmark.tasks import engine_version, get_tasks

pytest.importorskip("pandas")
pytest.importorskip("psutil")


@pytest.fixture
def inputs(tmp_path: Path) -> dict[str, str]:
    config = BenchmarkConfig(rows=3_000, workdir=tmp_path)
    paths = prepare_inputs(config)
    paths["output_parquet"] = str(tmp_path / "out.parquet")
    return paths


def test_engines_agree(inputs: dict[str, str]) -> None:
    """Every engine must return the same result size for every task."""
    for task in TASKS:
        counts = {engine: get_tasks(engine)[task](inputs) for engine in ENGINES}
        assert len(set(counts.values())) == 1, (task, counts)


def test_measure_task(inputs: dict[str, str]) -> None:
    runs = measure_task("polars", "filter_aggregate", inputs, repeat=2, warmup=0)
    assert len(runs) == 2
    for run in runs:
        assert run["seconds"] > 0
        assert run["peak_memory_bytes"] >= 0
        assert run["output_rows"] > 0


def test_run_benchmark_in_process(tmp_path: Path) -> None:
    messages: list[str] = []
    report = run_benchmark(
        BenchmarkConfig(
            rows=2_000,
            engines=["polars", "duckdb"],
            tasks=["sort", "deduplicate"],
            repeat=2,
            warmup=0,
            workdir=tmp_path,
            isolate=False,
        ),
        progress=messages.append,
    )
    assert len(report.results) == 4
    for result in report.results:
        assert result.status == "ok"
        assert result.median_seconds is not None
        assert result.throughput_rows_per_second
        assert len(result.measurements) == 2
    assert messages[0].startswith("Preparing")
    assert report.environment["versions"]["polars"]
    assert json.loads(report.to_json())["config"]["rows"] == 2_000
    (tmp_path / f"results-{report.run_id}.json").write_text(report.to_json())
    (tmp_path / "results-broken.json").write_text("{")
    assert [r.run_id for r in load_reports(tmp_path)] == [report.run_id]
    assert load_reports(tmp_path / "missing") == []
    Console(width=200, record=True).print(results_table(report))


def test_isolated_process(tmp_path: Path) -> None:
    report = run_benchmark(
        BenchmarkConfig(
            rows=1_000, engines=["polars"], tasks=["read_parquet"], repeat=1, workdir=tmp_path
        )
    )
    assert report.results[0].status == "ok"


def test_errors_and_skips(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import dataflow.benchmark.runner as runner

    monkeypatch.setattr(runner, "_engine_available", lambda engine: engine != "pandas")

    def boom(*args: object, **kwargs: object) -> list[dict[str, float]]:
        raise RuntimeError("boom")

    monkeypatch.setattr(runner, "measure_task", boom)
    report = run_benchmark(
        BenchmarkConfig(
            rows=1_000,
            engines=["pandas", "polars"],
            tasks=["sort"],
            workdir=tmp_path,
            isolate=False,
        )
    )
    statuses = {r.engine: (r.status, r.error) for r in report.results}
    assert statuses["pandas"][0] == "skipped"
    assert statuses["polars"] == ("error", "RuntimeError: boom")
    table = results_table(report)
    assert "boom" in str(table.caption)


def test_config_validation() -> None:
    with pytest.raises(ValidationError):
        BenchmarkConfig(engines=["spark"])
    with pytest.raises(ValidationError):
        BenchmarkConfig(tasks=["train_model"])
    with pytest.raises(ValidationError):
        BenchmarkConfig(rows=10)
    config = BenchmarkConfig(engines=["polars", "polars"], tasks=["sort", "sort"])
    assert config.engines == ["polars"]
    assert config.task_names == ["sort"]
    assert BenchmarkConfig().task_names == list(TASKS)


def test_result_finalize() -> None:
    empty = BenchmarkResult(engine="polars", task="sort", rows=10).finalize()
    assert empty.median_seconds is None
    single = BenchmarkResult(
        engine="polars",
        task="sort",
        rows=10,
        measurements=[
            Measurement(seconds=0.5, peak_memory_bytes=10, cpu_percent=90, output_rows=10)
        ],
    ).finalize()
    assert single.stdev_seconds == 0.0
    assert single.throughput_rows_per_second == 20


def test_engine_version() -> None:
    assert engine_version("polars")
    assert engine_version("definitely_not_installed_pkg") is None
