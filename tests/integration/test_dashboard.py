from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
pytest.importorskip("plotly")
from streamlit.testing.v1 import AppTest

from dataflow.benchmark import BenchmarkConfig, run_benchmark
from dataflow.config import parse_pipeline
from dataflow.generate import generate_all
from dataflow.pipeline import RunStore, run_pipeline

pytestmark = pytest.mark.dashboard
APP = str(Path(__file__).resolve().parents[2] / "dashboard" / "app.py")


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    generate_all(tmp_path / "data", 2_000, kinds=("inventory", "warehouses"))
    config = parse_pipeline(
        {
            "name": "dash",
            "sources": {"inv": {"path": "data/inventory.parquet"}},
            "steps": {"clean": {"input": "inv", "operations": [{"op": "limit", "n": 10}]}},
            "quality": [{"dataset": "clean", "rules": [{"type": "row_count", "min": 1}]}],
            "sinks": {"out": {"input": "clean", "path": "output/clean.csv"}},
        }
    )
    RunStore(tmp_path / ".dataflow" / "runs").save(run_pipeline(config, base_dir=tmp_path))
    report = run_benchmark(
        BenchmarkConfig(
            rows=1_000,
            engines=["polars"],
            tasks=["sort"],
            repeat=1,
            isolate=False,
            workdir=tmp_path / "bench-input",
        )
    )
    bench_dir = tmp_path / ".dataflow" / "benchmarks"
    bench_dir.mkdir(parents=True)
    (bench_dir / f"results-{report.run_id}.json").write_text(report.to_json())
    return tmp_path


@pytest.mark.parametrize("page", ["Pipelines", "Data quality", "Statistics", "Benchmarks"])
def test_pages_render(workspace: Path, page: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.argv", ["app.py", "--workspace", str(workspace)])
    app = AppTest.from_file(APP, default_timeout=60)
    app.run()
    app.sidebar.radio[0].set_value(page).run()
    assert not app.exception, app.exception


@pytest.mark.parametrize("page", ["Pipelines", "Data quality", "Statistics", "Benchmarks"])
def test_empty_workspace(tmp_path: Path, page: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.argv", ["app.py", "--workspace", str(tmp_path)])
    app = AppTest.from_file(APP, default_timeout=60)
    app.run()
    app.sidebar.radio[0].set_value(page).run()
    assert not app.exception
    assert app.info  # each page explains what to do when there is no data
