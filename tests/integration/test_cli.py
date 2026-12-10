from __future__ import annotations

import json
from pathlib import Path

import pytest
from rich.console import Console
from typer.testing import CliRunner

from dataflow.cli import main as cli_main
from dataflow.cli.main import app

runner = CliRunner()
REPO = Path(__file__).resolve().parents[2]
EXAMPLE = REPO / "examples" / "pipelines" / "inventory_etl.yaml"


@pytest.fixture(autouse=True)
def wide_console(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_main, "console", Console(width=250))
    monkeypatch.setattr(cli_main, "err_console", Console(width=250, stderr=True))


def invoke(*args: str) -> tuple[int, str]:
    result = runner.invoke(app, list(args), catch_exceptions=False)
    return result.exit_code, result.output


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    code, out = invoke("init", ".", "--sample-rows", "5000")
    assert code == 0, out
    return tmp_path


def test_version() -> None:
    code, out = invoke("--version")
    assert code == 0
    assert "dataflow-engine" in out


def test_help_lists_commands() -> None:
    code, out = invoke("--help")
    assert code == 0
    for command in (
        "init",
        "validate",
        "run",
        "profile",
        "quality",
        "query",
        "benchmark",
        "generate",
        "serve",
        "schema",
    ):
        assert command in out


def test_init_is_idempotent(project: Path) -> None:
    assert (project / "pipelines" / "example.yaml").exists()
    assert (project / "data" / "inventory.parquet").exists()
    code, out = invoke("init", ".")
    assert code == 0
    assert "created" not in out
    code, out = invoke("init", ".", "--force")
    assert "created" in out


def test_validate_and_run_starter(project: Path) -> None:
    code, out = invoke("validate", "pipelines/example.yaml")
    assert code == 0, out
    assert "Valid" in out
    code, out = invoke(
        "run", "pipelines/example.yaml", "--backend", "duckdb", "--summary-json", "summary.json"
    )
    assert code == 0, out
    summary = json.loads((project / "summary.json").read_text())
    assert summary["status"] == "success"
    assert summary["backend"] == "duckdb"
    assert (project / "output" / "stock_by_region.csv").exists()
    assert list((project / ".dataflow" / "runs").glob("*.json"))


def test_run_failure_exit_code(project: Path) -> None:
    code, out = invoke("run", "pipelines/example.yaml", "--var", "data_dir=../missing")
    assert code == 1
    assert "failed" in out.lower()


def test_run_example_pipeline(project: Path) -> None:
    code, out = invoke(
        "run",
        str(EXAMPLE),
        "--var",
        f"data_dir={project / 'data'}",
        "--var",
        f"output_dir={project / 'out'}",
    )
    assert code == 0, out
    assert (project / "out" / "regional_stock.csv").exists()
    assert (project / "out" / "enriched_inventory").is_dir()


def test_config_errors_exit_2(project: Path) -> None:
    (project / "bad.yaml").write_text("name: x\nsources: {}\n")
    code, out = invoke("validate", "bad.yaml")
    assert code == 2
    assert "Error" in out
    code, _ = invoke("validate", "missing.yaml")
    assert code == 2
    code, _ = invoke("validate", "pipelines/example.yaml", "--var", "novalue")
    assert code == 2
    code, _ = invoke("run", "pipelines/example.yaml", "--backend", "spark")
    assert code == 2
    code, _ = invoke("--log-format", "xml", "validate", "pipelines/example.yaml")
    assert code == 2


def test_profile(project: Path) -> None:
    code, out = invoke(
        "profile", "data/inventory.parquet", "--output", "profile.json", "--bins", "5"
    )
    assert code == 0, out
    payload = json.loads((project / "profile.json").read_text())
    assert payload["row_count"] == 5000
    assert "quantity" in out


def test_quality(project: Path) -> None:
    code, out = invoke("quality", "data/inventory.parquet", "--output", "q.json")
    assert code == 0, out  # baseline rules are warnings only
    rules = REPO / "examples" / "quality" / "inventory_rules.yaml"
    code, out = invoke(
        "quality",
        "data/inventory.parquet",
        "--rules",
        str(rules),
        "--reference",
        "warehouses=data/warehouses.parquet",
    )
    assert code == 0, out
    assert "PASSED" in out
    code, out = invoke(
        "generate",
        "--rows",
        "2000",
        "--dirty-ratio",
        "0.05",
        "-o",
        "dirty",
        "--kind",
        "inventory",
        "--kind",
        "warehouses",
    )
    assert code == 0, out
    code, out = invoke(
        "quality",
        "dirty/inventory.parquet",
        "--rules",
        str(rules),
        "--reference",
        "warehouses=dirty/warehouses.parquet",
    )
    assert code == 1
    assert "FAILED" in out
    (project / "norules.yaml").write_text("rules: 3\n")
    code, _ = invoke("quality", "data/inventory.parquet", "--rules", "norules.yaml")
    assert code == 2
    (project / "badrules.yaml").write_text("rules:\n  - type: nope\n")
    code, _ = invoke("quality", "data/inventory.parquet", "--rules", "badrules.yaml")
    assert code == 2


def test_query(project: Path) -> None:
    code, out = invoke("query", "SELECT COUNT(*) AS n FROM inventory")
    assert code == 0, out  # ./data registered automatically
    assert "5,000" in out
    code, out = invoke(
        "query",
        "SELECT status, COUNT(*) AS n FROM dataset GROUP BY 1",
        "--table",
        "dataset=data/inventory.parquet",
        "--output",
        "result.csv",
    )
    assert code == 0, out
    assert (project / "result.csv").exists()
    code, out = invoke("query", "SELECT * FROM inventory", "--dir", "data", "--limit", "3")
    assert code == 0
    code, out = invoke("query", "SELECT 1", "--explain", "--dir", "data")
    assert code == 0
    code, out = invoke("query", "SELECT * FROM nope")
    assert code == 2


def test_schema(project: Path) -> None:
    code, out = invoke("schema", "data/shipments.parquet")
    assert code == 0
    assert "shipped_at" in out
    assert "datetime" in out


def test_generate_formats(project: Path) -> None:
    code, out = invoke("generate", "--rows", "1000", "-o", "csvdata", "-f", "csv")
    assert code == 0, out
    assert (project / "csvdata" / "shipments.csv").exists()
    code, _ = invoke("generate", "--rows", "1000", "-f", "xlsx")
    assert code == 2
    code, _ = invoke("generate", "--rows", "1000", "--kind", "people")
    assert code == 2


def test_benchmark_cli(project: Path) -> None:
    code, out = invoke(
        "benchmark",
        "--rows",
        "2000",
        "--engine",
        "polars",
        "--engine",
        "duckdb",
        "--task",
        "filter_aggregate",
        "--repeat",
        "1",
        "--warmup",
        "0",
        "--workdir",
        "bench",
        "--output",
        "bench.json",
    )
    assert code == 0, out
    report = json.loads((project / "bench.json").read_text())
    assert {r["engine"] for r in report["results"]} == {"polars", "duckdb"}
    assert all(r["status"] == "ok" for r in report["results"])
    code, _ = invoke("benchmark", "--rows", "2000", "--engine", "spark")
    assert code != 0
