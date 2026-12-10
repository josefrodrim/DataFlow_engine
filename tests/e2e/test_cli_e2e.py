"""End-to-end: drive the installed ``dataflow`` executable in a subprocess."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def dataflow_cmd() -> list[str]:
    exe = shutil.which("dataflow", path=str(Path(sys.executable).parent))
    return [exe] if exe else [sys.executable, "-m", "dataflow.cli"]


def run(args: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "COLUMNS": "200", "NO_COLOR": "1", "PYTHONIOENCODING": "utf-8"}
    return subprocess.run(
        [*dataflow_cmd(), *args],
        check=False,
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        timeout=300,
    )


@pytest.mark.slow
def test_full_workflow(tmp_path: Path) -> None:
    shutil.copytree(REPO / "examples", tmp_path / "examples")
    steps = [
        ["generate", "--rows", "20000", "--output", "examples/data", "--dirty-ratio", "0.01"],
        ["validate", "examples/pipelines/inventory_etl.yaml"],
        ["run", "examples/pipelines/inventory_etl.yaml", "--summary-json", "run.json"],
        ["run", "examples/pipelines/shipments_duckdb.yaml"],
        ["profile", "examples/data/shipments.parquet", "-o", "profile.json"],
        [
            "query",
            "SELECT carrier, COUNT(*) AS n FROM shipments GROUP BY carrier",
            "--dir",
            "examples/data",
        ],
        [
            "--log-format",
            "json",
            "--log-level",
            "INFO",
            "run",
            "examples/pipelines/inventory_etl.yaml",
            "--backend",
            "duckdb",
        ],
    ]
    for args in steps:
        result = run(args, tmp_path)
        assert result.returncode == 0, f"{args}\n{result.stdout}\n{result.stderr}"

    summary = json.loads((tmp_path / "run.json").read_text())
    assert summary["status"] == "success"
    assert summary["rows_written"] > 0
    assert (tmp_path / "examples" / "output" / "carrier_performance.json").exists()
    assert json.loads((tmp_path / "profile.json").read_text())["row_count"] == 20_200

    # structured JSON logs were emitted on stderr by the last run
    json_lines = [json.loads(line) for line in result.stderr.splitlines() if line.startswith("{")]
    assert any(line["message"] == "pipeline finished" for line in json_lines)

    quality = run(
        [
            "quality",
            "examples/data/inventory.parquet",
            "--rules",
            "examples/quality/inventory_rules.yaml",
            "--reference",
            "warehouses=examples/data/warehouses.parquet",
        ],
        tmp_path,
    )
    assert quality.returncode == 1  # dirty data must fail the rules
    assert "FAILED" in quality.stdout
