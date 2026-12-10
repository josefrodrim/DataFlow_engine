from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from dataflow.api.app import create_app
from dataflow.generate import generate_all

pytestmark = pytest.mark.api
REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "ws"
    generate_all(root / "data", 3_000, kinds=("inventory", "warehouses"))
    (root / "pipelines").mkdir()
    shutil.copy(REPO / "examples" / "pipelines" / "inventory_etl.yaml", root / "pipelines")
    (root / ".hidden").mkdir()
    (root / ".hidden" / "x.csv").write_text("a\n1\n")
    return root


@pytest.fixture
def client(workspace: Path) -> Any:
    with TestClient(create_app(workspace)) as test_client:
        yield test_client


def wait_for(client: Any, run_id: str, timeout: float = 30.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        body: dict[str, Any] = client.get(f"/runs/{run_id}").json()
        if body["status"] in {"success", "failed"}:
            return body
        time.sleep(0.05)
    raise AssertionError("run did not finish")


def test_health(client: Any) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_list_and_metadata(client: Any) -> None:
    datasets = client.get("/datasets").json()
    paths = {d["path"] for d in datasets}
    assert paths == {"data/inventory.parquet", "data/warehouses.parquet"}
    meta = client.get("/datasets/metadata", params={"path": "data/inventory.parquet"}).json()
    assert meta["rows"] == 3_000
    assert meta["schema"]["quantity"] == "int64"
    assert meta["format"] == "parquet"


def test_path_security(client: Any, workspace: Path) -> None:
    outside = str(workspace.parent / "secret.csv")
    for path in ["../secret.csv", outside, "data/../../x"]:
        response = client.get("/datasets/metadata", params={"path": path})
        assert response.status_code == 403, path
        assert response.json()["error"] == "WorkspaceAccessError"
    missing = client.get("/datasets/metadata", params={"path": "data/missing.csv"})
    assert missing.status_code == 404
    bad_format = client.get("/datasets/metadata", params={"path": "pipelines/inventory_etl.yaml"})
    assert bad_format.status_code == 422


def test_profile_and_quality(client: Any) -> None:
    profile = client.post("/datasets/profile", json={"path": "data/inventory.parquet", "bins": 4})
    assert profile.status_code == 200
    assert profile.json()["row_count"] == 3_000
    baseline = client.post("/datasets/quality", json={"path": "data/inventory.parquet"})
    assert baseline.json()["summary"]["passed"] is True
    rules = [
        {"type": "range", "column": "quantity", "min": 1000},
        {
            "type": "referential",
            "column": "warehouse_id",
            "reference": "wh",
            "reference_column": "warehouse_id",
        },
    ]
    report = client.post(
        "/datasets/quality",
        json={
            "path": "data/inventory.parquet",
            "rules": rules,
            "references": {"wh": "data/warehouses.parquet"},
        },
    ).json()
    assert report["summary"]["passed"] is False
    assert report["results"][1]["passed"] is True


def test_request_validation(client: Any) -> None:
    assert client.post("/datasets/profile", json={"path": ""}).status_code == 422
    assert client.post("/datasets/profile", json={"path": "a", "extra": 1}).status_code == 422
    assert client.post("/datasets/profile", json={"path": "a", "bins": 0}).status_code == 422
    bad_rule = {"path": "data/inventory.parquet", "rules": [{"type": "nope"}]}
    assert client.post("/datasets/quality", json=bad_rule).status_code == 422
    assert client.post("/query", json={"sql": "SELECT 1", "limit": 0}).status_code == 422


def test_query(client: Any, tmp_path: Path) -> None:
    response = client.post(
        "/query",
        json={
            "sql": "SELECT status, COUNT(*) AS n FROM inv GROUP BY status ORDER BY status",
            "tables": {"inv": "data/inventory.parquet"},
            "limit": 2,
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["row_count"] == 2
    assert body["truncated"] is True
    dates = client.post(
        "/query",
        json={
            "sql": "SELECT MAX(last_updated) AS t FROM inv",
            "tables": {"inv": "data/inventory.parquet"},
        },
    ).json()
    assert isinstance(dates["rows"][0]["t"], str)
    outside = tmp_path / "outside.csv"
    outside.write_text("a\n1\n")
    escaped = client.post("/query", json={"sql": f"SELECT * FROM read_csv('{outside}')"})
    assert escaped.status_code == 400


def test_pipeline_lifecycle(client: Any, workspace: Path) -> None:
    validate = client.post("/pipelines/validate", json={"pipeline": "pipelines/inventory_etl.yaml"})
    assert validate.status_code == 200
    assert "sink:summary" in validate.json()["order"]

    accepted = client.post(
        "/pipelines/run",
        json={"pipeline": "pipelines/inventory_etl.yaml", "backend": "duckdb"},
    )
    assert accepted.status_code == 202
    run_id = accepted.json()["run_id"]
    result = wait_for(client, run_id)
    assert result["status"] == "success", result["error"]
    assert result["backend"] == "duckdb"
    assert (workspace / "output" / "regional_stock.csv").exists()
    assert (workspace / ".dataflow" / "runs" / f"{run_id}.json").exists()
    runs = client.get("/runs").json()
    assert runs[0]["run_id"] == run_id
    assert client.get("/runs/unknown").status_code == 404


def test_pipeline_sandbox(client: Any) -> None:
    escape = client.post(
        "/pipelines/run",
        json={"pipeline": "pipelines/inventory_etl.yaml", "variables": {"output_dir": "../../.."}},
    )
    result = wait_for(client, escape.json()["run_id"])
    assert result["status"] == "failed"
    assert "escapes" in result["error"]
    env = client.post(
        "/pipelines/run",
        json={"pipeline": "pipelines/inventory_etl.yaml", "variables": {"data_dir": "${env.HOME}"}},
    )
    assert env.status_code == 202  # variables are literal values; env is not interpolated
    result = wait_for(client, env.json()["run_id"])
    assert result["status"] == "failed"
    assert client.post("/pipelines/validate", json={"pipeline": "data"}).status_code == 422
    assert client.post("/pipelines/validate", json={"pipeline": "../x.yaml"}).status_code == 403
