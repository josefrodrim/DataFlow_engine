from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from dataflow.exceptions import SQLExecutionError, WorkspaceAccessError
from dataflow.io import WriteOptions, write_dataset
from dataflow.sql import SQLEngine
from dataflow.workspace import Workspace


@pytest.fixture
def files(tmp_path: Path, inventory_df: pl.DataFrame, warehouses_df: pl.DataFrame) -> Path:
    root = tmp_path / "ws"
    data = root / "data"
    data.mkdir(parents=True)
    write_dataset(inventory_df, data / "inventory.csv")
    write_dataset(warehouses_df, data / "warehouses.parquet")
    write_dataset(inventory_df, data / "inv_jsonl.jsonl")
    write_dataset(inventory_df, data / "inv_json.json")
    write_dataset(
        inventory_df.drop_nulls("category"),
        data / "partitioned",
        "parquet",
        WriteOptions(partition_by=["category"]),
    )
    (data / "notes.txt.bak").write_text("ignore me")
    (data / "bad-name.csv").write_text("a\n1\n")
    return root


def test_join_across_files(files: Path) -> None:
    with SQLEngine() as engine:
        engine.register("inventory", files / "data" / "inventory.csv")
        engine.register("warehouses", files / "data" / "warehouses.parquet")
        result = engine.query(
            "SELECT w.region, SUM(i.quantity) AS units FROM inventory i "
            "JOIN warehouses w USING (warehouse_id) GROUP BY w.region ORDER BY w.region"
        )
        assert result.to_dicts() == [
            {"region": "east", "units": 1},
            {"region": "north", "units": 17},
            {"region": "south", "units": 5},
        ]
        assert set(engine.tables) == {"inventory", "warehouses"}


def test_register_directory_and_formats(files: Path) -> None:
    with SQLEngine() as engine:
        names = engine.register_directory(files / "data")
        assert names == ["inv_json", "inv_jsonl", "inventory", "partitioned", "warehouses"]
        assert engine.query("SELECT COUNT(*) AS n FROM inv_json").item() == 6
        assert engine.query("SELECT COUNT(*) AS n FROM inv_jsonl").item() == 6
        parts = engine.query("SELECT DISTINCT category FROM partitioned ORDER BY 1")
        assert parts["category"].to_list() == ["parts", "tools"]
        assert engine.query("SELECT * FROM inventory", limit=2).height == 2
        assert "READ_CSV" in engine.explain("SELECT * FROM inventory").upper()


def test_register_frame_and_errors(files: Path) -> None:
    with SQLEngine(threads=1) as engine:
        engine.register_frame("t", pl.DataFrame({"a": [1, 2]}))
        assert engine.query("SELECT SUM(a) FROM t").item() == 3
        with pytest.raises(SQLExecutionError, match="Invalid table name"):
            engine.register("bad name", files / "data" / "inventory.csv")
        with pytest.raises(SQLExecutionError, match="Invalid table name"):
            engine.register_frame("1x", pl.DataFrame())
        with pytest.raises(SQLExecutionError, match="not found"):
            engine.register("x", files / "missing.csv")
        with pytest.raises(SQLExecutionError, match="empty"):
            engine.query("  ")
        with pytest.raises(SQLExecutionError, match="Query failed"):
            engine.query("SELECT * FROM nope")
        with pytest.raises(SQLExecutionError, match="explain"):
            engine.explain("SELEC 1")
        empty = files / "empty"
        empty.mkdir()
        with pytest.raises(SQLExecutionError, match="No supported"):
            engine.register("e", empty)
        broken = files / "broken.parquet"
        broken.write_text("nope")
        with pytest.raises(SQLExecutionError, match="Cannot register"):
            engine.register("b", broken)


def test_sandboxed(files: Path, tmp_path: Path) -> None:
    secret = tmp_path / "secret.csv"
    secret.write_text("token\nabc\n")
    with SQLEngine(workspace=Workspace(files), sandboxed=True) as engine:
        engine.register("inventory", "data/inventory.csv")
        assert engine.query("SELECT COUNT(*) FROM inventory").item() == 6
        with pytest.raises(SQLExecutionError):
            engine.query(f"SELECT * FROM read_csv('{secret}')")
        with pytest.raises(SQLExecutionError):
            engine.query("SET enable_external_access = true")
        with pytest.raises(SQLExecutionError, match="after the first query"):
            engine.register("w", "data/warehouses.parquet")
    with (
        SQLEngine(workspace=Workspace(files), sandboxed=True) as engine,
        pytest.raises(WorkspaceAccessError),
    ):
        engine.register("s", secret)
