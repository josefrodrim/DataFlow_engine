"""Benchmark task implementations for Pandas, Polars and DuckDB.

Every task performs the same logical work in each engine and returns the number of
rows in its result, which forces full materialization (no lazy shortcuts).

Inputs (synthetic, see :mod:`dataflow.generate`):
* ``shipments_csv`` / ``shipments_parquet``: the fact table.
* ``products_parquet``: product dimension (sku -> category, unit_cost).
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

TASKS: dict[str, str] = {
    "read_csv": "Read the shipments CSV file into memory",
    "read_parquet": "Read the shipments Parquet file into memory",
    "filter_aggregate": "Filter delivered shipments, group by carrier and region, aggregate",
    "join_aggregate": "Join shipments with products and aggregate value by category",
    "sort": "Sort all shipments by freight cost (descending) and shipment id",
    "deduplicate": "Distinct (sku, origin_warehouse, destination_region) combinations",
    "write_parquet": "Read Parquet and write it back as zstd-compressed Parquet",
}
ENGINES = ("pandas", "polars", "duckdb")

Paths = dict[str, str]
TaskFn = Callable[[Paths], int]


# ----------------------------------------------------------------------------- polars


def _polars_tasks() -> dict[str, TaskFn]:
    import polars as pl

    def read_csv(p: Paths) -> int:
        return pl.read_csv(p["shipments_csv"], try_parse_dates=True).height

    def read_parquet(p: Paths) -> int:
        return pl.read_parquet(p["shipments_parquet"]).height

    def filter_aggregate(p: Paths) -> int:
        return (
            pl.scan_parquet(p["shipments_parquet"])
            .filter(pl.col("status") == "delivered")
            .group_by("carrier", "destination_region")
            .agg(
                pl.len().alias("shipments"),
                pl.col("freight_cost").sum().alias("freight"),
                pl.col("weight_kg").mean().alias("avg_weight"),
            )
            .collect()
            .height
        )

    def join_aggregate(p: Paths) -> int:
        products = pl.scan_parquet(p["products_parquet"])
        return (
            pl.scan_parquet(p["shipments_parquet"])
            .join(products, on="sku", how="inner")
            .group_by("category")
            .agg((pl.col("quantity") * pl.col("unit_cost")).sum().alias("value"))
            .collect()
            .height
        )

    def sort(p: Paths) -> int:
        return (
            pl.read_parquet(p["shipments_parquet"])
            .sort(["freight_cost", "shipment_id"], descending=[True, False])
            .height
        )

    def deduplicate(p: Paths) -> int:
        return (
            pl.scan_parquet(p["shipments_parquet"])
            .select("sku", "origin_warehouse", "destination_region")
            .unique()
            .collect()
            .height
        )

    def write_parquet(p: Paths) -> int:
        frame = pl.read_parquet(p["shipments_parquet"])
        frame.write_parquet(p["output_parquet"], compression="zstd")
        return frame.height

    return {name: fn for name, fn in locals().items() if name in TASKS}


# ----------------------------------------------------------------------------- pandas


def _pandas_tasks() -> dict[str, TaskFn]:
    import pandas as pd

    def read_csv(p: Paths) -> int:
        return len(pd.read_csv(p["shipments_csv"], parse_dates=["shipped_at", "delivered_at"]))

    def read_parquet(p: Paths) -> int:
        return len(pd.read_parquet(p["shipments_parquet"]))

    def filter_aggregate(p: Paths) -> int:
        df = pd.read_parquet(
            p["shipments_parquet"],
            columns=["status", "carrier", "destination_region", "freight_cost", "weight_kg"],
        )
        delivered = df[df["status"] == "delivered"]
        result = delivered.groupby(["carrier", "destination_region"], observed=True).agg(
            shipments=("freight_cost", "size"),
            freight=("freight_cost", "sum"),
            avg_weight=("weight_kg", "mean"),
        )
        return len(result)

    def join_aggregate(p: Paths) -> int:
        shipments = pd.read_parquet(p["shipments_parquet"], columns=["sku", "quantity"])
        products = pd.read_parquet(p["products_parquet"], columns=["sku", "category", "unit_cost"])
        merged = shipments.merge(products, on="sku", how="inner")
        merged["value"] = merged["quantity"] * merged["unit_cost"]
        return len(merged.groupby("category")["value"].sum())

    def sort(p: Paths) -> int:
        df = pd.read_parquet(p["shipments_parquet"])
        return len(df.sort_values(["freight_cost", "shipment_id"], ascending=[False, True]))

    def deduplicate(p: Paths) -> int:
        df = pd.read_parquet(
            p["shipments_parquet"], columns=["sku", "origin_warehouse", "destination_region"]
        )
        return len(df.drop_duplicates())

    def write_parquet(p: Paths) -> int:
        df = pd.read_parquet(p["shipments_parquet"])
        df.to_parquet(p["output_parquet"], compression="zstd", index=False)
        return len(df)

    return {name: fn for name, fn in locals().items() if name in TASKS}


# ----------------------------------------------------------------------------- duckdb


def _duckdb_tasks() -> dict[str, TaskFn]:
    import duckdb

    def _q(path: str) -> str:
        return "'" + path.replace("'", "''") + "'"

    def _count(sql: str) -> int:
        con = duckdb.connect()
        try:
            return int(con.sql(sql).to_arrow_table().num_rows)
        finally:
            con.close()

    def read_csv(p: Paths) -> int:
        return _count(f"SELECT * FROM read_csv({_q(p['shipments_csv'])})")

    def read_parquet(p: Paths) -> int:
        return _count(f"SELECT * FROM read_parquet({_q(p['shipments_parquet'])})")

    def filter_aggregate(p: Paths) -> int:
        return _count(
            f"SELECT carrier, destination_region, COUNT(*) AS shipments, "
            f"SUM(freight_cost) AS freight, AVG(weight_kg) AS avg_weight "
            f"FROM read_parquet({_q(p['shipments_parquet'])}) WHERE status = 'delivered' "
            f"GROUP BY carrier, destination_region"
        )

    def join_aggregate(p: Paths) -> int:
        return _count(
            f"SELECT category, SUM(quantity * unit_cost) AS value "
            f"FROM read_parquet({_q(p['shipments_parquet'])}) s "
            f"JOIN read_parquet({_q(p['products_parquet'])}) pr USING (sku) GROUP BY category"
        )

    def sort(p: Paths) -> int:
        return _count(
            f"SELECT * FROM read_parquet({_q(p['shipments_parquet'])}) "
            f"ORDER BY freight_cost DESC, shipment_id"
        )

    def deduplicate(p: Paths) -> int:
        return _count(
            f"SELECT DISTINCT sku, origin_warehouse, destination_region "
            f"FROM read_parquet({_q(p['shipments_parquet'])})"
        )

    def write_parquet(p: Paths) -> int:
        con = duckdb.connect()
        try:
            con.execute(
                f"COPY (SELECT * FROM read_parquet({_q(p['shipments_parquet'])})) "
                f"TO {_q(p['output_parquet'])} (FORMAT parquet, COMPRESSION zstd)"
            )
            row = con.execute(
                f"SELECT COUNT(*) FROM read_parquet({_q(p['output_parquet'])})"
            ).fetchone()
            return int(row[0]) if row else 0
        finally:
            con.close()

    return {name: fn for name, fn in locals().items() if name in TASKS}


def get_tasks(engine: str) -> dict[str, TaskFn]:
    """Return ``{task_name: callable}`` for ``engine`` (imports the engine lazily)."""
    factories: dict[str, Callable[[], dict[str, TaskFn]]] = {
        "polars": _polars_tasks,
        "pandas": _pandas_tasks,
        "duckdb": _duckdb_tasks,
    }
    tasks = factories[engine]()
    missing = set(TASKS) - set(tasks)
    if missing:  # pragma: no cover - guards against incomplete implementations
        raise RuntimeError(f"{engine} is missing tasks {sorted(missing)}")
    return {name: tasks[name] for name in TASKS}


def engine_version(engine: str) -> str | None:
    try:
        module: Any = __import__(engine)
    except ImportError:
        return None
    return str(getattr(module, "__version__", "unknown"))


def output_path(workdir: Path, engine: str) -> Path:
    return workdir / f"_output-{engine}.parquet"
