"""Reproducible synthetic inventory and logistics datasets.

All values are generated from a seeded NumPy random generator: they describe generic
products, warehouses, stock levels and shipments, and contain no personal data. The
datasets exist to exercise conventional data processing (ETL, validation,
benchmarks).

With ``dirty_ratio > 0`` a controlled fraction of rows receives realistic defects
(missing values, negative quantities, malformed SKUs, unknown warehouse references
and duplicated records) so the data-quality features have something to find.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Literal

import numpy as np
import polars as pl

from dataflow.core.types import FileFormat
from dataflow.io.writers import write_dataset

CATEGORIES = [
    "tools",
    "electronics",
    "packaging",
    "hardware",
    "textiles",
    "chemicals",
    "dry_goods",
    "auto_parts",
]
REGIONS = ["north", "south", "east", "west", "central"]
INVENTORY_STATUS = ["in_stock", "reserved", "damaged", "in_transit"]
SHIPMENT_STATUS = ["created", "in_transit", "delivered", "returned", "cancelled"]
CARRIERS = [f"CARRIER-{i:02d}" for i in range(1, 9)]
EPOCH = datetime(2024, 1, 1)
DatasetKind = Literal["products", "warehouses", "inventory", "shipments"]
DATASET_KINDS: tuple[DatasetKind, ...] = ("products", "warehouses", "inventory", "shipments")


def _code_expr(prefix: str, column: str, width: int) -> pl.Expr:
    return pl.concat_str([pl.lit(f"{prefix}-"), pl.col(column).cast(pl.String).str.zfill(width)])


def _timestamp_expr(column: str) -> pl.Expr:
    """Seconds since :data:`EPOCH` (``-1`` meaning missing) -> microsecond datetime."""
    col = pl.col(column)
    value = (pl.lit(EPOCH) + pl.duration(seconds=col)).cast(pl.Datetime("us"))
    return pl.when(col >= 0).then(value).otherwise(None)


def n_products(rows: int) -> int:
    return max(10, min(50_000, rows // 20))


def n_warehouses(rows: int) -> int:
    return max(5, min(200, rows // 5_000))


def generate_products(count: int, seed: int = 42) -> pl.DataFrame:
    rng = np.random.default_rng(seed)
    ids = np.arange(1, count + 1)
    return (
        pl.DataFrame(
            {
                "product_id": ids,
                "category": rng.choice(CATEGORIES, size=count),
                "unit_cost": np.round(rng.lognormal(mean=2.5, sigma=0.8, size=count), 2),
                "weight_kg": np.round(rng.gamma(shape=2.0, scale=1.5, size=count), 3),
                "is_hazardous": rng.random(count) < 0.05,
            }
        )
        .with_columns(_code_expr("SKU", "product_id", 6).alias("sku"))
        .select("sku", "category", "unit_cost", "weight_kg", "is_hazardous")
    )


def generate_warehouses(count: int, seed: int = 42) -> pl.DataFrame:
    rng = np.random.default_rng(seed + 1)
    ids = np.arange(1, count + 1)
    return (
        pl.DataFrame(
            {
                "wid": ids,
                "region": rng.choice(REGIONS, size=count),
                "capacity_units": rng.integers(5_000, 250_000, size=count),
                "operating_hours": rng.choice([12, 16, 24], size=count),
            }
        )
        .with_columns(_code_expr("WH", "wid", 3).alias("warehouse_id"))
        .select("warehouse_id", "region", "capacity_units", "operating_hours")
    )


def _inject_defects(
    frame: pl.DataFrame,
    rng: np.random.Generator,
    dirty_ratio: float,
    *,
    sku_col: str,
    warehouse_col: str,
    quantity_col: str,
    id_col: str,
) -> pl.DataFrame:
    if dirty_ratio <= 0 or frame.height == 0:
        return frame
    n = frame.height
    k = max(1, int(n * dirty_ratio))

    def mask() -> pl.Series:
        m = np.zeros(n, dtype=bool)
        m[rng.choice(n, size=k, replace=False)] = True
        return pl.Series(m)

    frame = frame.with_columns(
        pl.when(mask()).then(None).otherwise(pl.col(quantity_col)).alias(quantity_col),
    ).with_columns(
        pl.when(mask())
        .then(-pl.col(quantity_col).abs())
        .otherwise(pl.col(quantity_col))
        .alias(quantity_col),
        pl.when(mask())
        .then(pl.col(sku_col).str.to_lowercase().str.replace("-", "_"))
        .otherwise(pl.col(sku_col))
        .alias(sku_col),
        pl.when(mask())
        .then(pl.lit("WH-999"))
        .otherwise(pl.col(warehouse_col))
        .alias(warehouse_col),
    )
    duplicates = frame.sample(n=k, seed=int(rng.integers(0, 2**31)))
    return pl.concat([frame, duplicates]).sort(id_col, maintain_order=True)


def generate_inventory(rows: int, seed: int = 42, dirty_ratio: float = 0.0) -> pl.DataFrame:
    rng = np.random.default_rng(seed + 2)
    products = generate_products(n_products(rows), seed)
    warehouses = n_warehouses(rows)
    product_idx = rng.integers(0, products.height, size=rows)
    seconds = rng.integers(0, 365 * 24 * 3600, size=rows)
    frame = pl.DataFrame(
        {
            "record_id": np.arange(1, rows + 1),
            "sku": products["sku"].gather(product_idx),
            "wid": rng.integers(1, warehouses + 1, size=rows),
            "quantity": rng.poisson(lam=120, size=rows),
            "reorder_level": rng.integers(10, 80, size=rows),
            "unit_cost": products["unit_cost"].gather(product_idx),
            "status": rng.choice(INVENTORY_STATUS, size=rows, p=[0.8, 0.1, 0.03, 0.07]),
            "updated_s": seconds,
        }
    ).with_columns(_code_expr("WH", "wid", 3).alias("warehouse_id"))
    frame = frame.select(
        "record_id",
        "sku",
        "warehouse_id",
        "quantity",
        "reorder_level",
        "unit_cost",
        "status",
        _timestamp_expr("updated_s").alias("last_updated"),
    )
    return _inject_defects(
        frame,
        rng,
        dirty_ratio,
        sku_col="sku",
        warehouse_col="warehouse_id",
        quantity_col="quantity",
        id_col="record_id",
    )


def generate_shipments(rows: int, seed: int = 42, dirty_ratio: float = 0.0) -> pl.DataFrame:
    rng = np.random.default_rng(seed + 3)
    products = generate_products(n_products(rows), seed)
    warehouses = n_warehouses(rows)
    product_idx = rng.integers(0, products.height, size=rows)
    quantity = rng.integers(1, 500, size=rows)
    shipped = rng.integers(0, 365 * 24 * 3600, size=rows)
    transit_hours = rng.gamma(shape=3.0, scale=16.0, size=rows)
    status = rng.choice(SHIPMENT_STATUS, size=rows, p=[0.05, 0.15, 0.72, 0.04, 0.04])
    delivered = np.where(
        status == "delivered", shipped + (transit_hours * 3600).astype(np.int64), -1
    )
    frame = pl.DataFrame(
        {
            "shipment_id": np.arange(1, rows + 1),
            "sku": products["sku"].gather(product_idx),
            "wid": rng.integers(1, warehouses + 1, size=rows),
            "destination_region": rng.choice(REGIONS, size=rows),
            "carrier": rng.choice(CARRIERS, size=rows),
            "quantity": quantity,
            "weight_kg": np.round(
                products["weight_kg"].gather(product_idx).to_numpy() * quantity, 3
            ),
            "freight_cost": np.round(rng.gamma(shape=2.0, scale=40.0, size=rows), 2),
            "status": status,
            "shipped_s": shipped,
            "delivered_s": delivered,
        }
    ).with_columns(
        _code_expr("WH", "wid", 3).alias("origin_warehouse"),
        _timestamp_expr("shipped_s").alias("shipped_at"),
        _timestamp_expr("delivered_s").alias("delivered_at"),
    )
    frame = frame.select(
        "shipment_id",
        "sku",
        "origin_warehouse",
        "destination_region",
        "carrier",
        "quantity",
        "weight_kg",
        "freight_cost",
        "status",
        "shipped_at",
        "delivered_at",
    )
    return _inject_defects(
        frame,
        rng,
        dirty_ratio,
        sku_col="sku",
        warehouse_col="origin_warehouse",
        quantity_col="quantity",
        id_col="shipment_id",
    )


def generate_dataset(
    kind: DatasetKind, rows: int, seed: int = 42, dirty_ratio: float = 0.0
) -> pl.DataFrame:
    """Generate one dataset. ``rows`` sizes inventory/shipments; dimensions scale with it."""
    if rows <= 0:
        raise ValueError("rows must be positive")
    if not 0.0 <= dirty_ratio <= 0.5:
        raise ValueError("dirty_ratio must be between 0 and 0.5")
    match kind:
        case "products":
            return generate_products(n_products(rows), seed)
        case "warehouses":
            return generate_warehouses(n_warehouses(rows), seed)
        case "inventory":
            return generate_inventory(rows, seed, dirty_ratio)
        case "shipments":
            return generate_shipments(rows, seed, dirty_ratio)
    raise ValueError(f"Unknown dataset kind {kind!r}")


def generate_all(
    output_dir: str | Path,
    rows: int,
    *,
    seed: int = 42,
    fmt: FileFormat | str = FileFormat.PARQUET,
    dirty_ratio: float = 0.0,
    kinds: tuple[DatasetKind, ...] = DATASET_KINDS,
) -> dict[str, Path]:
    """Generate and write the requested datasets; returns ``{kind: path}``."""
    file_format = FileFormat(fmt)
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}
    for kind in kinds:
        frame = generate_dataset(kind, rows, seed, dirty_ratio)
        path = directory / f"{kind}{file_format.extension}"
        write_dataset(frame, path, file_format)
        written[kind] = path
    return written
