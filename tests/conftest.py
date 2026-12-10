from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest


@pytest.fixture
def inventory_df() -> pl.DataFrame:
    """Small synthetic inventory dataset with deliberate quality issues."""
    return pl.DataFrame(
        {
            "sku": ["SKU-001", "SKU-002", "SKU-002", "SKU-003", None, "SKU-005"],
            "warehouse_id": ["WH-01", "WH-02", "WH-02", "WH-01", "WH-03", "WH-09"],
            "quantity": [10, None, 5, 7, 1, -3],
            "unit_cost": [2.5, 3.0, 3.0, 10.0, 1.25, 4.0],
            "category": ["tools", "parts", "parts", "tools", None, "parts"],
        }
    )


@pytest.fixture
def warehouses_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "warehouse_id": ["WH-01", "WH-02", "WH-03", "WH-04"],
            "region": ["north", "south", "east", "west"],
            "capacity": [1000, 500, 750, 300],
        }
    )


@pytest.fixture
def data_dir(tmp_path: Path, inventory_df: pl.DataFrame, warehouses_df: pl.DataFrame) -> Path:
    directory = tmp_path / "data"
    directory.mkdir()
    inventory_df.write_csv(directory / "inventory.csv")
    warehouses_df.write_parquet(directory / "warehouses.parquet")
    return directory
