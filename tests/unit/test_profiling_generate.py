from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from dataflow.generate import DATASET_KINDS, generate_all, generate_dataset
from dataflow.io import read_dataset
from dataflow.profiling import profile_column, profile_dataset


def test_numeric_profile() -> None:
    profile = profile_column(pl.Series("q", [1, 2, 3, 4, None, 0, -2]))
    assert profile.kind == "numeric"
    assert profile.count == 6
    assert profile.null_count == 1
    assert profile.null_ratio == pytest.approx(1 / 7, rel=1e-4)
    assert profile.min == -2
    assert profile.max == 4
    assert profile.mean == pytest.approx(8 / 6)
    assert profile.zeros == 1
    assert profile.negatives == 1
    assert profile.quantiles["p50"] == pytest.approx(1.5)
    assert sum(b.count for b in profile.histogram) == 6
    assert not profile.is_unique


def test_string_bool_temporal_profiles() -> None:
    text = profile_column(pl.Series("s", ["a", "bb", "a", None]))
    assert text.kind == "string"
    assert text.top_values[0].value == "a"
    assert text.top_values[0].count == 2
    assert (text.min_length, text.max_length) == (1, 2)
    flag = profile_column(pl.Series("b", [True, False, True]))
    assert flag.kind == "boolean"
    assert flag.top_values[0].value is True
    dates = profile_column(pl.Series("d", [date(2024, 1, 2), date(2024, 3, 1)]))
    assert dates.kind == "temporal"
    assert dates.min == "2024-01-02"
    nested = profile_column(pl.Series("n", [[1], [2]]))
    assert nested.kind == "other"
    empty = profile_column(pl.Series("e", [None, None], dtype=pl.Float64))
    assert empty.histogram == []
    assert empty.cardinality_ratio == 0.0
    unique = profile_column(pl.Series("u", [1, 2, 3]))
    assert unique.is_unique
    nan = profile_column(pl.Series("f", [float("nan"), float("nan")]))
    assert nan.mean is None
    assert nan.histogram == []


def test_dataset_profile(inventory_df: pl.DataFrame) -> None:
    frame = pl.concat([inventory_df, inventory_df.head(1)])
    profile = profile_dataset(frame, "inv")
    assert profile.row_count == 7
    assert profile.column_count == 5
    assert profile.duplicate_rows == 1
    assert profile.total_null_cells == 3
    assert profile.column("sku").null_count == 1
    with pytest.raises(KeyError):
        profile.column("nope")
    assert json.loads(profile.to_json())["dataset"] == "inv"
    assert profile_dataset(pl.DataFrame()).missing_cell_ratio == 0.0


@pytest.mark.parametrize("kind", DATASET_KINDS)
def test_generator_reproducible(kind: str) -> None:
    a = generate_dataset(kind, 2_000, seed=7)  # type: ignore[arg-type]
    b = generate_dataset(kind, 2_000, seed=7)  # type: ignore[arg-type]
    c = generate_dataset(kind, 2_000, seed=8)  # type: ignore[arg-type]
    assert a.equals(b)
    assert not a.equals(c)


def test_generator_shapes_and_integrity() -> None:
    inventory = generate_dataset("inventory", 5_000)
    warehouses = generate_dataset("warehouses", 5_000)
    assert inventory.height == 5_000
    assert inventory["record_id"].is_unique().all()
    assert inventory["quantity"].min() >= 0  # type: ignore[operator]
    assert set(inventory["warehouse_id"]) <= set(warehouses["warehouse_id"])
    assert inventory["sku"].str.contains(r"^SKU-\d{6}$").all()
    shipments = generate_dataset("shipments", 5_000)
    delivered = shipments.filter(pl.col("status") == "delivered")
    assert delivered["delivered_at"].null_count() == 0
    assert (delivered["delivered_at"] >= delivered["shipped_at"]).all()


def test_generator_dirty_ratio() -> None:
    dirty = generate_dataset("inventory", 10_000, dirty_ratio=0.05)
    assert dirty.height == 10_500
    assert dirty["quantity"].null_count() > 0
    assert (dirty["quantity"] < 0).any()
    assert (dirty["warehouse_id"] == "WH-999").any()
    assert dirty["record_id"].is_duplicated().any()


def test_generator_validation() -> None:
    with pytest.raises(ValueError, match="rows"):
        generate_dataset("inventory", 0)
    with pytest.raises(ValueError, match="dirty_ratio"):
        generate_dataset("inventory", 10, dirty_ratio=0.9)
    with pytest.raises(ValueError, match="Unknown"):
        generate_dataset("people", 10)  # type: ignore[arg-type]


def test_generate_all(tmp_path: Path) -> None:
    written = generate_all(tmp_path, 1_000, fmt="csv", kinds=("products", "inventory"))
    assert set(written) == {"products", "inventory"}
    assert read_dataset(written["inventory"]).height == 1_000
