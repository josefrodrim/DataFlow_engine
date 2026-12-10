"""Dataset profiling: descriptive statistics, quantiles, distributions and cardinality."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import numpy as np
import polars as pl
from pydantic import BaseModel, Field

from dataflow.core.types import dtype_name

DEFAULT_QUANTILES: tuple[float, ...] = (0.05, 0.25, 0.5, 0.75, 0.95)


class HistogramBin(BaseModel):
    lower: float
    upper: float
    count: int


class ValueCount(BaseModel):
    value: Any
    count: int


class ColumnProfile(BaseModel):
    name: str
    dtype: str
    kind: str  # numeric | string | boolean | temporal | other
    count: int
    null_count: int
    null_ratio: float
    distinct_count: int
    cardinality_ratio: float
    is_unique: bool
    min: Any = None
    max: Any = None
    mean: float | None = None
    std: float | None = None
    sum: float | None = None
    zeros: int | None = None
    negatives: int | None = None
    quantiles: dict[str, float | None] = Field(default_factory=dict)
    histogram: list[HistogramBin] = Field(default_factory=list)
    top_values: list[ValueCount] = Field(default_factory=list)
    min_length: int | None = None
    max_length: int | None = None
    mean_length: float | None = None


class DatasetProfile(BaseModel):
    dataset: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    row_count: int
    column_count: int
    estimated_size_bytes: int
    duplicate_rows: int
    total_null_cells: int
    missing_cell_ratio: float
    columns: list[ColumnProfile]

    def column(self, name: str) -> ColumnProfile:
        for column in self.columns:
            if column.name == name:
                return column
        raise KeyError(name)

    def to_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


def _kind(dtype: pl.DataType) -> str:
    if dtype.is_numeric():
        return "numeric"
    if dtype in (pl.String, pl.Categorical):
        return "string"
    if dtype == pl.Boolean:
        return "boolean"
    if dtype.is_temporal():
        return "temporal"
    return "other"


def _float(value: Any) -> float | None:
    if value is None:
        return None
    result = float(value)
    return None if np.isnan(result) else result


def _histogram(series: pl.Series, bins: int) -> list[HistogramBin]:
    values = series.drop_nulls().cast(pl.Float64).to_numpy()
    values = values[np.isfinite(values)]
    if values.size == 0:
        return []
    counts, edges = np.histogram(values, bins=bins)
    return [
        HistogramBin(lower=float(edges[i]), upper=float(edges[i + 1]), count=int(counts[i]))
        for i in range(len(counts))
    ]


def _top_values(series: pl.Series, k: int) -> list[ValueCount]:
    counts = series.drop_nulls().value_counts(sort=True, name="__count").head(k)
    name = series.name
    return [ValueCount(value=row[name], count=int(row["__count"])) for row in counts.to_dicts()]


def profile_column(
    series: pl.Series,
    *,
    quantiles: tuple[float, ...] = DEFAULT_QUANTILES,
    bins: int = 10,
    top_k: int = 10,
) -> ColumnProfile:
    """Compute a profile for a single column."""
    total = series.len()
    nulls = series.null_count()
    non_null = series.drop_nulls()
    distinct = non_null.n_unique() if non_null.len() else 0
    kind = _kind(series.dtype)
    profile: dict[str, Any] = {
        "name": series.name,
        "dtype": dtype_name(series.dtype),
        "kind": kind,
        "count": total - nulls,
        "null_count": nulls,
        "null_ratio": round(nulls / total, 6) if total else 0.0,
        "distinct_count": distinct,
        "cardinality_ratio": round(distinct / non_null.len(), 6) if non_null.len() else 0.0,
        "is_unique": non_null.len() > 0 and distinct == non_null.len() and nulls == 0,
    }
    if kind == "numeric" and non_null.len():
        as_float = non_null.cast(pl.Float64)
        profile.update(
            min=non_null.min(),
            max=non_null.max(),
            mean=_float(as_float.mean()),
            std=_float(as_float.std()),
            sum=_float(as_float.sum()),
            zeros=int((non_null == 0).sum()),
            negatives=int((non_null < 0).sum()),
            quantiles={
                f"p{round(q * 100):02d}": _float(as_float.quantile(q, interpolation="linear"))
                for q in quantiles
            },
            histogram=_histogram(non_null, bins),
        )
    elif kind == "temporal" and non_null.len():
        profile.update(min=str(non_null.min()), max=str(non_null.max()))
    if kind in {"string", "boolean"} and non_null.len():
        profile["top_values"] = _top_values(non_null, top_k)
    if kind == "string" and non_null.len():
        lengths = non_null.cast(pl.String).str.len_chars()
        profile.update(
            min=non_null.min(),
            max=non_null.max(),
            min_length=lengths.min(),
            max_length=lengths.max(),
            mean_length=_float(lengths.mean()),
        )
    return ColumnProfile(**profile)


def profile_dataset(
    frame: pl.DataFrame,
    name: str = "dataset",
    *,
    quantiles: tuple[float, ...] = DEFAULT_QUANTILES,
    bins: int = 10,
    top_k: int = 10,
) -> DatasetProfile:
    """Profile every column of ``frame`` and compute dataset-level summaries."""
    columns = [
        profile_column(frame[c], quantiles=quantiles, bins=bins, top_k=top_k) for c in frame.columns
    ]
    cells = frame.height * frame.width
    total_nulls = sum(c.null_count for c in columns)
    duplicates = frame.height - frame.n_unique() if frame.height and frame.width else 0
    return DatasetProfile(
        dataset=name,
        row_count=frame.height,
        column_count=frame.width,
        estimated_size_bytes=int(frame.estimated_size()),
        duplicate_rows=duplicates,
        total_null_cells=total_nulls,
        missing_cell_ratio=round(total_nulls / cells, 6) if cells else 0.0,
        columns=columns,
    )
