"""Declarative, backend-agnostic transformation operations.

Operations are Pydantic models discriminated by the ``op`` field, so they can be
declared in YAML pipelines and validated before execution. Expressions (``filter``,
``derive``) are written in SQL syntax, which both the Polars (``pl.sql_expr``) and
DuckDB backends understand.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator

from dataflow.core.types import validate_dtype


class _Op(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    def references(self) -> set[str]:
        """Names of other datasets this operation reads (e.g. a join's right side)."""
        return set()


class FilterOp(_Op):
    """Keep rows for which the SQL boolean expression is true."""

    op: Literal["filter"] = "filter"
    expr: str = Field(min_length=1)


class SelectOp(_Op):
    op: Literal["select"] = "select"
    columns: list[str] = Field(min_length=1)


class DropOp(_Op):
    op: Literal["drop"] = "drop"
    columns: list[str] = Field(min_length=1)


class RenameOp(_Op):
    op: Literal["rename"] = "rename"
    mapping: dict[str, str] = Field(min_length=1)


class SortOp(_Op):
    op: Literal["sort"] = "sort"
    by: list[str] = Field(min_length=1)
    descending: bool | list[bool] = False
    nulls_last: bool = True

    @model_validator(mode="after")
    def _check_lengths(self) -> SortOp:
        if isinstance(self.descending, list) and len(self.descending) != len(self.by):
            raise ValueError("'descending' list must match the length of 'by'")
        return self

    def descending_flags(self) -> list[bool]:
        if isinstance(self.descending, list):
            return self.descending
        return [self.descending] * len(self.by)


class DeduplicateOp(_Op):
    """Remove duplicate rows (optionally considering only ``subset`` columns).

    ``keep="first"``/``"last"`` refer to input order on the Polars backend. On the
    DuckDB backend set ``order_by`` to make "first"/"last" deterministic.
    """

    op: Literal["deduplicate"] = "deduplicate"
    subset: list[str] | None = None
    keep: Literal["first", "last", "any"] = "first"
    order_by: list[str] | None = None


class DeriveOp(_Op):
    """Add or replace columns from SQL expressions: ``{new_column: "a * b"}``."""

    op: Literal["derive"] = "derive"
    columns: dict[str, str] = Field(min_length=1)


class CastOp(_Op):
    op: Literal["cast"] = "cast"
    columns: dict[str, str] = Field(min_length=1)
    strict: bool = True

    @field_validator("columns")
    @classmethod
    def _check_dtypes(cls, value: dict[str, str]) -> dict[str, str]:
        return {column: validate_dtype(dtype) for column, dtype in value.items()}


class FillNullOp(_Op):
    """Replace nulls with constants (``values``) or a column statistic (``strategy``)."""

    op: Literal["fill_null"] = "fill_null"
    values: dict[str, Any] | None = None
    strategy: Literal["mean", "min", "max", "zero"] | None = None
    columns: list[str] | None = None

    @model_validator(mode="after")
    def _check_mode(self) -> FillNullOp:
        if (self.values is None) == (self.strategy is None):
            raise ValueError("fill_null requires exactly one of 'values' or 'strategy'")
        if self.strategy is not None and not self.columns:
            raise ValueError("fill_null with a 'strategy' requires 'columns'")
        return self


class DropNullsOp(_Op):
    op: Literal["drop_nulls"] = "drop_nulls"
    columns: list[str] | None = None


JoinHow = Literal["inner", "left", "right", "full", "semi", "anti", "cross"]


class JoinOp(_Op):
    """Join the current dataset (left) with another named dataset (right).

    Right-side columns that clash with left-side columns get ``suffix`` appended.
    The right join key is dropped when ``left_on``/``right_on`` differ; for ``full``
    joins the key columns are coalesced.
    """

    op: Literal["join"] = "join"
    right: str = Field(min_length=1)
    on: list[str] | None = None
    left_on: list[str] | None = None
    right_on: list[str] | None = None
    how: JoinHow = "inner"
    suffix: str = "_right"

    @field_validator("on", "left_on", "right_on", mode="before")
    @classmethod
    def _listify(cls, value: Any) -> Any:
        return [value] if isinstance(value, str) else value

    @model_validator(mode="after")
    def _check_keys(self) -> JoinOp:
        if self.how == "cross":
            if self.on or self.left_on or self.right_on:
                raise ValueError("cross joins take no join keys")
            return self
        if self.on:
            if self.left_on or self.right_on:
                raise ValueError("use either 'on' or 'left_on'/'right_on', not both")
        elif not (self.left_on and self.right_on):
            raise ValueError("join requires 'on' or both 'left_on' and 'right_on'")
        elif len(self.left_on) != len(self.right_on):
            raise ValueError("'left_on' and 'right_on' must have the same length")
        return self

    @property
    def left_keys(self) -> list[str]:
        return list(self.on or self.left_on or [])

    @property
    def right_keys(self) -> list[str]:
        return list(self.on or self.right_on or [])

    def references(self) -> set[str]:
        return {self.right}


AggFunc = Literal[
    "sum", "mean", "min", "max", "count", "n_unique", "median", "std", "first", "last"
]


class Aggregation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    column: str
    func: AggFunc
    alias: str | None = None

    @property
    def output_name(self) -> str:
        return self.alias or f"{self.column}_{self.func}"


class AggregateOp(_Op):
    """Group by ``group_by`` (or the whole dataset when empty) and aggregate."""

    op: Literal["aggregate"] = "aggregate"
    group_by: list[str] = Field(default_factory=list)
    aggregations: list[Aggregation] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_outputs(self) -> AggregateOp:
        names = [a.output_name for a in self.aggregations] + self.group_by
        duplicates = {n for n in names if names.count(n) > 1}
        if duplicates:
            raise ValueError(f"duplicate output column names: {sorted(duplicates)}")
        return self


class LimitOp(_Op):
    op: Literal["limit"] = "limit"
    n: int = Field(ge=0)


class SQLOp(_Op):
    """Run SQL over the current dataset, addressable as ``self``.

    Other datasets referenced in the query must be listed in ``tables``.
    """

    op: Literal["sql"] = "sql"
    query: str = Field(min_length=1)
    tables: list[str] = Field(default_factory=list)

    def references(self) -> set[str]:
        return set(self.tables)


Operation = Annotated[
    FilterOp
    | SelectOp
    | DropOp
    | RenameOp
    | SortOp
    | DeduplicateOp
    | DeriveOp
    | CastOp
    | FillNullOp
    | DropNullsOp
    | JoinOp
    | AggregateOp
    | LimitOp
    | SQLOp,
    Field(discriminator="op"),
]

_OPERATION_ADAPTER: TypeAdapter[Operation] = TypeAdapter(Operation)
_OPERATIONS_ADAPTER: TypeAdapter[list[Operation]] = TypeAdapter(list[Operation])


def parse_operation(data: dict[str, Any]) -> Operation:
    """Validate a single operation from a mapping (e.g. parsed YAML)."""
    return _OPERATION_ADAPTER.validate_python(data)


def parse_operations(data: list[dict[str, Any]]) -> list[Operation]:
    return _OPERATIONS_ADAPTER.validate_python(data)
