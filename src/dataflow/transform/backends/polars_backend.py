"""Polars execution backend: builds a lazy query plan and collects it once."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import polars as pl

from dataflow.core.types import polars_dtype
from dataflow.exceptions import TransformError
from dataflow.transform.operations import (
    AggregateOp,
    Aggregation,
    CastOp,
    DeduplicateOp,
    DeriveOp,
    DropNullsOp,
    DropOp,
    FillNullOp,
    FilterOp,
    JoinOp,
    LimitOp,
    Operation,
    RenameOp,
    SelectOp,
    SortOp,
    SQLOp,
)


def _agg_expr(agg: Aggregation) -> pl.Expr:
    if agg.column == "*":
        if agg.func != "count":
            raise TransformError("Column '*' is only valid with the 'count' aggregation")
        return pl.len().cast(pl.Int64).alias(agg.output_name)
    col = pl.col(agg.column)
    expr: pl.Expr
    match agg.func:
        case "sum":
            expr = col.sum()
        case "mean":
            expr = col.mean()
        case "min":
            expr = col.min()
        case "max":
            expr = col.max()
        case "count":
            expr = col.count().cast(pl.Int64)
        case "n_unique":
            expr = col.drop_nulls().n_unique().cast(pl.Int64)
        case "median":
            expr = col.median()
        case "std":
            expr = col.std()
        case "first":
            expr = col.first()
        case "last":
            expr = col.last()
    return expr.alias(agg.output_name)


class PolarsBackend:
    """Executes operations with the Polars lazy engine."""

    name = "polars"

    def __init__(self, *, streaming: bool = False) -> None:
        self.streaming = streaming

    def _collect(self, frame: pl.LazyFrame) -> pl.DataFrame:
        return frame.collect(engine="streaming" if self.streaming else "auto")

    def apply(
        self,
        frame: pl.DataFrame,
        operations: Sequence[Operation],
        tables: Mapping[str, pl.DataFrame],
    ) -> pl.DataFrame:
        lazy = frame.lazy()
        for index, operation in enumerate(operations):
            try:
                lazy = self._apply_one(lazy, operation, tables)
            except TransformError:
                raise
            except Exception as exc:
                raise TransformError(
                    f"Operation #{index + 1} ({operation.op}) failed: {exc}",
                    details={"operation": operation.model_dump(), "backend": self.name},
                ) from exc
        try:
            return self._collect(lazy)
        except Exception as exc:
            raise TransformError(
                f"Polars execution failed: {exc}", details={"backend": self.name}
            ) from exc

    def _apply_one(
        self, lazy: pl.LazyFrame, op: Operation, tables: Mapping[str, pl.DataFrame]
    ) -> pl.LazyFrame:
        match op:
            case FilterOp():
                return lazy.filter(pl.sql_expr(op.expr))
            case SelectOp():
                return lazy.select(op.columns)
            case DropOp():
                return lazy.drop(op.columns, strict=True)
            case RenameOp():
                return lazy.rename(op.mapping)
            case SortOp():
                return lazy.sort(
                    op.by,
                    descending=op.descending_flags(),
                    nulls_last=op.nulls_last,
                    maintain_order=True,
                )
            case DeduplicateOp():
                if op.order_by:
                    lazy = lazy.sort(op.order_by, nulls_last=True, maintain_order=True)
                return lazy.unique(subset=op.subset, keep=op.keep, maintain_order=True)
            case DeriveOp():
                return lazy.with_columns(
                    [pl.sql_expr(expr).alias(name) for name, expr in op.columns.items()]
                )
            case CastOp():
                return lazy.with_columns(
                    [
                        pl.col(column).cast(polars_dtype(dtype), strict=op.strict)
                        for column, dtype in op.columns.items()
                    ]
                )
            case FillNullOp():
                return lazy.with_columns(self._fill_exprs(op))
            case DropNullsOp():
                return lazy.drop_nulls(subset=op.columns)
            case JoinOp():
                return self._join(lazy, op, tables)
            case AggregateOp():
                aggs = [_agg_expr(a) for a in op.aggregations]
                if not op.group_by:
                    return lazy.select(aggs)
                return lazy.group_by(op.group_by, maintain_order=True).agg(aggs)
            case LimitOp():
                return lazy.limit(op.n)
            case SQLOp():
                context = pl.SQLContext(
                    {"self": lazy, **{name: _table(tables, name).lazy() for name in op.tables}}
                )
                return context.execute(op.query, eager=False)
        raise TransformError(f"Unsupported operation {op!r}")  # pragma: no cover

    @staticmethod
    def _fill_exprs(op: FillNullOp) -> list[pl.Expr]:
        if op.values is not None:
            return [pl.col(c).fill_null(pl.lit(v)) for c, v in op.values.items()]
        exprs: list[pl.Expr] = []
        for column in op.columns or []:
            col = pl.col(column)
            match op.strategy:
                case "mean":
                    exprs.append(col.fill_null(col.mean()))
                case "min":
                    exprs.append(col.fill_null(col.min()))
                case "max":
                    exprs.append(col.fill_null(col.max()))
                case _:
                    exprs.append(col.fill_null(0))
        return exprs

    @staticmethod
    def _join(lazy: pl.LazyFrame, op: JoinOp, tables: Mapping[str, pl.DataFrame]) -> pl.LazyFrame:
        right = _table(tables, op.right).lazy()
        if op.how == "cross":
            return lazy.join(right, how="cross", suffix=op.suffix)
        coalesce = op.how not in {"semi", "anti"}
        return lazy.join(
            right,
            left_on=op.left_keys,
            right_on=op.right_keys,
            how=op.how,
            suffix=op.suffix,
            coalesce=coalesce if coalesce else None,
        )

    def sql(self, query: str, tables: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
        try:
            context = pl.SQLContext({name: frame.lazy() for name, frame in tables.items()})
            return self._collect(context.execute(query, eager=False))
        except Exception as exc:
            raise TransformError(
                f"Polars SQL failed: {exc}", details={"backend": self.name, "query": query}
            ) from exc


def _table(tables: Mapping[str, pl.DataFrame], name: str) -> pl.DataFrame:
    try:
        return tables[name]
    except KeyError:
        raise TransformError(
            f"Referenced dataset {name!r} is not available",
            details={"available": sorted(tables)},
        ) from None
