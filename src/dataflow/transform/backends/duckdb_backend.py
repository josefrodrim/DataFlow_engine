"""DuckDB execution backend.

Operations are compiled into a chain of SQL common table expressions (CTEs) and run
as a single query, so DuckDB can optimize the whole step. Input frames are registered
as Arrow-backed views (zero-copy); the result is returned as a Polars DataFrame.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

import duckdb
import polars as pl

from dataflow.core.types import sql_type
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

_INPUT = "__dataflow_input"


def quote(identifier: str) -> str:
    """Quote a SQL identifier."""
    return '"' + identifier.replace('"', '""') + '"'


def literal(value: Any) -> str:
    """Render a Python scalar as a SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return f"CAST('{value}' AS DOUBLE)"
        return repr(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    return "'" + str(value).replace("'", "''") + "'"


@dataclass
class _OrderKey:
    column: str
    descending: bool
    nulls_last: bool

    def sql(self) -> str:
        direction = "DESC" if self.descending else "ASC"
        nulls = "NULLS LAST" if self.nulls_last else "NULLS FIRST"
        return f"{quote(self.column)} {direction} {nulls}"


@dataclass
class _Plan:
    """Accumulates CTEs for one chain of operations."""

    con: duckdb.DuckDBPyConnection
    source: str
    ctes: list[tuple[str, str]] = field(default_factory=list)
    order: list[_OrderKey] = field(default_factory=list)

    @property
    def current(self) -> str:
        return self.ctes[-1][0] if self.ctes else self.source

    def push(self, sql: str) -> None:
        self.ctes.append((f"__s{len(self.ctes)}", sql))

    def query(self, *, final_order: bool = True) -> str:
        select = f"SELECT * FROM {self.current}"
        if final_order and self.order:
            select += " ORDER BY " + ", ".join(k.sql() for k in self.order)
        if not self.ctes:
            return select
        body = ",\n".join(f"{name} AS ({sql})" for name, sql in self.ctes)
        return f"WITH {body}\n{select}"

    def columns(self) -> list[str]:
        return list(self.con.sql(self.query(final_order=False)).columns)

    def order_clause(self) -> str:
        return (" ORDER BY " + ", ".join(k.sql() for k in self.order)) if self.order else ""


def _agg_sql(agg: Aggregation) -> str:
    alias = quote(agg.output_name)
    if agg.column == "*":
        if agg.func != "count":
            raise TransformError("Column '*' is only valid with the 'count' aggregation")
        return f"COUNT(*) AS {alias}"
    col = quote(agg.column)
    functions = {
        "sum": f"SUM({col})",
        "mean": f"AVG({col})",
        "min": f"MIN({col})",
        "max": f"MAX({col})",
        "count": f"COUNT({col})",
        "n_unique": f"COUNT(DISTINCT {col})",
        "median": f"MEDIAN({col})",
        "std": f"STDDEV_SAMP({col})",
        "first": f"FIRST({col})",
        "last": f"LAST({col})",
    }
    return f"{functions[agg.func]} AS {alias}"


def _normalize(frame: pl.DataFrame) -> pl.DataFrame:
    """Align DuckDB result types with the Polars backend (e.g. HUGEINT sums -> Int64)."""
    casts = [
        pl.col(name).cast(pl.Int64) for name, dtype in frame.schema.items() if dtype == pl.Int128
    ]
    return frame.with_columns(casts) if casts else frame


class DuckDBBackend:
    """Executes operations by compiling them to DuckDB SQL."""

    name = "duckdb"

    def __init__(self, *, threads: int | None = None, memory_limit: str | None = None) -> None:
        self.threads = threads
        self.memory_limit = memory_limit

    def _connect(self) -> duckdb.DuckDBPyConnection:
        config: dict[str, Any] = {}
        if self.threads:
            config["threads"] = self.threads
        if self.memory_limit:
            config["memory_limit"] = self.memory_limit
        return duckdb.connect(":memory:", config=config)

    def apply(
        self,
        frame: pl.DataFrame,
        operations: Sequence[Operation],
        tables: Mapping[str, pl.DataFrame],
    ) -> pl.DataFrame:
        con = self._connect()
        try:
            con.register(_INPUT, frame.to_arrow())
            for name in {ref for op in operations for ref in op.references()}:
                if name not in tables:
                    raise TransformError(
                        f"Referenced dataset {name!r} is not available",
                        details={"available": sorted(tables)},
                    )
                con.register(name, tables[name].to_arrow())
            plan = _Plan(con=con, source=_INPUT)
            for index, operation in enumerate(operations):
                try:
                    plan = self._apply_one(plan, operation)
                except TransformError:
                    raise
                except duckdb.Error as exc:
                    raise TransformError(
                        f"Operation #{index + 1} ({operation.op}) failed: {exc}",
                        details={"operation": operation.model_dump(), "backend": self.name},
                    ) from exc
            try:
                return _normalize(con.sql(plan.query()).pl())
            except duckdb.Error as exc:
                raise TransformError(
                    f"DuckDB execution failed: {exc}", details={"backend": self.name}
                ) from exc
        finally:
            con.close()

    def _apply_one(self, plan: _Plan, op: Operation) -> _Plan:
        src = plan.current
        match op:
            case FilterOp():
                plan.push(f"SELECT * FROM {src} WHERE {op.expr}")
            case SelectOp():
                self._require(plan, op.columns)
                plan.push(f"SELECT {', '.join(map(quote, op.columns))} FROM {src}")
                plan.order = [k for k in plan.order if k.column in op.columns]
            case DropOp():
                self._require(plan, op.columns)
                plan.push(f"SELECT * EXCLUDE ({', '.join(map(quote, op.columns))}) FROM {src}")
                plan.order = [k for k in plan.order if k.column not in op.columns]
            case RenameOp():
                self._require(plan, list(op.mapping))
                select = ", ".join(
                    f"{quote(c)} AS {quote(op.mapping.get(c, c))}" for c in plan.columns()
                )
                plan.push(f"SELECT {select} FROM {src}")
                for key in plan.order:
                    key.column = op.mapping.get(key.column, key.column)
            case SortOp():
                plan.order = [
                    _OrderKey(c, d, op.nulls_last)
                    for c, d in zip(op.by, op.descending_flags(), strict=True)
                ]
                plan.push(f"SELECT * FROM {src}{plan.order_clause()}")
            case DeduplicateOp():
                self._deduplicate(plan, op)
            case DeriveOp():
                existing = set(plan.columns())
                replaced = [f"{e} AS {quote(c)}" for c, e in op.columns.items() if c in existing]
                added = [f"{e} AS {quote(c)}" for c, e in op.columns.items() if c not in existing]
                star = f"* REPLACE ({', '.join(replaced)})" if replaced else "*"
                plan.push(f"SELECT {', '.join([star, *added])} FROM {src}")
            case CastOp():
                self._require(plan, list(op.columns))
                func = "CAST" if op.strict else "TRY_CAST"
                casts = ", ".join(
                    f"{func}({quote(c)} AS {sql_type(t)}) AS {quote(c)}"
                    for c, t in op.columns.items()
                )
                plan.push(f"SELECT * REPLACE ({casts}) FROM {src}")
            case FillNullOp():
                plan.push(f"SELECT * REPLACE ({self._fill_sql(op)}) FROM {src}")
            case DropNullsOp():
                columns = op.columns or plan.columns()
                condition = " AND ".join(f"{quote(c)} IS NOT NULL" for c in columns)
                plan.push(f"SELECT * FROM {src} WHERE {condition}")
            case JoinOp():
                self._join(plan, op)
                plan.order = []
            case AggregateOp():
                aggs = [_agg_sql(a) for a in op.aggregations]
                if op.group_by:
                    keys = ", ".join(map(quote, op.group_by))
                    plan.push(f"SELECT {keys}, {', '.join(aggs)} FROM {src} GROUP BY {keys}")
                else:
                    plan.push(f"SELECT {', '.join(aggs)} FROM {src}")
                plan.order = []
            case LimitOp():
                plan.push(f"SELECT * FROM {src}{plan.order_clause()} LIMIT {op.n}")
            case SQLOp():
                materialized = plan.con.sql(plan.query()).to_arrow_table()
                name = f"__materialized_{len(plan.ctes)}_{id(materialized)}"
                plan.con.register(name, materialized)
                plan.con.execute(f"CREATE OR REPLACE TEMP VIEW self AS SELECT * FROM {name}")
                plan = _Plan(con=plan.con, source=name)
                plan.push(op.query)
        return plan

    @staticmethod
    def _require(plan: _Plan, columns: Sequence[str]) -> None:
        available = plan.columns()
        missing = [c for c in columns if c not in available]
        if missing:
            raise TransformError(f"Columns not found: {missing}", details={"available": available})

    @staticmethod
    def _fill_sql(op: FillNullOp) -> str:
        if op.values is not None:
            return ", ".join(
                f"COALESCE({quote(c)}, {literal(v)}) AS {quote(c)}" for c, v in op.values.items()
            )
        funcs = {"mean": "AVG", "min": "MIN", "max": "MAX"}
        parts = []
        for column in op.columns or []:
            col = quote(column)
            fill = "0" if op.strategy == "zero" else f"{funcs[str(op.strategy)]}({col}) OVER ()"
            parts.append(f"COALESCE({col}, {fill}) AS {col}")
        return ", ".join(parts)

    @staticmethod
    def _deduplicate(plan: _Plan, op: DeduplicateOp) -> None:
        src = plan.current
        if op.subset is None and not op.order_by:
            plan.push(f"SELECT DISTINCT * FROM {src}")
            plan.order = []
            return
        partition = ", ".join(map(quote, op.subset or plan.columns()))
        # Mirrors Polars: sort ascending with nulls last, then keep the first/last row.
        direction = "DESC NULLS FIRST" if op.keep == "last" else "ASC NULLS LAST"
        order = ", ".join(f"{quote(c)} {direction}" for c in op.order_by) if op.order_by else "NULL"
        plan.push(
            f"SELECT * EXCLUDE (__dataflow_rn) FROM (SELECT *, ROW_NUMBER() OVER "
            f"(PARTITION BY {partition} ORDER BY {order}) AS __dataflow_rn FROM {src}) "
            f"WHERE __dataflow_rn = 1"
        )
        plan.order = []

    @staticmethod
    def _join(plan: _Plan, op: JoinOp) -> None:
        src = plan.current
        right = quote(op.right)
        left_cols = plan.columns()
        right_cols = list(plan.con.sql(f"SELECT * FROM {right}").columns)
        if op.how == "cross":
            right_select = [
                f"r.{quote(c)} AS {quote(c + op.suffix if c in left_cols else c)}"
                for c in right_cols
            ]
            select = ", ".join([*(f"l.{quote(c)}" for c in left_cols), *right_select])
            plan.push(f"SELECT {select} FROM {src} AS l CROSS JOIN {right} AS r")
            return
        condition = " AND ".join(
            f"l.{quote(lk)} = r.{quote(rk)}"
            for lk, rk in zip(op.left_keys, op.right_keys, strict=True)
        )
        if op.how in {"semi", "anti"}:
            keyword = "SEMI" if op.how == "semi" else "ANTI"
            plan.push(f"SELECT l.* FROM {src} AS l {keyword} JOIN {right} AS r ON {condition}")
            return
        key_pairs = dict(zip(op.left_keys, op.right_keys, strict=True))
        left_select = [
            f"COALESCE(l.{quote(c)}, r.{quote(key_pairs[c])}) AS {quote(c)}"
            if c in key_pairs
            else f"l.{quote(c)}"
            for c in left_cols
        ]
        right_select = [
            f"r.{quote(c)} AS {quote(c + op.suffix if c in left_cols else c)}"
            for c in right_cols
            if c not in op.right_keys
        ]
        keyword = {"inner": "INNER", "left": "LEFT", "right": "RIGHT", "full": "FULL OUTER"}[op.how]
        select = ", ".join([*left_select, *right_select])
        plan.push(f"SELECT {select} FROM {src} AS l {keyword} JOIN {right} AS r ON {condition}")

    def sql(self, query: str, tables: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
        con = self._connect()
        try:
            for name, frame in tables.items():
                con.register(name, frame.to_arrow())
            return _normalize(con.sql(query).pl())
        except duckdb.Error as exc:
            raise TransformError(
                f"DuckDB SQL failed: {exc}", details={"backend": self.name, "query": query}
            ) from exc
        finally:
            con.close()
