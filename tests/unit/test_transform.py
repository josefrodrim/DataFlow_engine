from __future__ import annotations

from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError

from dataflow.exceptions import BackendError, TransformError
from dataflow.transform import (
    available_backends,
    get_backend,
    parse_operation,
    parse_operations,
    register_backend,
)
from dataflow.transform.backends import DuckDBBackend, PolarsBackend
from dataflow.transform.backends.duckdb_backend import literal, quote

BACKENDS = ["polars", "duckdb"]

LEFT = pl.DataFrame(
    {
        "id": [1, 2, 2, 3, None],
        "qty": [10, None, 5, 7, 1],
        "cat": ["a", "b", "b", "a", None],
    }
)
RIGHT = pl.DataFrame({"id": [1, 2, 4], "qty": [100, 200, 400], "name": ["x", "y", "z"]})


def run(backend: str, ops: list[dict[str, Any]], frame: pl.DataFrame = LEFT) -> pl.DataFrame:
    return get_backend(backend).apply(frame, parse_operations(ops), {"r": RIGHT})


def canonical(frame: pl.DataFrame) -> pl.DataFrame:
    cols = sorted(frame.columns)
    return frame.select(cols).sort(cols, nulls_last=True)


PARITY_CASES: list[list[dict[str, Any]]] = [
    [{"op": "filter", "expr": "qty > 4 AND cat = 'a'"}],
    [{"op": "select", "columns": ["id"]}],
    [{"op": "drop", "columns": ["cat"]}],
    [{"op": "deduplicate"}],
    [{"op": "deduplicate", "subset": ["id"], "keep": "first", "order_by": ["qty"]}],
    [{"op": "deduplicate", "subset": ["id"], "keep": "last", "order_by": ["qty"]}],
    [{"op": "derive", "columns": {"double": "qty * 2", "qty": "qty + 1"}}],
    [{"op": "cast", "columns": {"qty": "float64", "id": "string"}}],
    [{"op": "cast", "columns": {"cat": "int64"}, "strict": False}],
    [{"op": "fill_null", "values": {"qty": 0, "cat": "none"}}],
    *[
        [{"op": "fill_null", "strategy": s, "columns": ["qty"]}]
        for s in ["mean", "min", "max", "zero"]
    ],
    [{"op": "drop_nulls"}],
    [{"op": "drop_nulls", "columns": ["qty"]}],
    [{"op": "rename", "mapping": {"qty": "quantity"}}, {"op": "select", "columns": ["quantity"]}],
    [
        {
            "op": "aggregate",
            "group_by": ["cat"],
            "aggregations": [
                {"column": "qty", "func": f}
                for f in ["sum", "mean", "min", "max", "count", "n_unique", "median", "std"]
            ]
            + [{"column": "*", "func": "count", "alias": "rows"}],
        }
    ],
    [{"op": "aggregate", "aggregations": [{"column": "qty", "func": "sum", "alias": "total"}]}],
    [{"op": "sql", "query": "SELECT cat, SUM(qty) AS s FROM self GROUP BY cat"}],
    [
        {
            "op": "sql",
            "query": "SELECT s.id, r.name FROM self s JOIN r ON s.id = r.id",
            "tables": ["r"],
        }
    ],
    [{"op": "join", "right": "r", "left_on": "id", "right_on": "id"}],
    *[
        [{"op": "join", "right": "r", "on": "id", "how": h}]
        for h in ["inner", "left", "right", "full", "semi", "anti"]
    ],
    [{"op": "select", "columns": ["id"]}, {"op": "join", "right": "r", "how": "cross"}],
]


@pytest.mark.parametrize("ops", PARITY_CASES, ids=lambda ops: "-".join(o["op"] for o in ops))
def test_backend_parity(ops: list[dict[str, Any]]) -> None:
    """Both backends must produce the same rows (order-insensitive)."""
    polars_out = canonical(run("polars", ops))
    duckdb_out = canonical(run("duckdb", ops))
    assert polars_out.equals(duckdb_out), f"\n{polars_out}\n{duckdb_out}"


@pytest.mark.parametrize("backend", BACKENDS)
def test_sort_and_limit_order(backend: str) -> None:
    out = run(
        backend,
        [
            {"op": "sort", "by": ["cat", "qty"], "descending": [False, True]},
            {"op": "filter", "expr": "qty IS NOT NULL"},
            {"op": "limit", "n": 3},
        ],
    )
    assert out["qty"].to_list() == [10, 7, 5]


@pytest.mark.parametrize("backend", BACKENDS)
def test_sort_survives_rename(backend: str) -> None:
    out = run(
        backend,
        [
            {"op": "sort", "by": ["qty"], "nulls_last": True},
            {"op": "rename", "mapping": {"qty": "q"}},
            {"op": "drop", "columns": ["cat"]},
        ],
    )
    assert out["q"].to_list() == [1, 5, 7, 10, None]


@pytest.mark.parametrize("backend", BACKENDS)
def test_join_suffix_and_key_names(backend: str) -> None:
    out = run(backend, [{"op": "join", "right": "r", "on": "id", "how": "left", "suffix": "_r"}])
    assert set(out.columns) == {"id", "qty", "cat", "qty_r", "name"}


@pytest.mark.parametrize("backend", BACKENDS)
def test_join_different_key_names(backend: str) -> None:
    right = RIGHT.rename({"id": "rid"})
    out = get_backend(backend).apply(
        LEFT,
        parse_operations([{"op": "join", "right": "r", "left_on": "id", "right_on": "rid"}]),
        {"r": right},
    )
    assert "rid" not in out.columns
    assert sorted(out["id"].to_list()) == [1, 2, 2]


@pytest.mark.parametrize("backend", BACKENDS)
def test_sql_method(backend: str) -> None:
    out = get_backend(backend).sql(
        "SELECT cat, COUNT(*) AS n FROM inv GROUP BY cat ORDER BY cat", {"inv": LEFT}
    )
    assert out.filter(pl.col("cat") == "b")["n"][0] == 2
    assert out.schema["n"] in (pl.Int64, pl.UInt32)


@pytest.mark.parametrize("backend", BACKENDS)
def test_errors(backend: str) -> None:
    impl = get_backend(backend)
    with pytest.raises(TransformError):
        impl.apply(LEFT, parse_operations([{"op": "select", "columns": ["nope"]}]), {})
    with pytest.raises(TransformError, match="not available"):
        impl.apply(LEFT, parse_operations([{"op": "join", "right": "missing", "on": "id"}]), {})
    with pytest.raises(TransformError):
        impl.apply(LEFT, parse_operations([{"op": "filter", "expr": "nope > 1"}]), {})
    with pytest.raises(TransformError):
        impl.apply(
            LEFT,
            parse_operations(
                [{"op": "aggregate", "aggregations": [{"column": "*", "func": "sum"}]}]
            ),
            {},
        )
    with pytest.raises(TransformError):
        impl.sql("SELECT * FROM missing_table", {})
    with pytest.raises(TransformError):
        impl.apply(LEFT, parse_operations([{"op": "cast", "columns": {"cat": "int64"}}]), {})


def test_polars_streaming_backend() -> None:
    out = PolarsBackend(streaming=True).apply(
        LEFT, parse_operations([{"op": "filter", "expr": "qty > 4"}]), {}
    )
    assert out.height == 3


def test_duckdb_backend_config() -> None:
    backend = DuckDBBackend(threads=2, memory_limit="512MB")
    out = backend.apply(LEFT, parse_operations([{"op": "limit", "n": 2}]), {})
    assert out.height == 2


def test_duckdb_rename_requires_existing_column() -> None:
    with pytest.raises(TransformError, match="not found"):
        run("duckdb", [{"op": "rename", "mapping": {"missing": "x"}}])
    with pytest.raises(TransformError, match="not found"):
        run("duckdb", [{"op": "drop", "columns": ["missing"]}])


def test_literal_and_quote() -> None:
    from datetime import date, datetime

    assert quote('a"b') == '"a""b"'
    assert literal(None) == "NULL"
    assert literal(True) == "TRUE"
    assert literal(False) == "FALSE"
    assert literal(3) == "3"
    assert literal(1.5) == "1.5"
    assert literal(float("nan")) == "CAST('nan' AS DOUBLE)"
    assert literal("it's") == "'it''s'"
    assert literal(date(2024, 1, 2)) == "DATE '2024-01-02'"
    assert literal(datetime(2024, 1, 2, 3, 4)) == "TIMESTAMP '2024-01-02 03:04:00'"


def test_registry() -> None:
    assert available_backends() == ["duckdb", "polars"]
    with pytest.raises(BackendError):
        get_backend("spark")
    register_backend("custom", PolarsBackend)
    assert get_backend("custom").name == "polars"


class TestOperationValidation:
    def test_unknown_op(self) -> None:
        with pytest.raises(ValidationError):
            parse_operation({"op": "explode"})

    def test_extra_field(self) -> None:
        with pytest.raises(ValidationError):
            parse_operation({"op": "filter", "expr": "a > 1", "bogus": 1})

    def test_sort_lengths(self) -> None:
        with pytest.raises(ValidationError):
            parse_operation({"op": "sort", "by": ["a", "b"], "descending": [True]})

    def test_fill_null_modes(self) -> None:
        with pytest.raises(ValidationError):
            parse_operation({"op": "fill_null"})
        with pytest.raises(ValidationError):
            parse_operation({"op": "fill_null", "strategy": "mean"})

    @pytest.mark.parametrize(
        "spec",
        [
            {"op": "join", "right": "r"},
            {"op": "join", "right": "r", "on": "a", "left_on": "a"},
            {"op": "join", "right": "r", "left_on": ["a", "b"], "right_on": ["a"]},
            {"op": "join", "right": "r", "how": "cross", "on": "a"},
        ],
    )
    def test_join_keys(self, spec: dict[str, Any]) -> None:
        with pytest.raises(ValidationError):
            parse_operation(spec)

    def test_join_references(self) -> None:
        op = parse_operation({"op": "join", "right": "r", "on": "a"})
        assert op.references() == {"r"}
        assert parse_operation({"op": "sql", "query": "x", "tables": ["t"]}).references() == {"t"}
        assert parse_operation({"op": "limit", "n": 1}).references() == set()

    def test_aggregate_duplicate_outputs(self) -> None:
        with pytest.raises(ValidationError):
            parse_operation(
                {
                    "op": "aggregate",
                    "aggregations": [
                        {"column": "a", "func": "sum"},
                        {"column": "b", "func": "sum", "alias": "a_sum"},
                    ],
                }
            )

    def test_cast_dtype_validation(self) -> None:
        with pytest.raises(ValidationError):
            parse_operation({"op": "cast", "columns": {"a": "complex"}})
