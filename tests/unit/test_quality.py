from __future__ import annotations

import json
from typing import Any

import polars as pl
import pytest
from pydantic import ValidationError

from dataflow.exceptions import QualityCheckError
from dataflow.quality import QualityEngine, default_rules, parse_rules, run_quality_checks


def check(frame: pl.DataFrame, rule: dict[str, Any], **kwargs: Any) -> Any:
    return run_quality_checks(frame, parse_rules([rule]), **kwargs).results[0]


def test_schema_rule(inventory_df: pl.DataFrame) -> None:
    ok = check(inventory_df, {"type": "schema", "columns": {"sku": "string", "quantity": "int"}})
    assert ok.passed
    bad = check(
        inventory_df,
        {"type": "schema", "columns": {"sku": "int64", "nope": "any"}, "allow_extra": False},
    )
    assert not bad.passed
    assert "missing column 'nope'" in bad.message
    assert "unexpected columns" in bad.message
    assert "expected int64" in bad.message


def test_not_null(inventory_df: pl.DataFrame) -> None:
    result = check(inventory_df, {"type": "not_null", "columns": ["sku", "quantity"]})
    assert not result.passed
    assert result.failed_rows == 2
    tolerant = check(inventory_df, {"type": "not_null", "columns": ["sku"], "max_null_ratio": 0.2})
    assert tolerant.passed
    assert check(inventory_df, {"type": "not_null", "columns": ["warehouse_id"]}).passed


def test_unique(inventory_df: pl.DataFrame) -> None:
    result = check(inventory_df, {"type": "unique", "columns": ["sku"]})
    assert not result.passed
    assert result.failed_rows == 2
    assert result.sample == [{"sku": "SKU-002"}]
    nulls = pl.DataFrame({"k": [None, None, 1]})
    assert check(nulls, {"type": "unique", "columns": ["k"]}).passed


def test_no_duplicates(inventory_df: pl.DataFrame) -> None:
    result = check(inventory_df, {"type": "no_duplicates", "subset": ["sku", "warehouse_id"]})
    assert result.failed_rows == 1
    full = check(inventory_df, {"type": "no_duplicates"})
    assert full.passed  # quantity differs between the SKU-002 rows
    assert check(inventory_df.head(0), {"type": "no_duplicates"}).passed


def test_range(inventory_df: pl.DataFrame) -> None:
    result = check(inventory_df, {"type": "range", "column": "quantity", "min": 0, "max": 9})
    assert result.failed_rows == 2
    assert sorted(result.sample) == [-3, 10]
    exclusive = check(
        inventory_df, {"type": "range", "column": "quantity", "min": 1, "inclusive": False}
    )
    assert exclusive.failed_rows == 2  # 1 and -3
    upper = check(
        inventory_df, {"type": "range", "column": "unit_cost", "max": 10, "inclusive": False}
    )
    assert upper.failed_rows == 1


def test_regex_and_allowed(inventory_df: pl.DataFrame) -> None:
    regex = check(inventory_df, {"type": "regex", "column": "sku", "pattern": r"SKU-00[1-3]"})
    assert regex.sample == ["SKU-005"]
    allowed = check(
        inventory_df, {"type": "allowed_values", "column": "category", "values": ["tools"]}
    )
    assert allowed.failed_rows == 3
    assert allowed.sample == ["parts"]


def test_referential(inventory_df: pl.DataFrame, warehouses_df: pl.DataFrame) -> None:
    rule = {
        "type": "referential",
        "column": "warehouse_id",
        "reference": "wh",
        "reference_column": "warehouse_id",
    }
    result = check(inventory_df, rule, references={"wh": warehouses_df})
    assert result.sample == ["WH-09"]
    loaded = check(inventory_df, rule, reference_loader=lambda name: warehouses_df)
    assert loaded.failed_rows == 1
    with pytest.raises(QualityCheckError, match="not available"):
        check(inventory_df, rule)
    with pytest.raises(QualityCheckError, match="not found"):
        check(inventory_df, {**rule, "reference_column": "x"}, references={"wh": warehouses_df})


def test_row_count(inventory_df: pl.DataFrame) -> None:
    assert check(inventory_df, {"type": "row_count", "min": 1, "max": 10}).passed
    assert not check(inventory_df, {"type": "row_count", "max": 2}).passed


def test_missing_columns(inventory_df: pl.DataFrame) -> None:
    for rule in [
        {"type": "not_null", "columns": ["x"]},
        {"type": "unique", "columns": ["x"]},
        {"type": "no_duplicates", "subset": ["x"]},
        {"type": "range", "column": "x", "min": 0},
        {"type": "regex", "column": "x", "pattern": "a"},
        {"type": "allowed_values", "column": "x", "values": [1]},
        {"type": "referential", "column": "x", "reference": "r", "reference_column": "y"},
    ]:
        result = check(inventory_df, rule)
        assert not result.passed
        assert "Missing columns" in result.message


def test_report(inventory_df: pl.DataFrame) -> None:
    rules = parse_rules(
        [
            {"type": "not_null", "columns": ["sku"], "severity": "warning", "name": "sku present"},
            {"type": "row_count", "min": 1},
        ]
    )
    report = QualityEngine().run(inventory_df, rules, "inv")
    assert report.passed
    assert [w.rule for w in report.warnings] == ["sku present"]
    summary = report.summary()
    assert summary == {
        "dataset": "inv",
        "passed": True,
        "rules": 2,
        "rules_passed": 1,
        "errors": 0,
        "warnings": 1,
        "score": 0.5,
    }
    payload = json.loads(report.to_json())
    assert payload["summary"]["rules"] == 2
    report.raise_on_failure()

    failing = QualityEngine().run(inventory_df, parse_rules([{"type": "row_count", "max": 1}]))
    with pytest.raises(QualityCheckError):
        failing.raise_on_failure()
    assert QualityEngine().run(inventory_df, []).summary()["score"] == 1.0


def test_default_rules(inventory_df: pl.DataFrame) -> None:
    rules = default_rules(inventory_df)
    assert len(rules) == inventory_df.width + 1
    report = run_quality_checks(inventory_df)
    assert report.passed  # defaults are warnings only
    assert report.warnings


@pytest.mark.parametrize(
    "rule",
    [
        {"type": "range", "column": "a"},
        {"type": "range", "column": "a", "min": 5, "max": 1},
        {"type": "regex", "column": "a", "pattern": "("},
        {"type": "row_count"},
        {"type": "schema", "columns": {"a": "weird"}},
        {"type": "unknown"},
        {"type": "not_null", "columns": ["a"], "severity": "fatal"},
    ],
)
def test_rule_validation(rule: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        parse_rules([rule])
