"""Evaluate data-quality rules against a dataset and build a structured report."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import polars as pl
from pydantic import BaseModel, Field

from dataflow.core.types import dtype_name
from dataflow.exceptions import QualityCheckError
from dataflow.quality.rules import (
    AllowedValuesRule,
    NoDuplicatesRule,
    NotNullRule,
    QualityRule,
    RangeRule,
    ReferentialIntegrityRule,
    RegexRule,
    RowCountRule,
    SchemaRule,
    Severity,
    UniqueRule,
)

SAMPLE_SIZE = 5
ReferenceLoader = Callable[[str], pl.DataFrame]


class RuleResult(BaseModel):
    rule: str
    type: str
    severity: Severity
    passed: bool
    total_rows: int
    failed_rows: int = 0
    failure_ratio: float = 0.0
    message: str
    sample: list[Any] = Field(default_factory=list)


class QualityReport(BaseModel):
    dataset: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    row_count: int
    column_count: int
    results: list[RuleResult]

    @property
    def passed(self) -> bool:
        """True when no ``error``-severity rule failed."""
        return all(r.passed or r.severity == "warning" for r in self.results)

    @property
    def errors(self) -> list[RuleResult]:
        return [r for r in self.results if not r.passed and r.severity == "error"]

    @property
    def warnings(self) -> list[RuleResult]:
        return [r for r in self.results if not r.passed and r.severity == "warning"]

    def summary(self) -> dict[str, Any]:
        total = len(self.results)
        passed = sum(r.passed for r in self.results)
        return {
            "dataset": self.dataset,
            "passed": self.passed,
            "rules": total,
            "rules_passed": passed,
            "errors": len(self.errors),
            "warnings": len(self.warnings),
            "score": round(passed / total, 4) if total else 1.0,
        }

    def to_dict(self) -> dict[str, Any]:
        payload = self.model_dump(mode="json")
        payload["summary"] = self.summary()
        return payload

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    def raise_on_failure(self) -> None:
        if not self.passed:
            names = ", ".join(r.rule for r in self.errors)
            raise QualityCheckError(
                f"Data quality checks failed for {self.dataset!r}: {names}",
                details=self.summary(),
            )


def _sample(series: pl.Series) -> list[Any]:
    return series.head(SAMPLE_SIZE).to_list()


def _result(
    rule: QualityRule,
    total: int,
    failed: int,
    message: str,
    sample: list[Any] | None = None,
    *,
    passed: bool | None = None,
) -> RuleResult:
    return RuleResult(
        rule=rule.display_name,
        type=rule.type,
        severity=rule.severity,
        passed=failed == 0 if passed is None else passed,
        total_rows=total,
        failed_rows=failed,
        failure_ratio=round(failed / total, 6) if total else 0.0,
        message=message,
        sample=sample or [],
    )


def _missing_columns(
    rule: QualityRule, frame: pl.DataFrame, columns: Sequence[str]
) -> RuleResult | None:
    missing = [c for c in columns if c not in frame.columns]
    if not missing:
        return None
    return RuleResult(
        rule=rule.display_name,
        type=rule.type,
        severity=rule.severity,
        passed=False,
        total_rows=frame.height,
        failed_rows=frame.height,
        failure_ratio=1.0 if frame.height else 0.0,
        message=f"Missing columns: {missing}",
    )


class QualityEngine:
    """Runs rules against a Polars DataFrame."""

    def __init__(
        self,
        references: Mapping[str, pl.DataFrame] | None = None,
        reference_loader: ReferenceLoader | None = None,
    ) -> None:
        self._references = dict(references or {})
        self._loader = reference_loader

    def _reference(self, name: str) -> pl.DataFrame:
        if name in self._references:
            return self._references[name]
        if self._loader is None:
            raise QualityCheckError(f"Reference dataset {name!r} is not available")
        frame = self._loader(name)
        self._references[name] = frame
        return frame

    def run(
        self, frame: pl.DataFrame, rules: Sequence[QualityRule], dataset: str = "dataset"
    ) -> QualityReport:
        results = [self.evaluate(frame, rule) for rule in rules]
        return QualityReport(
            dataset=dataset, row_count=frame.height, column_count=frame.width, results=results
        )

    def evaluate(self, frame: pl.DataFrame, rule: QualityRule) -> RuleResult:
        total = frame.height
        match rule:
            case SchemaRule():
                return self._schema(frame, rule)
            case NotNullRule():
                if missing := _missing_columns(rule, frame, rule.columns):
                    return missing
                nulls = {c: frame[c].null_count() for c in rule.columns}
                worst = max(nulls.values())
                ratio = worst / total if total else 0.0
                offenders = {
                    c: n for c, n in nulls.items() if total and n / total > rule.max_null_ratio
                }
                any_null = frame.select(
                    pl.any_horizontal(pl.col(rule.columns).is_null()).sum()
                ).item()
                return _result(
                    rule,
                    total,
                    int(any_null),
                    f"Null counts {nulls}; max allowed ratio {rule.max_null_ratio}"
                    if offenders
                    else f"Null ratio {ratio:.4f} within limit {rule.max_null_ratio}",
                    passed=not offenders,
                )
            case UniqueRule():
                if missing := _missing_columns(rule, frame, rule.columns):
                    return missing
                # SQL semantics: rows whose key is entirely null do not violate uniqueness.
                keyed = frame.select(
                    pl.any_horizontal(pl.col(rule.columns).is_not_null())
                ).to_series()
                dup_mask = frame.select(rule.columns).is_duplicated() & keyed
                failed = int(dup_mask.sum())
                sample = frame.filter(dup_mask).select(rule.columns).unique(maintain_order=True)
                return _result(
                    rule,
                    total,
                    failed,
                    f"{failed} rows share a non-unique key" if failed else "All keys unique",
                    sample.head(SAMPLE_SIZE).to_dicts(),
                )
            case NoDuplicatesRule():
                subset = rule.subset or frame.columns
                if missing := _missing_columns(rule, frame, subset):
                    return missing
                failed = total - frame.select(subset).n_unique() if total else 0
                return _result(
                    rule,
                    total,
                    failed,
                    f"{failed} duplicate records" if failed else "No duplicate records",
                )
            case RangeRule():
                if missing := _missing_columns(rule, frame, [rule.column]):
                    return missing
                col = pl.col(rule.column)
                ok = pl.lit(True)
                if rule.min is not None:
                    ok = ok & ((col >= rule.min) if rule.inclusive else (col > rule.min))
                if rule.max is not None:
                    ok = ok & ((col <= rule.max) if rule.inclusive else (col < rule.max))
                bad = frame.filter(col.is_not_null() & ~ok)[rule.column]
                return _result(
                    rule,
                    total,
                    bad.len(),
                    f"{bad.len()} values outside [{rule.min}, {rule.max}]"
                    if bad.len()
                    else "All values within range",
                    _sample(bad),
                )
            case RegexRule():
                if missing := _missing_columns(rule, frame, [rule.column]):
                    return missing
                pattern = f"^(?:{rule.pattern})$"
                values = frame[rule.column].cast(pl.String)
                bad = values.filter(values.is_not_null() & ~values.str.contains(pattern))
                return _result(
                    rule,
                    total,
                    bad.len(),
                    f"{bad.len()} values do not match {rule.pattern!r}"
                    if bad.len()
                    else "All values match pattern",
                    _sample(bad),
                )
            case AllowedValuesRule():
                if missing := _missing_columns(rule, frame, [rule.column]):
                    return missing
                series = frame[rule.column]
                allowed = pl.Series(rule.values).cast(series.dtype, strict=False)
                bad = series.filter(series.is_not_null() & ~series.is_in(allowed.implode()))
                return _result(
                    rule,
                    total,
                    bad.len(),
                    f"{bad.len()} values not in allowed set" if bad.len() else "All values allowed",
                    _sample(bad.unique(maintain_order=True)),
                )
            case ReferentialIntegrityRule():
                if missing := _missing_columns(rule, frame, [rule.column]):
                    return missing
                reference = self._reference(rule.reference)
                if rule.reference_column not in reference.columns:
                    raise QualityCheckError(
                        f"Column {rule.reference_column!r} not found in {rule.reference!r}"
                    )
                keys = reference[rule.reference_column].drop_nulls().unique()
                series = frame[rule.column]
                bad = series.filter(
                    series.is_not_null()
                    & ~series.is_in(keys.cast(series.dtype, strict=False).implode())
                )
                return _result(
                    rule,
                    total,
                    bad.len(),
                    f"{bad.len()} values have no match in {rule.reference}.{rule.reference_column}"
                    if bad.len()
                    else "All references resolved",
                    _sample(bad.unique(maintain_order=True)),
                )
            case RowCountRule():
                too_few = rule.min is not None and total < rule.min
                too_many = rule.max is not None and total > rule.max
                return _result(
                    rule,
                    total,
                    0,
                    f"Row count {total} outside [{rule.min}, {rule.max}]"
                    if too_few or too_many
                    else f"Row count {total} within bounds",
                    passed=not (too_few or too_many),
                )
        raise QualityCheckError(f"Unsupported rule {rule!r}")  # pragma: no cover

    @staticmethod
    def _schema(frame: pl.DataFrame, rule: SchemaRule) -> RuleResult:
        problems: list[str] = []
        actual = {name: dtype_name(dtype) for name, dtype in frame.schema.items()}
        for column, expected in rule.columns.items():
            if column not in actual:
                problems.append(f"missing column {column!r}")
            elif expected != "any" and actual[column] != expected:
                problems.append(f"{column!r} is {actual[column]}, expected {expected}")
        if not rule.allow_extra:
            extra = sorted(set(actual) - set(rule.columns))
            if extra:
                problems.append(f"unexpected columns {extra}")
        return RuleResult(
            rule=rule.display_name,
            type=rule.type,
            severity=rule.severity,
            passed=not problems,
            total_rows=frame.height,
            message="; ".join(problems) if problems else "Schema matches",
            sample=problems[:SAMPLE_SIZE],
        )


def default_rules(frame: pl.DataFrame) -> list[QualityRule]:
    """Baseline rules used when none are configured: warn on nulls and duplicates."""
    rules: list[QualityRule] = [NotNullRule(columns=[c], severity="warning") for c in frame.columns]
    rules.append(NoDuplicatesRule(severity="warning"))
    return rules


def run_quality_checks(
    frame: pl.DataFrame,
    rules: Sequence[QualityRule] | None = None,
    *,
    dataset: str = "dataset",
    references: Mapping[str, pl.DataFrame] | None = None,
    reference_loader: ReferenceLoader | None = None,
) -> QualityReport:
    """Convenience wrapper: run ``rules`` (or :func:`default_rules`) on ``frame``."""
    engine = QualityEngine(references, reference_loader)
    return engine.run(frame, list(rules) if rules is not None else default_rules(frame), dataset)
