"""Declarative data-quality rules.

Rules are Pydantic models discriminated by ``type`` so they can be declared in YAML.
Each rule has a ``severity``: failing ``error`` rules make a report fail, failing
``warning`` rules are reported but do not block.
"""

from __future__ import annotations

import re
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator

from dataflow.core.types import validate_dtype

Severity = Literal["error", "warning"]


class _Rule(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str | None = None
    severity: Severity = "error"

    @property
    def display_name(self) -> str:
        return self.name or self.default_name()

    def default_name(self) -> str:
        raise NotImplementedError

    def references(self) -> set[str]:
        return set()


class SchemaRule(_Rule):
    """Expected columns and (optionally) their dtypes. Use ``"any"`` to skip the dtype."""

    type: Literal["schema"] = "schema"
    columns: dict[str, str] = Field(min_length=1)
    allow_extra: bool = True

    @field_validator("columns")
    @classmethod
    def _check_dtypes(cls, value: dict[str, str]) -> dict[str, str]:
        return {c: ("any" if t == "any" else validate_dtype(t)) for c, t in value.items()}

    def default_name(self) -> str:
        return "schema"


class NotNullRule(_Rule):
    """Missing values: fails when the null ratio of a column exceeds ``max_null_ratio``."""

    type: Literal["not_null"] = "not_null"
    columns: list[str] = Field(min_length=1)
    max_null_ratio: float = Field(default=0.0, ge=0.0, le=1.0)

    def default_name(self) -> str:
        return f"not_null({', '.join(self.columns)})"


class UniqueRule(_Rule):
    """Unique constraint over one or more columns (a composite key)."""

    type: Literal["unique"] = "unique"
    columns: list[str] = Field(min_length=1)

    def default_name(self) -> str:
        return f"unique({', '.join(self.columns)})"


class NoDuplicatesRule(_Rule):
    """Duplicate records: fails when identical rows (over ``subset``) appear twice."""

    type: Literal["no_duplicates"] = "no_duplicates"
    subset: list[str] | None = None

    def default_name(self) -> str:
        return "no_duplicates" if not self.subset else f"no_duplicates({', '.join(self.subset)})"


class RangeRule(_Rule):
    """Numeric range check. Null values are ignored (combine with ``not_null``)."""

    type: Literal["range"] = "range"
    column: str
    min: float | None = None
    max: float | None = None
    inclusive: bool = True

    @model_validator(mode="after")
    def _check_bounds(self) -> RangeRule:
        if self.min is None and self.max is None:
            raise ValueError("range rule requires 'min' and/or 'max'")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("'min' must be <= 'max'")
        return self

    def default_name(self) -> str:
        return f"range({self.column})"


class RegexRule(_Rule):
    """Every non-null value must fully match ``pattern``."""

    type: Literal["regex"] = "regex"
    column: str
    pattern: str

    @field_validator("pattern")
    @classmethod
    def _compile(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error as exc:
            raise ValueError(f"invalid regular expression: {exc}") from exc
        return value

    def default_name(self) -> str:
        return f"regex({self.column})"


class AllowedValuesRule(_Rule):
    """Every non-null value must be one of ``values``."""

    type: Literal["allowed_values"] = "allowed_values"
    column: str
    values: list[Any] = Field(min_length=1)

    def default_name(self) -> str:
        return f"allowed_values({self.column})"


class ReferentialIntegrityRule(_Rule):
    """Every non-null value of ``column`` must exist in ``reference.reference_column``.

    ``reference`` names another dataset (a pipeline dataset or a file path).
    """

    type: Literal["referential"] = "referential"
    column: str
    reference: str
    reference_column: str

    def default_name(self) -> str:
        return f"referential({self.column} -> {self.reference}.{self.reference_column})"

    def references(self) -> set[str]:
        return {self.reference}


class RowCountRule(_Rule):
    type: Literal["row_count"] = "row_count"
    min: int | None = Field(default=None, ge=0)
    max: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def _check_bounds(self) -> RowCountRule:
        if self.min is None and self.max is None:
            raise ValueError("row_count rule requires 'min' and/or 'max'")
        return self

    def default_name(self) -> str:
        return "row_count"


QualityRule = Annotated[
    SchemaRule
    | NotNullRule
    | UniqueRule
    | NoDuplicatesRule
    | RangeRule
    | RegexRule
    | AllowedValuesRule
    | ReferentialIntegrityRule
    | RowCountRule,
    Field(discriminator="type"),
]

_RULES_ADAPTER: TypeAdapter[list[QualityRule]] = TypeAdapter(list[QualityRule])


def parse_rules(data: list[dict[str, Any]]) -> list[QualityRule]:
    """Validate a list of rule mappings (e.g. parsed from YAML)."""
    return _RULES_ADAPTER.validate_python(data)
