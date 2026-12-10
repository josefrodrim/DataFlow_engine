"""Pipeline configuration schema.

A pipeline is declared in YAML with four sections:

* ``sources``: named input datasets read from files.
* ``steps``: named datasets derived from other datasets via operations or SQL.
* ``quality``: rule sets evaluated against named datasets.
* ``sinks``: named outputs written to files.

Sources and steps share one namespace of dataset names. Dependencies between nodes
are derived from these references and executed in topological order.
"""

from __future__ import annotations

from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from dataflow.core.types import FileFormat
from dataflow.io.options import ReadOptions, WriteOptions
from dataflow.quality.rules import QualityRule
from dataflow.transform.operations import Operation

NAME_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceConfig(_Model):
    path: str = Field(min_length=1)
    format: FileFormat | None = None
    options: ReadOptions = Field(default_factory=ReadOptions)
    streaming: bool = False


class StepConfig(_Model):
    """A derived dataset: ``input`` + ``operations``, or a ``sql`` query over ``inputs``."""

    description: str = ""
    input: str | None = None
    operations: list[Operation] = Field(default_factory=list)
    sql: str | None = None
    inputs: list[str] = Field(default_factory=list)
    backend: Literal["polars", "duckdb"] | None = None

    @model_validator(mode="after")
    def _check_mode(self) -> Self:
        if self.sql is not None:
            if self.input is not None or self.operations:
                raise ValueError("a SQL step cannot also declare 'input' or 'operations'")
            if not self.inputs:
                raise ValueError("a SQL step must list the datasets it reads in 'inputs'")
        elif self.input is None:
            raise ValueError("a step requires either 'input' (with operations) or 'sql'")
        elif self.inputs:
            raise ValueError("'inputs' is only valid for SQL steps")
        return self

    def dependencies(self) -> set[str]:
        if self.sql is not None:
            return set(self.inputs)
        deps = {self.input} if self.input else set()
        for operation in self.operations:
            deps |= operation.references()
        return deps


class QualityCheckConfig(_Model):
    dataset: str
    rules: list[QualityRule] = Field(min_length=1)
    on_failure: Literal["fail", "warn"] = "fail"


class SinkConfig(_Model):
    input: str
    path: str = Field(min_length=1)
    format: FileFormat | None = None
    options: WriteOptions = Field(default_factory=WriteOptions)


class PipelineSettings(_Model):
    backend: Literal["polars", "duckdb"] = "polars"
    retries: int = Field(default=0, ge=0, le=10)
    retry_delay_seconds: float = Field(default=0.0, ge=0.0, le=300.0)
    retry_backoff: float = Field(default=2.0, ge=1.0, le=10.0)
    fail_fast: bool = True


class PipelineConfig(_Model):
    name: str = Field(pattern=r"^[A-Za-z0-9_.-]+$")
    description: str = ""
    version: str = "1"
    variables: dict[str, str] = Field(default_factory=dict)
    settings: PipelineSettings = Field(default_factory=PipelineSettings)
    sources: dict[str, SourceConfig] = Field(min_length=1)
    steps: dict[str, StepConfig] = Field(default_factory=dict)
    quality: list[QualityCheckConfig] = Field(default_factory=list)
    sinks: dict[str, SinkConfig] = Field(default_factory=dict)

    @field_validator("version", mode="before")
    @classmethod
    def _stringify_version(cls, value: Any) -> Any:
        return str(value) if isinstance(value, int | float) else value

    @model_validator(mode="after")
    def _check_references(self) -> Self:
        import re

        errors: list[str] = []
        for kind, names in (("source", self.sources), ("step", self.steps), ("sink", self.sinks)):
            for name in names:
                if not re.match(NAME_PATTERN, name):
                    errors.append(f"invalid {kind} name {name!r} (use letters, digits, _)")
        overlap = set(self.sources) & set(self.steps)
        if overlap:
            errors.append(f"names used by both sources and steps: {sorted(overlap)}")
        datasets = self.dataset_names
        for name, step in self.steps.items():
            for dep in sorted(step.dependencies()):
                if dep not in datasets:
                    errors.append(f"step {name!r} references unknown dataset {dep!r}")
                if dep == name:
                    errors.append(f"step {name!r} references itself")
        for index, check in enumerate(self.quality):
            if check.dataset not in datasets:
                errors.append(f"quality[{index}] references unknown dataset {check.dataset!r}")
        for name, sink in self.sinks.items():
            if sink.input not in datasets:
                errors.append(f"sink {name!r} references unknown dataset {sink.input!r}")
        if errors:
            raise ValueError("; ".join(errors))
        return self

    @property
    def dataset_names(self) -> set[str]:
        return set(self.sources) | set(self.steps)
