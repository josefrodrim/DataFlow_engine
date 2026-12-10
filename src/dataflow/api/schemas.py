"""Request and response models for the REST API."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from dataflow.core.types import FileFormat
from dataflow.quality.rules import QualityRule

PathField = Field(min_length=1, max_length=1024, description="Path relative to the workspace.")


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class DatasetRequest(_Request):
    path: str = PathField
    format: FileFormat | None = None


class ProfileRequest(DatasetRequest):
    bins: int = Field(default=10, ge=1, le=200)


class QualityRequest(DatasetRequest):
    rules: list[QualityRule] | None = Field(
        default=None, description="Rules to evaluate; baseline checks when omitted."
    )
    references: dict[str, str] = Field(
        default_factory=dict, description="Reference dataset name -> workspace path."
    )


class QueryRequest(_Request):
    sql: str = Field(min_length=1, max_length=100_000)
    tables: dict[str, str] = Field(default_factory=dict, max_length=50)
    limit: int = Field(default=1_000, ge=1, le=100_000)


class PipelineRequest(_Request):
    pipeline: str = PathField
    variables: dict[str, str] = Field(default_factory=dict, max_length=100)
    backend: Literal["polars", "duckdb"] | None = None


class DatasetInfo(BaseModel):
    path: str
    format: str
    size_bytes: int


class DatasetMetadata(DatasetInfo):
    rows: int
    columns: int
    schema_: dict[str, str] = Field(alias="schema")

    model_config = ConfigDict(populate_by_name=True)


class QueryResponse(BaseModel):
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool


class RunAccepted(BaseModel):
    run_id: str
    status: str
    status_url: str


class RunListItem(BaseModel):
    run_id: str
    pipeline: str
    status: str
    backend: str
    started_at: str | None
    duration_seconds: float
    rows_written: int
