"""Typed read/write options shared by all readers and writers."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from dataflow.core.types import validate_dtype

ParquetCompression = Literal["zstd", "snappy", "gzip", "lz4", "brotli", "uncompressed"]
TextCompression = Literal["uncompressed", "gzip", "zstd"]
Compression = Literal["zstd", "snappy", "gzip", "lz4", "brotli", "uncompressed"]


class ReadOptions(BaseModel):
    """Options controlling how a dataset is read.

    Options that do not apply to a format (for example ``delimiter`` for Parquet) are
    ignored by that format's reader.
    """

    model_config = ConfigDict(extra="forbid")

    delimiter: str = Field(default=",", min_length=1, max_length=1)
    encoding: str = "utf-8"
    has_header: bool = True
    quote_char: str | None = '"'
    skip_rows: int = Field(default=0, ge=0)
    null_values: list[str] = Field(default_factory=list)
    infer_schema_length: int | None = Field(default=10_000, ge=0)
    schema_overrides: dict[str, str] = Field(default_factory=dict)
    ignore_errors: bool = False
    validate_encoding: bool = True
    try_parse_dates: bool = False

    @field_validator("schema_overrides")
    @classmethod
    def _check_dtypes(cls, value: dict[str, str]) -> dict[str, str]:
        return {column: validate_dtype(dtype) for column, dtype in value.items()}

    @field_validator("encoding")
    @classmethod
    def _check_encoding(cls, value: str) -> str:
        import codecs

        try:
            return codecs.lookup(value).name
        except LookupError as exc:
            raise ValueError(f"Unknown text encoding {value!r}") from exc

    @property
    def is_utf8(self) -> bool:
        return self.encoding == "utf-8"


class WriteOptions(BaseModel):
    """Options controlling how a dataset is written."""

    model_config = ConfigDict(extra="forbid")

    compression: Compression = "uncompressed"
    partition_by: list[str] = Field(default_factory=list)
    delimiter: str = Field(default=",", min_length=1, max_length=1)
    include_header: bool = True
    overwrite: bool = True
    row_group_size: int | None = Field(default=None, gt=0)
