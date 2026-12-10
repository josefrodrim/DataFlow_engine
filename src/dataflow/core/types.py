"""Shared value types: file formats and data type names."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path

import polars as pl

from dataflow.exceptions import ConfigError, UnsupportedFormatError


class FileFormat(StrEnum):
    """Supported dataset file formats."""

    CSV = "csv"
    JSON = "json"
    JSONL = "jsonl"
    PARQUET = "parquet"

    @property
    def extension(self) -> str:
        return f".{self.value}"

    @classmethod
    def from_path(cls, path: str | Path) -> FileFormat:
        """Infer the format from a file extension (compression suffixes are ignored)."""
        suffixes = [s.lower() for s in Path(path).suffixes]
        while suffixes and suffixes[-1] in {".gz", ".zst", ".zstd"}:
            suffixes.pop()
        if not suffixes:
            raise UnsupportedFormatError(
                f"Cannot infer format of {path!s}: no file extension",
                details={"path": str(path)},
            )
        suffix = suffixes[-1]
        mapping = {
            ".csv": cls.CSV,
            ".tsv": cls.CSV,
            ".txt": cls.CSV,
            ".json": cls.JSON,
            ".jsonl": cls.JSONL,
            ".ndjson": cls.JSONL,
            ".parquet": cls.PARQUET,
            ".pq": cls.PARQUET,
        }
        try:
            return mapping[suffix]
        except KeyError:
            raise UnsupportedFormatError(
                f"Unsupported file extension {suffix!r}",
                details={"path": str(path), "supported": sorted(mapping)},
            ) from None


# Canonical dtype names accepted in configuration files, mapped to Polars and SQL types.
_DTYPES: dict[str, tuple[pl.DataType | type[pl.DataType], str]] = {
    "int8": (pl.Int8, "TINYINT"),
    "int16": (pl.Int16, "SMALLINT"),
    "int32": (pl.Int32, "INTEGER"),
    "int64": (pl.Int64, "BIGINT"),
    "uint8": (pl.UInt8, "UTINYINT"),
    "uint16": (pl.UInt16, "USMALLINT"),
    "uint32": (pl.UInt32, "UINTEGER"),
    "uint64": (pl.UInt64, "UBIGINT"),
    "float32": (pl.Float32, "FLOAT"),
    "float64": (pl.Float64, "DOUBLE"),
    "string": (pl.String, "VARCHAR"),
    "bool": (pl.Boolean, "BOOLEAN"),
    "date": (pl.Date, "DATE"),
    "datetime": (pl.Datetime("us"), "TIMESTAMP"),
}

_ALIASES: dict[str, str] = {
    "int": "int64",
    "integer": "int64",
    "bigint": "int64",
    "float": "float64",
    "double": "float64",
    "str": "string",
    "utf8": "string",
    "varchar": "string",
    "text": "string",
    "boolean": "bool",
    "timestamp": "datetime",
}


def canonical_dtype(name: str) -> str:
    """Normalize a user-provided dtype name (``"int"`` -> ``"int64"``)."""
    key = name.strip().lower()
    key = _ALIASES.get(key, key)
    if key not in _DTYPES:
        raise ConfigError(
            f"Unknown data type {name!r}",
            details={"supported": sorted(set(_DTYPES) | set(_ALIASES))},
        )
    return key


def validate_dtype(name: str) -> str:
    """Like :func:`canonical_dtype` but raises ``ValueError`` (for Pydantic validators)."""
    try:
        return canonical_dtype(name)
    except ConfigError as exc:
        raise ValueError(exc.message) from None


def polars_dtype(name: str) -> pl.DataType | type[pl.DataType]:
    """Return the Polars dtype for a canonical or aliased dtype name."""
    return _DTYPES[canonical_dtype(name)][0]


def sql_type(name: str) -> str:
    """Return the DuckDB SQL type for a canonical or aliased dtype name."""
    return _DTYPES[canonical_dtype(name)][1]


def dtype_name(dtype: pl.DataType) -> str:
    """Return a stable, human-readable name for a Polars dtype."""
    for name, (candidate, _) in _DTYPES.items():
        if dtype == candidate:
            return name
    if isinstance(dtype, pl.Datetime):
        return "datetime"
    return str(dtype).lower()


def supported_dtypes() -> list[str]:
    return sorted(_DTYPES)
