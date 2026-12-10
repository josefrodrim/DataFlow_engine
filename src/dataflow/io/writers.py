"""Dataset writers for CSV, JSON, JSONL and Parquet with compression and partitioning.

Partitioned output uses the Hive layout ``<root>/<col>=<value>/part-00000.<ext>``.
Partition columns are stored in directory names, not inside the files, and are
restored by :mod:`dataflow.io.readers`.
"""

from __future__ import annotations

import gzip
import shutil
from pathlib import Path
from typing import Any, ClassVar, get_args

import polars as pl

from dataflow.core.interfaces import DatasetWriter
from dataflow.core.types import FileFormat
from dataflow.exceptions import UnsupportedFormatError, WriterError
from dataflow.io.options import ParquetCompression, TextCompression, WriteOptions

NULL_PARTITION = "__HIVE_DEFAULT_PARTITION__"
_UNSAFE_PARTITION_CHARS = str.maketrans(dict.fromkeys('/\\:*?"<>|', "_"))


def _partition_dir_name(column: str, value: Any) -> str:
    rendered = NULL_PARTITION if value is None else str(value).translate(_UNSAFE_PARTITION_CHARS)
    if rendered in {"", ".", ".."}:
        rendered = f"_{rendered}_"
    return f"{column}={rendered}"


class _BaseWriter:
    format: FileFormat
    allowed_compression: ClassVar[tuple[str, ...]]

    def _write_file(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> None:
        raise NotImplementedError

    def _check_compression(self, options: WriteOptions) -> None:
        if options.compression not in self.allowed_compression:
            raise WriterError(
                f"Compression {options.compression!r} is not supported for {self.format.value}",
                details={"supported": list(self.allowed_compression)},
            )

    def write(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> list[Path]:
        self._check_compression(options)
        if path.exists() and not options.overwrite:
            raise WriterError(f"Output already exists: {path}", details={"path": str(path)})
        missing = [c for c in options.partition_by if c not in frame.columns]
        if missing:
            raise WriterError(
                f"Partition columns not found: {missing}", details={"columns": frame.columns}
            )
        try:
            if options.partition_by:
                return self._write_partitioned(frame, path, options)
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.is_dir():
                shutil.rmtree(path)
            self._write_file(frame, path, options)
            return [path]
        except WriterError:
            raise
        except Exception as exc:
            raise WriterError(
                f"Failed to write {self.format.value} dataset {path}: {exc}",
                details={"path": str(path)},
            ) from exc

    def _write_partitioned(
        self, frame: pl.DataFrame, root: Path, options: WriteOptions
    ) -> list[Path]:
        if root.is_file():
            root.unlink()
        elif root.is_dir():
            shutil.rmtree(root)
        root.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []
        groups = frame.partition_by(
            options.partition_by, as_dict=True, include_key=False, maintain_order=True
        )
        for key, group in groups.items():
            directory = root.joinpath(
                *(_partition_dir_name(c, v) for c, v in zip(options.partition_by, key, strict=True))
            )
            directory.mkdir(parents=True, exist_ok=True)
            target = directory / f"part-00000{self.format.extension}"
            self._write_file(group, target, options)
            written.append(target)
        return written


def _text_compression(options: WriteOptions) -> Any:
    return options.compression


class CSVWriter(_BaseWriter):
    format = FileFormat.CSV
    allowed_compression = get_args(TextCompression)

    def _write_file(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> None:
        frame.write_csv(
            path,
            separator=options.delimiter,
            include_header=options.include_header,
            compression=_text_compression(options),
            check_extension=False,
        )


class JSONLWriter(_BaseWriter):
    format = FileFormat.JSONL
    allowed_compression = get_args(TextCompression)

    def _write_file(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> None:
        frame.write_ndjson(path, compression=_text_compression(options), check_extension=False)


class JSONWriter(_BaseWriter):
    """Writes a JSON array of records. Supports gzip compression."""

    format = FileFormat.JSON
    allowed_compression = ("uncompressed", "gzip")

    def _write_file(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> None:
        if options.compression == "gzip":
            payload = frame.write_json()
            with gzip.open(path, "wt", encoding="utf-8") as handle:
                handle.write(payload)
        else:
            frame.write_json(path)


class ParquetWriter(_BaseWriter):
    format = FileFormat.PARQUET
    allowed_compression = get_args(ParquetCompression)

    def _write_file(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> None:
        compression: Any = options.compression
        frame.write_parquet(path, compression=compression, row_group_size=options.row_group_size)


_WRITERS: dict[FileFormat, DatasetWriter] = {
    FileFormat.CSV: CSVWriter(),
    FileFormat.JSON: JSONWriter(),
    FileFormat.JSONL: JSONLWriter(),
    FileFormat.PARQUET: ParquetWriter(),
}


def register_writer(writer: DatasetWriter) -> None:
    """Register (or replace) the writer for ``writer.format``. Extension point."""
    _WRITERS[writer.format] = writer


def get_writer(fmt: FileFormat | str) -> DatasetWriter:
    try:
        return _WRITERS[FileFormat(fmt)]
    except (KeyError, ValueError):
        raise UnsupportedFormatError(
            f"No writer registered for format {fmt!r}",
            details={"supported": [f.value for f in _WRITERS]},
        ) from None


def write_dataset(
    frame: pl.DataFrame,
    path: str | Path,
    fmt: FileFormat | str | None = None,
    options: WriteOptions | None = None,
) -> list[Path]:
    """Write ``frame`` to ``path``; the format defaults to the file extension."""
    target = Path(path)
    resolved = FileFormat(fmt) if fmt is not None else FileFormat.from_path(target)
    return get_writer(resolved).write(frame, target, options or WriteOptions())
