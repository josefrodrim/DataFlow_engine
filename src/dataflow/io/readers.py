"""Dataset readers for CSV, JSON, JSONL and Parquet.

Each reader supports three access patterns:

* ``read``: load the whole dataset eagerly.
* ``scan``: lazy, streaming-capable query plan (for files larger than memory).
* ``iter_batches``: bounded-memory iteration in fixed-size batches.

Paths may point to a single file or to a directory of files (for example a
Hive-partitioned export). Directory partition values (``key=value``) are restored as
string columns.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import polars as pl

from dataflow.core.interfaces import DatasetReader
from dataflow.core.types import FileFormat, polars_dtype
from dataflow.exceptions import ReaderError, UnsupportedFormatError
from dataflow.io.encoding import is_compressed, validate_encoding
from dataflow.io.options import ReadOptions

_EXTENSIONS: dict[FileFormat, tuple[str, ...]] = {
    FileFormat.CSV: (".csv", ".tsv", ".txt", ".csv.gz", ".csv.zst"),
    FileFormat.JSON: (".json", ".json.gz"),
    FileFormat.JSONL: (".jsonl", ".ndjson", ".jsonl.gz", ".jsonl.zst"),
    FileFormat.PARQUET: (".parquet", ".pq"),
}


def _schema_overrides(options: ReadOptions) -> dict[str, Any] | None:
    if not options.schema_overrides:
        return None
    return {column: polars_dtype(dtype) for column, dtype in options.schema_overrides.items()}


def list_dataset_files(path: Path, fmt: FileFormat) -> list[Path]:
    """Return the data files making up ``path`` (a file or a directory)."""
    if path.is_file():
        return [path]
    if path.is_dir():
        files = sorted(
            p
            for p in path.rglob("*")
            if p.is_file()
            and not p.name.startswith((".", "_"))
            and p.name.lower().endswith(_EXTENSIONS[fmt])
        )
        if not files:
            raise ReaderError(
                f"Directory {path} contains no {fmt.value} files", details={"path": str(path)}
            )
        return files
    raise ReaderError(f"Dataset not found: {path}", details={"path": str(path)})


def _hive_values(file: Path, root: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if file == root:
        return values
    for part in file.relative_to(root).parent.parts:
        if "=" in part:
            key, _, value = part.partition("=")
            values[key] = value
    return values


def _with_partitions(frame: pl.LazyFrame, file: Path, root: Path) -> pl.LazyFrame:
    values = _hive_values(file, root)
    if not values:
        return frame
    return frame.with_columns(
        [
            pl.lit(None if v == "__HIVE_DEFAULT_PARTITION__" else v, dtype=pl.String).alias(k)
            for k, v in values.items()
        ]
    )


def _unify_schemas(frames: list[pl.LazyFrame]) -> list[pl.LazyFrame]:
    """Reconcile per-file schema inference before concatenation.

    Text formats infer an all-null column as String. When another file infers a
    single concrete dtype for that column, String versions are cast to it (strictly,
    so genuinely conflicting values still raise an error).
    """
    schemas = [frame.collect_schema() for frame in frames]
    targets: dict[str, pl.DataType] = {}
    for column in {name for schema in schemas for name in schema}:
        concrete = {s[column] for s in schemas if column in s and s[column] != pl.String}
        has_string = any(s.get(column) == pl.String for s in schemas)
        if has_string and len(concrete) == 1:
            targets[column] = next(iter(concrete))
    if not targets:
        return frames
    unified = []
    for frame, schema in zip(frames, schemas, strict=True):
        casts = {c: t for c, t in targets.items() if schema.get(c) == pl.String}
        unified.append(frame.cast(casts) if casts else frame)  # type: ignore[arg-type]
    return unified


def _read_bytes(path: Path) -> bytes:
    """Read a file, transparently decompressing gzip content."""
    import gzip

    with path.open("rb") as handle:
        magic = handle.read(4)
    if magic.startswith(b"\x1f\x8b"):
        with gzip.open(path, "rb") as handle:
            return handle.read()
    if magic.startswith(b"\x28\xb5\x2f\xfd"):
        raise ReaderError(
            "zstd-compressed input is only supported for UTF-8 CSV/JSONL",
            details={"path": str(path)},
        )
    return path.read_bytes()


class _BaseReader:
    format: FileFormat

    def _scan_file(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        raise NotImplementedError

    def _wrap(self, func: Callable[[], Any], path: Path) -> Any:
        try:
            return func()
        except (ReaderError, UnsupportedFormatError):
            raise
        except Exception as exc:
            raise ReaderError(
                f"Failed to read {self.format.value} dataset {path}: {exc}",
                details={"path": str(path), "format": self.format.value},
            ) from exc

    def scan(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        files = list_dataset_files(path, self.format)

        def build() -> pl.LazyFrame:
            frames = [_with_partitions(self._scan_file(f, options), f, path) for f in files]
            if len(frames) == 1:
                return frames[0]
            return pl.concat(_unify_schemas(frames), how="diagonal_relaxed")

        result: pl.LazyFrame = self._wrap(build, path)
        return result

    def read(self, path: Path, options: ReadOptions) -> pl.DataFrame:
        result: pl.DataFrame = self._wrap(lambda: self.scan(path, options).collect(), path)
        return result

    def iter_batches(
        self, path: Path, options: ReadOptions, batch_size: int
    ) -> Iterator[pl.DataFrame]:
        if batch_size <= 0:
            raise ReaderError("batch_size must be positive", details={"batch_size": batch_size})
        lazy = self.scan(path, options)
        try:
            yield from lazy.collect_batches(chunk_size=batch_size, maintain_order=True)
        except Exception as exc:
            raise ReaderError(
                f"Failed to stream {path}: {exc}", details={"path": str(path)}
            ) from exc


class CSVReader(_BaseReader):
    format = FileFormat.CSV

    def _scan_file(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        if options.validate_encoding:
            validate_encoding(path, options.encoding)
        kwargs: dict[str, Any] = {
            "separator": options.delimiter,
            "has_header": options.has_header,
            "quote_char": options.quote_char,
            "skip_rows": options.skip_rows,
            "null_values": options.null_values or None,
            "infer_schema_length": options.infer_schema_length,
            "schema_overrides": _schema_overrides(options),
            "ignore_errors": options.ignore_errors,
            "try_parse_dates": options.try_parse_dates,
        }
        compressed = is_compressed(path)
        if options.is_utf8 and not compressed:
            return pl.scan_csv(path, **kwargs)
        if options.is_utf8:
            # Compressed UTF-8 input: Polars decompresses (gzip/zstd) eagerly in memory.
            return pl.read_csv(path, encoding="utf8", **kwargs).lazy()
        # Non-UTF-8 input is transcoded in memory (gzip-compressed input supported).
        raw = _read_bytes(path)
        text = raw.decode(options.encoding)
        return pl.read_csv(text.encode("utf-8"), encoding="utf8", **kwargs).lazy()


class JSONReader(_BaseReader):
    """Reads a JSON document containing an array of records (loaded eagerly)."""

    format = FileFormat.JSON

    def _scan_file(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        if options.validate_encoding:
            validate_encoding(path, options.encoding)
        raw = _read_bytes(path)
        if not options.is_utf8:
            raw = raw.decode(options.encoding).encode("utf-8")
        return pl.read_json(
            raw,
            schema_overrides=_schema_overrides(options),
            infer_schema_length=options.infer_schema_length,
        ).lazy()


class JSONLReader(_BaseReader):
    format = FileFormat.JSONL

    def _scan_file(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        if options.validate_encoding:
            validate_encoding(path, options.encoding)
        if is_compressed(path):
            return pl.read_ndjson(
                path,
                schema_overrides=_schema_overrides(options),
                infer_schema_length=options.infer_schema_length,
                ignore_errors=options.ignore_errors,
            ).lazy()
        return pl.scan_ndjson(
            path,
            schema_overrides=_schema_overrides(options),
            infer_schema_length=options.infer_schema_length,
            ignore_errors=options.ignore_errors,
        )


class ParquetReader(_BaseReader):
    format = FileFormat.PARQUET

    def _scan_file(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        frame = pl.scan_parquet(path, hive_partitioning=False)
        overrides = _schema_overrides(options)
        if overrides:
            frame = frame.cast(overrides)  # type: ignore[arg-type]
        return frame


_READERS: dict[FileFormat, DatasetReader] = {
    FileFormat.CSV: CSVReader(),
    FileFormat.JSON: JSONReader(),
    FileFormat.JSONL: JSONLReader(),
    FileFormat.PARQUET: ParquetReader(),
}


def register_reader(reader: DatasetReader) -> None:
    """Register (or replace) the reader for ``reader.format``. Extension point."""
    _READERS[reader.format] = reader


def get_reader(fmt: FileFormat | str) -> DatasetReader:
    try:
        return _READERS[FileFormat(fmt)]
    except (KeyError, ValueError):
        raise UnsupportedFormatError(
            f"No reader registered for format {fmt!r}",
            details={"supported": [f.value for f in _READERS]},
        ) from None


def _resolve_format(path: Path, fmt: FileFormat | str | None) -> FileFormat:
    if fmt is not None:
        return FileFormat(fmt)
    if path.is_dir():
        for candidate in (FileFormat.PARQUET, FileFormat.CSV, FileFormat.JSONL, FileFormat.JSON):
            if any(
                p.name.lower().endswith(_EXTENSIONS[candidate])
                for p in path.rglob("*")
                if p.is_file()
            ):
                return candidate
        raise UnsupportedFormatError(f"Cannot infer dataset format of directory {path}")
    return FileFormat.from_path(path)


def read_dataset(
    path: str | Path,
    fmt: FileFormat | str | None = None,
    options: ReadOptions | None = None,
    *,
    streaming: bool = False,
) -> pl.DataFrame:
    """Read a dataset, inferring the format from the extension when not given.

    With ``streaming=True`` the query runs on the Polars streaming engine, which
    processes the input in chunks and keeps memory bounded for large files.
    """
    file_path = Path(path)
    resolved = _resolve_format(file_path, fmt)
    opts = options or ReadOptions()
    reader = get_reader(resolved)
    if streaming:
        lazy = reader.scan(file_path, opts)
        try:
            return lazy.collect(engine="streaming")
        except Exception as exc:
            raise ReaderError(f"Failed to read {file_path}: {exc}") from exc
    return reader.read(file_path, opts)


def scan_dataset(
    path: str | Path, fmt: FileFormat | str | None = None, options: ReadOptions | None = None
) -> pl.LazyFrame:
    """Return a lazy frame over the dataset."""
    file_path = Path(path)
    return get_reader(_resolve_format(file_path, fmt)).scan(file_path, options or ReadOptions())


def iter_dataset_batches(
    path: str | Path,
    batch_size: int,
    fmt: FileFormat | str | None = None,
    options: ReadOptions | None = None,
) -> Iterator[pl.DataFrame]:
    """Iterate over a dataset in batches of at most ``batch_size`` rows."""
    file_path = Path(path)
    reader = get_reader(_resolve_format(file_path, fmt))
    return reader.iter_batches(file_path, options or ReadOptions(), batch_size)


def infer_schema(
    path: str | Path, fmt: FileFormat | str | None = None, options: ReadOptions | None = None
) -> dict[str, str]:
    """Infer the dataset schema without loading all rows."""
    from dataflow.core.types import dtype_name

    lazy = scan_dataset(path, fmt, options)
    try:
        schema = lazy.collect_schema()
    except Exception as exc:
        raise ReaderError(f"Failed to infer schema of {path}: {exc}") from exc
    return {name: dtype_name(dtype) for name, dtype in schema.items()}
