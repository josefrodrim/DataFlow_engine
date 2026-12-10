from __future__ import annotations

import gzip
from pathlib import Path

import polars as pl
import pytest

from dataflow.core.types import FileFormat
from dataflow.exceptions import (
    EncodingValidationError,
    ReaderError,
    UnsupportedFormatError,
    WriterError,
)
from dataflow.io import (
    ReadOptions,
    WriteOptions,
    get_reader,
    get_writer,
    infer_schema,
    iter_dataset_batches,
    read_dataset,
    scan_dataset,
    write_dataset,
)
from dataflow.io.encoding import validate_encoding


@pytest.fixture
def frame() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "id": [1, 2, 3, None],
            "region": ["north", "south", None, "north"],
            "label": ["ñandú", "b", "c", "d"],
            "value": [1.5, 2.0, None, 4.25],
        }
    )


@pytest.mark.parametrize(
    ("fmt", "compression"),
    [
        ("csv", "uncompressed"),
        ("csv", "gzip"),
        ("csv", "zstd"),
        ("jsonl", "uncompressed"),
        ("jsonl", "gzip"),
        ("jsonl", "zstd"),
        ("json", "uncompressed"),
        ("json", "gzip"),
        ("parquet", "zstd"),
        ("parquet", "snappy"),
        ("parquet", "uncompressed"),
    ],
)
def test_roundtrip(tmp_path: Path, frame: pl.DataFrame, fmt: str, compression: str) -> None:
    path = tmp_path / f"out.{fmt}"
    written = write_dataset(frame, path, options=WriteOptions(compression=compression))  # type: ignore[arg-type]
    assert written == [path]
    assert read_dataset(path).equals(frame)


@pytest.mark.parametrize("fmt", ["csv", "jsonl", "json", "parquet"])
def test_partitioned_roundtrip(tmp_path: Path, frame: pl.DataFrame, fmt: str) -> None:
    root = tmp_path / "out"
    files = write_dataset(frame, root, fmt=fmt, options=WriteOptions(partition_by=["region"]))
    assert len(files) == 3
    assert (root / "region=__HIVE_DEFAULT_PARTITION__").is_dir()
    back = read_dataset(root, fmt=fmt)
    assert set(back.columns) == set(frame.columns)
    assert back.select(frame.columns).sort("label").equals(frame.sort("label"))
    # format inference from a directory
    assert read_dataset(root).height == frame.height


def test_partition_value_sanitized(tmp_path: Path) -> None:
    df = pl.DataFrame({"k": ["../evil", "a/b"], "v": [1, 2]})
    files = write_dataset(
        df, tmp_path / "out", fmt="parquet", options=WriteOptions(partition_by=["k"])
    )
    for file in files:
        assert file.resolve().is_relative_to((tmp_path / "out").resolve())


def test_write_errors(tmp_path: Path, frame: pl.DataFrame) -> None:
    with pytest.raises(WriterError, match="not supported"):
        write_dataset(frame, tmp_path / "a.json", options=WriteOptions(compression="zstd"))
    with pytest.raises(WriterError, match="Partition columns"):
        write_dataset(frame, tmp_path / "a.csv", options=WriteOptions(partition_by=["nope"]))
    path = tmp_path / "a.csv"
    write_dataset(frame, path)
    with pytest.raises(WriterError, match="already exists"):
        write_dataset(frame, path, options=WriteOptions(overwrite=False))
    with pytest.raises(UnsupportedFormatError):
        write_dataset(frame, tmp_path / "a.xlsx")
    with pytest.raises(UnsupportedFormatError):
        get_writer("xml")
    with pytest.raises(WriterError, match="Failed"):
        write_dataset(pl.DataFrame({"a": [[1, 2]]}), tmp_path / "nested.csv")


def test_overwrite_directory_with_file(tmp_path: Path, frame: pl.DataFrame) -> None:
    target = tmp_path / "out.parquet"
    write_dataset(frame, target, options=WriteOptions(partition_by=["region"]))
    assert target.is_dir()
    write_dataset(frame, target)
    assert target.is_file()
    write_dataset(frame, target, options=WriteOptions(partition_by=["region"]))
    assert target.is_dir()


def test_csv_options(tmp_path: Path) -> None:
    path = tmp_path / "data.tsv"
    path.write_text("# comment line\na\tb\n1\tNA\n2\tx\n")
    opts = ReadOptions(
        delimiter="\t", skip_rows=1, null_values=["NA"], schema_overrides={"a": "str"}
    )
    df = read_dataset(path, options=opts)
    assert df.schema == pl.Schema({"a": pl.String, "b": pl.String})
    assert df["b"].null_count() == 1

    headerless = tmp_path / "h.csv"
    headerless.write_text("1,2\n3,4\n")
    assert read_dataset(headerless, options=ReadOptions(has_header=False)).columns == [
        "column_0",
        "column_1",
    ]


def test_encoding_validation(tmp_path: Path) -> None:
    path = tmp_path / "latin.csv"
    path.write_bytes("name,qty\ncafé,1\n".encode("latin-1"))
    with pytest.raises(EncodingValidationError) as info:
        read_dataset(path)
    assert info.value.details["offset"] == 12
    df = read_dataset(path, options=ReadOptions(encoding="latin-1"))
    assert df["name"].to_list() == ["café"]

    gz = tmp_path / "latin.csv.gz"
    gz.write_bytes(gzip.compress("name\nñ\n".encode("latin-1")))
    assert read_dataset(gz, options=ReadOptions(encoding="latin1"))["name"][0] == "ñ"

    truncated = tmp_path / "t.csv"
    truncated.write_bytes(b"a\n\xc3")
    with pytest.raises(EncodingValidationError, match="truncated"):
        validate_encoding(truncated)


def test_json_encoding(tmp_path: Path) -> None:
    path = tmp_path / "data.json"
    path.write_bytes('[{"name": "caf\xe9"}]'.encode("latin-1"))
    assert read_dataset(path, options=ReadOptions(encoding="latin-1"))["name"][0] == "café"


def test_invalid_encoding_option() -> None:
    with pytest.raises(ValueError, match="Unknown text encoding"):
        ReadOptions(encoding="klingon")


def test_batches(tmp_path: Path) -> None:
    path = tmp_path / "big.csv"
    pl.DataFrame({"x": range(25_000)}).write_csv(path)
    sizes = [b.height for b in iter_dataset_batches(path, 10_000)]
    assert sizes == [10_000, 10_000, 5_000]
    with pytest.raises(ReaderError):
        list(iter_dataset_batches(path, 0))


def test_streaming_and_scan(tmp_path: Path, frame: pl.DataFrame) -> None:
    path = tmp_path / "data.parquet"
    frame.write_parquet(path)
    assert read_dataset(path, streaming=True).equals(frame)
    assert isinstance(scan_dataset(path), pl.LazyFrame)
    assert infer_schema(path) == {
        "id": "int64",
        "region": "string",
        "label": "string",
        "value": "float64",
    }


def test_parquet_schema_override(tmp_path: Path, frame: pl.DataFrame) -> None:
    path = tmp_path / "data.parquet"
    frame.write_parquet(path)
    df = read_dataset(path, options=ReadOptions(schema_overrides={"id": "float64"}))
    assert df.schema["id"] == pl.Float64


def test_reader_errors(tmp_path: Path) -> None:
    with pytest.raises(ReaderError, match="not found"):
        read_dataset(tmp_path / "missing.csv")
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(UnsupportedFormatError):
        read_dataset(empty)
    with pytest.raises(ReaderError, match="no parquet files"):
        read_dataset(empty, fmt="parquet")
    bad = tmp_path / "bad.parquet"
    bad.write_text("not parquet")
    with pytest.raises(ReaderError):
        read_dataset(bad)
    with pytest.raises(ReaderError):
        infer_schema(bad)
    with pytest.raises(ReaderError):
        read_dataset(bad, streaming=True)
    with pytest.raises(UnsupportedFormatError):
        get_reader("xml")
    zstd_latin = tmp_path / "x.csv"
    zstd_latin.write_bytes(b"\x28\xb5\x2f\xfd" + b"junk")
    with pytest.raises(ReaderError, match="zstd"):
        read_dataset(zstd_latin, options=ReadOptions(encoding="latin-1"))


def test_get_reader_by_enum() -> None:
    assert get_reader(FileFormat.CSV).format is FileFormat.CSV
