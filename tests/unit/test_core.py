from __future__ import annotations

import json
import logging
from pathlib import Path

import polars as pl
import pytest

from dataflow.core.types import (
    FileFormat,
    canonical_dtype,
    dtype_name,
    polars_dtype,
    sql_type,
    supported_dtypes,
)
from dataflow.exceptions import (
    ConfigError,
    DataFlowError,
    UnsupportedFormatError,
    WorkspaceAccessError,
)
from dataflow.log import JsonFormatter, configure_logging, get_logger, log_event
from dataflow.workspace import Workspace


class TestFileFormat:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("a.csv", FileFormat.CSV),
            ("a.TSV", FileFormat.CSV),
            ("a.csv.gz", FileFormat.CSV),
            ("a.json", FileFormat.JSON),
            ("a.ndjson", FileFormat.JSONL),
            ("a.jsonl.zst", FileFormat.JSONL),
            ("dir/a.parquet", FileFormat.PARQUET),
            ("a.pq", FileFormat.PARQUET),
        ],
    )
    def test_from_path(self, name: str, expected: FileFormat) -> None:
        assert FileFormat.from_path(name) is expected

    @pytest.mark.parametrize("name", ["noext", "a.xlsx", "a.gz"])
    def test_unsupported(self, name: str) -> None:
        with pytest.raises(UnsupportedFormatError):
            FileFormat.from_path(name)

    def test_extension(self) -> None:
        assert FileFormat.PARQUET.extension == ".parquet"


class TestDtypes:
    def test_aliases(self) -> None:
        assert canonical_dtype(" Integer ") == "int64"
        assert canonical_dtype("varchar") == "string"
        assert polars_dtype("double") == pl.Float64
        assert sql_type("timestamp") == "TIMESTAMP"

    def test_unknown(self) -> None:
        with pytest.raises(ConfigError):
            canonical_dtype("complex128")

    def test_dtype_name_roundtrip(self) -> None:
        for name in supported_dtypes():
            assert dtype_name(pl.Series([], dtype=polars_dtype(name)).dtype) == name
        assert dtype_name(pl.Datetime("ms")) == "datetime"
        assert dtype_name(pl.List(pl.Int64)) == "list(int64)"


class TestExceptions:
    def test_to_dict(self) -> None:
        err = ConfigError("bad", details={"k": 1})
        assert isinstance(err, DataFlowError)
        assert err.to_dict() == {"error": "ConfigError", "message": "bad", "details": {"k": 1}}


class TestWorkspace:
    def test_resolves_inside(self, tmp_path: Path) -> None:
        ws = Workspace(tmp_path)
        (tmp_path / "a.csv").write_text("x\n1\n")
        assert ws.resolve("a.csv", must_exist=True) == (tmp_path / "a.csv").resolve()
        assert ws.relative(tmp_path / "a.csv") == "a.csv"
        assert "Workspace" in repr(ws)

    @pytest.mark.parametrize("path", ["../outside.csv", "a/../../x", "<absolute>"])
    def test_rejects_escape(self, tmp_path: Path, path: str) -> None:
        root = tmp_path / "root"
        root.mkdir()
        if path == "<absolute>":
            path = str(tmp_path / "outside.csv")
        with pytest.raises(WorkspaceAccessError):
            Workspace(root).resolve(path)

    def test_rejects_symlink_escape(self, tmp_path: Path) -> None:
        outside = tmp_path / "outside"
        outside.mkdir()
        root = tmp_path / "root"
        root.mkdir()
        try:
            (root / "link").symlink_to(outside, target_is_directory=True)
        except OSError:  # pragma: no cover - e.g. Windows without symlink privilege
            pytest.skip("symlinks not supported")
        with pytest.raises(WorkspaceAccessError):
            Workspace(root).resolve("link/file.csv")

    def test_missing_and_null(self, tmp_path: Path) -> None:
        ws = Workspace(tmp_path)
        with pytest.raises(WorkspaceAccessError):
            ws.resolve("missing.csv", must_exist=True)
        with pytest.raises(WorkspaceAccessError):
            ws.resolve("a\x00b")
        with pytest.raises(WorkspaceAccessError):
            Workspace(tmp_path / "nope")


class TestLogging:
    def test_json_formatter(self) -> None:
        record = logging.LogRecord("dataflow.x", logging.INFO, __file__, 1, "hello", None, None)
        record.fields = {"rows": 3}
        payload = json.loads(JsonFormatter().format(record))
        assert payload["message"] == "hello"
        assert payload["rows"] == 3
        assert payload["level"] == "INFO"

    def test_json_formatter_exception(self) -> None:
        try:
            raise ValueError("boom")
        except ValueError:
            import sys

            record = logging.LogRecord(
                "dataflow", logging.ERROR, __file__, 1, "failed", None, sys.exc_info()
            )
        assert "ValueError" in json.loads(JsonFormatter().format(record))["exception"]

    def test_configure_and_log(self, capsys: pytest.CaptureFixture[str]) -> None:
        logger = configure_logging("DEBUG", "json")
        log_event(get_logger("pipeline"), logging.INFO, "step done", step="a", rows=5)
        line = capsys.readouterr().err.strip().splitlines()[-1]
        payload = json.loads(line)
        assert payload["step"] == "a"
        assert payload["logger"] == "dataflow.pipeline"
        assert get_logger() is logger
        assert get_logger("dataflow.x").name == "dataflow.x"
        configure_logging("INFO", "text")
        log_event(get_logger(), logging.INFO, "text mode", k="v")
