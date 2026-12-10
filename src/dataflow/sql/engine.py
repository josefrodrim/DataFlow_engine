"""Run SQL against local files with DuckDB.

Two registration modes:

* **direct** (default, CLI): each table is a DuckDB view over the file, using DuckDB's
  native CSV/JSON/Parquet scanners. Queries stream from disk; nothing is preloaded.
* **sandboxed** (REST API): files are loaded through the framework readers (which
  honour the workspace) and registered as in-memory Arrow tables; DuckDB external
  file access is then disabled, so SQL cannot reach other files (``FROM '/etc/x'``).
"""

from __future__ import annotations

import re
from pathlib import Path

import duckdb
import polars as pl

from dataflow.core.types import FileFormat
from dataflow.exceptions import SQLExecutionError
from dataflow.io.readers import list_dataset_files, read_dataset
from dataflow.workspace import Workspace

_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _scan_expression(path: Path, fmt: FileFormat) -> str:
    if path.is_dir():
        files = list_dataset_files(path, fmt)
        target = "[" + ", ".join(_sql_string(f.as_posix()) for f in files) + "]"
        hive = ", hive_partitioning = true"
    else:
        target = _sql_string(path.as_posix())
        hive = ""
    match fmt:
        case FileFormat.PARQUET:
            return f"read_parquet({target}{hive}, union_by_name = true)"
        case FileFormat.CSV:
            return f"read_csv({target}{hive}, union_by_name = true)"
        case FileFormat.JSON:
            return f"read_json({target}{hive}, format = 'array')"
        case FileFormat.JSONL:
            return f"read_json({target}{hive}, format = 'newline_delimited')"
    raise SQLExecutionError(f"Unsupported format {fmt}")  # pragma: no cover


def _detect_format(path: Path) -> FileFormat:
    if path.is_dir():
        for fmt in (FileFormat.PARQUET, FileFormat.CSV, FileFormat.JSONL, FileFormat.JSON):
            try:
                list_dataset_files(path, fmt)
                return fmt
            except Exception:
                continue
        raise SQLExecutionError(f"No supported data files in directory {path}")
    return FileFormat.from_path(path)


class SQLEngine:
    """A DuckDB session with named tables backed by local files."""

    def __init__(
        self,
        *,
        workspace: Workspace | None = None,
        sandboxed: bool = False,
        threads: int | None = None,
    ) -> None:
        self.workspace = workspace
        self.sandboxed = sandboxed
        config: dict[str, str | bool | int | float | list[str]] = {}
        if threads:
            config["threads"] = threads
        self._con = duckdb.connect(":memory:", config=config)
        self._tables: dict[str, Path] = {}
        self._locked = False

    def __enter__(self) -> SQLEngine:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._con.close()

    @property
    def tables(self) -> dict[str, Path]:
        return dict(self._tables)

    def _resolve(self, path: str | Path) -> Path:
        if self.workspace is not None:
            return self.workspace.resolve(path, must_exist=True)
        resolved = Path(path).expanduser().resolve()
        if not resolved.exists():
            raise SQLExecutionError(f"Dataset not found: {path}", details={"path": str(path)})
        return resolved

    def register(self, name: str, path: str | Path, fmt: FileFormat | str | None = None) -> None:
        """Expose the file (or partitioned directory) at ``path`` as table ``name``."""
        if not _TABLE_NAME.match(name):
            raise SQLExecutionError(
                f"Invalid table name {name!r}: use letters, digits and underscores"
            )
        if self._locked:
            raise SQLExecutionError("Cannot register tables after the first query in sandbox mode")
        resolved = self._resolve(path)
        file_format = FileFormat(fmt) if fmt else _detect_format(resolved)
        try:
            if self.sandboxed:
                frame = read_dataset(resolved, file_format)
                self._con.register(name, frame.to_arrow())
            else:
                self._con.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM '
                    f"{_scan_expression(resolved, file_format)}"
                )
        except duckdb.Error as exc:
            raise SQLExecutionError(f"Cannot register {path} as {name!r}: {exc}") from exc
        self._tables[name] = resolved

    def register_frame(self, name: str, frame: pl.DataFrame) -> None:
        if not _TABLE_NAME.match(name):
            raise SQLExecutionError(f"Invalid table name {name!r}")
        self._con.register(name, frame.to_arrow())

    def register_directory(self, directory: str | Path) -> list[str]:
        """Register every supported file in ``directory`` under its file stem."""
        root = self._resolve(directory)
        names: list[str] = []
        for entry in sorted(root.iterdir()):
            if entry.name.startswith((".", "_")):
                continue
            stem = entry.name.split(".")[0]
            if not _TABLE_NAME.match(stem) or stem in self._tables:
                continue
            try:
                fmt = _detect_format(entry)
            except Exception:
                continue
            self.register(stem, entry, fmt)
            names.append(stem)
        return names

    def _lock(self) -> None:
        if self.sandboxed and not self._locked:
            self._con.execute("SET enable_external_access = false")
            self._con.execute("SET lock_configuration = true")
            self._locked = True

    def query(self, sql: str, *, limit: int | None = None) -> pl.DataFrame:
        """Execute ``sql`` and return the result. ``limit`` caps the rows returned."""
        if not sql.strip():
            raise SQLExecutionError("Query is empty")
        self._lock()
        try:
            relation = self._con.sql(sql)
            if relation is None:
                return pl.DataFrame()
            if limit is not None:
                relation = relation.limit(limit)
            result: pl.DataFrame = relation.pl()
            return result
        except duckdb.Error as exc:
            raise SQLExecutionError(f"Query failed: {exc}", details={"query": sql}) from exc

    def explain(self, sql: str) -> str:
        self._lock()
        try:
            rows = self._con.execute(f"EXPLAIN {sql}").fetchall()
        except duckdb.Error as exc:
            raise SQLExecutionError(f"Cannot explain query: {exc}") from exc
        return "\n".join(str(row[-1]) for row in rows)
