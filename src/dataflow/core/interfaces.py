"""Abstract interfaces (ports) that decouple business logic from concrete engines.

Concrete readers, writers and execution backends implement these protocols. The
pipeline runner, CLI and API depend only on the protocols, which keeps the engines
swappable (dependency inversion).

The exchange format between components is :class:`polars.DataFrame` (Arrow-backed),
which converts zero-copy to and from DuckDB relations and PyArrow tables.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, runtime_checkable

import polars as pl

from dataflow.core.types import FileFormat

if TYPE_CHECKING:
    from dataflow.io.options import ReadOptions, WriteOptions
    from dataflow.transform.operations import Operation


@runtime_checkable
class DatasetReader(Protocol):
    """Reads a dataset from storage."""

    format: FileFormat

    def read(self, path: Path, options: ReadOptions) -> pl.DataFrame:
        """Read the full dataset into memory."""
        ...

    def scan(self, path: Path, options: ReadOptions) -> pl.LazyFrame:
        """Return a lazy, streaming-capable view of the dataset."""
        ...

    def iter_batches(
        self, path: Path, options: ReadOptions, batch_size: int
    ) -> Iterator[pl.DataFrame]:
        """Yield the dataset in batches of at most ``batch_size`` rows."""
        ...


@runtime_checkable
class DatasetWriter(Protocol):
    """Writes a dataset to storage."""

    format: FileFormat

    def write(self, frame: pl.DataFrame, path: Path, options: WriteOptions) -> list[Path]:
        """Write ``frame`` and return the list of files created."""
        ...


@runtime_checkable
class ExecutionBackend(Protocol):
    """Executes transformation operations and SQL against in-memory datasets."""

    name: str

    def apply(
        self,
        frame: pl.DataFrame,
        operations: Sequence[Operation],
        tables: Mapping[str, pl.DataFrame],
    ) -> pl.DataFrame:
        """Apply ``operations`` in order. ``tables`` resolves join references."""
        ...

    def sql(self, query: str, tables: Mapping[str, pl.DataFrame]) -> pl.DataFrame:
        """Run a SQL query where each entry of ``tables`` is addressable by name."""
        ...
