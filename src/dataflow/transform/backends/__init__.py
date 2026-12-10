"""Execution backend registry."""

from __future__ import annotations

from collections.abc import Callable

from dataflow.core.interfaces import ExecutionBackend
from dataflow.exceptions import BackendError
from dataflow.transform.backends.duckdb_backend import DuckDBBackend
from dataflow.transform.backends.polars_backend import PolarsBackend

_FACTORIES: dict[str, Callable[[], ExecutionBackend]] = {
    "polars": PolarsBackend,
    "duckdb": DuckDBBackend,
}


def register_backend(name: str, factory: Callable[[], ExecutionBackend]) -> None:
    """Register a custom execution backend factory. Extension point."""
    _FACTORIES[name] = factory


def available_backends() -> list[str]:
    return sorted(_FACTORIES)


def get_backend(name: str) -> ExecutionBackend:
    """Instantiate a backend by name (``"polars"`` or ``"duckdb"``)."""
    try:
        return _FACTORIES[name]()
    except KeyError:
        raise BackendError(
            f"Unknown execution backend {name!r}", details={"available": available_backends()}
        ) from None


__all__ = [
    "DuckDBBackend",
    "PolarsBackend",
    "available_backends",
    "get_backend",
    "register_backend",
]
