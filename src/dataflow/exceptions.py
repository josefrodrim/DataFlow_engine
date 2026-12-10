"""Custom exception hierarchy for DataFlow Engine.

Every error raised intentionally by the framework derives from :class:`DataFlowError`,
so callers (CLI, API, dashboard) can catch a single base class and present a clean
message instead of a stack trace.
"""

from __future__ import annotations

from typing import Any


class DataFlowError(Exception):
    """Base class for all DataFlow Engine errors."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details: dict[str, Any] = details or {}

    def to_dict(self) -> dict[str, Any]:
        """Serialize the error to a JSON-friendly dictionary."""
        return {"error": type(self).__name__, "message": self.message, "details": self.details}


# --- Configuration -----------------------------------------------------------------


class ConfigError(DataFlowError):
    """Raised when a configuration file cannot be loaded or is invalid."""


class PipelineValidationError(ConfigError):
    """Raised when a pipeline definition is structurally invalid (e.g. cycles)."""


# --- Input / output ------------------------------------------------------------------


class DataIOError(DataFlowError):
    """Base class for data input/output errors."""


class UnsupportedFormatError(DataIOError):
    """Raised when a file format is not supported by a reader or writer."""


class ReaderError(DataIOError):
    """Raised when a dataset cannot be read."""


class EncodingValidationError(ReaderError):
    """Raised when a file does not match its declared text encoding."""


class WriterError(DataIOError):
    """Raised when a dataset cannot be written."""


class WorkspaceAccessError(DataFlowError):
    """Raised when a path resolves outside of the configured workspace."""


# --- Processing ----------------------------------------------------------------------


class TransformError(DataFlowError):
    """Raised when a transformation operation fails."""


class BackendError(TransformError):
    """Raised when an execution backend is unknown or fails internally."""


class SQLExecutionError(DataFlowError):
    """Raised when a SQL query fails."""


class StepExecutionError(DataFlowError):
    """Raised when a pipeline node fails after exhausting its retries."""


class QualityCheckError(DataFlowError):
    """Raised when blocking data-quality rules fail."""


class BenchmarkError(DataFlowError):
    """Raised when a benchmark cannot be executed."""
