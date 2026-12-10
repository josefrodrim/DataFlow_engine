"""Structured logging helpers.

Log records may carry structured fields through ``extra={"fields": {...}}`` (or the
:func:`log_event` helper). Two output modes are supported:

* ``text``: human-friendly output rendered with Rich.
* ``json``: one JSON object per line, suitable for log aggregation.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any, Literal

LOGGER_NAME = "dataflow"
LogFormat = Literal["text", "json"]


class JsonFormatter(logging.Formatter):
    """Render log records as single-line JSON documents."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            payload.update(fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class KeyValueFormatter(logging.Formatter):
    """Append structured fields as ``key=value`` pairs to the message."""

    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict) and fields:
            rendered = " ".join(f"{key}={value}" for key, value in fields.items())
            return f"{message} {rendered}"
        return message


def get_logger(name: str | None = None) -> logging.Logger:
    """Return a logger in the ``dataflow`` namespace."""
    if not name:
        return logging.getLogger(LOGGER_NAME)
    if name.startswith(LOGGER_NAME):
        return logging.getLogger(name)
    return logging.getLogger(f"{LOGGER_NAME}.{name}")


def configure_logging(level: str | int = "INFO", fmt: LogFormat = "text") -> logging.Logger:
    """Configure the ``dataflow`` logger. Safe to call multiple times."""
    logger = logging.getLogger(LOGGER_NAME)
    logger.handlers.clear()
    logger.setLevel(level if isinstance(level, int) else level.upper())
    logger.propagate = False

    handler: logging.Handler
    if fmt == "json":
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(JsonFormatter())
    else:
        from rich.logging import RichHandler

        handler = RichHandler(show_path=False, rich_tracebacks=False, markup=False)
        handler.setFormatter(KeyValueFormatter("%(message)s"))
    logger.addHandler(handler)
    return logger


def log_event(logger: logging.Logger, level: int, message: str, **fields: Any) -> None:
    """Emit a log record carrying structured ``fields``."""
    logger.log(level, message, extra={"fields": fields})
