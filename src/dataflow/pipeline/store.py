"""Persist run summaries as JSON files (consumed by the API and dashboard)."""

from __future__ import annotations

import json
import os
import re
import tempfile
from pathlib import Path

from dataflow.exceptions import DataFlowError
from dataflow.pipeline.models import RunSummary

_RUN_ID = re.compile(r"^[A-Za-z0-9_.-]+$")


class RunStore:
    """Stores one ``<run_id>.json`` file per run in ``directory``."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def _path(self, run_id: str) -> Path:
        if not _RUN_ID.match(run_id):
            raise DataFlowError(f"Invalid run id {run_id!r}")
        return self.directory / f"{run_id}.json"

    def save(self, summary: RunSummary) -> Path:
        """Atomically write the summary (write to temp file, then rename)."""
        self.directory.mkdir(parents=True, exist_ok=True)
        target = self._path(summary.run_id)
        fd, tmp = tempfile.mkstemp(dir=self.directory, prefix=".tmp-", suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(summary.to_json())
        Path(tmp).replace(target)
        return target

    def load(self, run_id: str) -> RunSummary | None:
        path = self._path(run_id)
        if not path.is_file():
            return None
        return RunSummary.model_validate(json.loads(path.read_text(encoding="utf-8")))

    def list(self, limit: int | None = None) -> list[RunSummary]:
        """Return stored runs, newest first. Unreadable files are skipped."""
        if not self.directory.is_dir():
            return []
        runs: list[RunSummary] = []
        for path in self.directory.glob("*.json"):
            if path.name.startswith("."):
                continue
            try:
                runs.append(RunSummary.model_validate(json.loads(path.read_text("utf-8"))))
            except (ValueError, OSError):
                continue
        runs.sort(key=lambda r: (r.started_at is not None, r.started_at), reverse=True)
        return runs[:limit] if limit else runs
