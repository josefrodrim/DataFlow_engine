"""FastAPI application exposing datasets, profiling, quality checks and pipeline runs.

Security model: every path in a request is resolved inside a configured workspace
directory (no traversal, no symlink escapes); SQL runs in a sandboxed DuckDB session
without external file access; pipeline variables cannot read server environment
variables. The API has no authentication: bind it to localhost (the default) or put
it behind an authenticating proxy.
"""

from __future__ import annotations

import threading
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import polars as pl
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from dataflow import __version__
from dataflow.api.schemas import (
    DatasetInfo,
    DatasetMetadata,
    PipelineRequest,
    ProfileRequest,
    QualityRequest,
    QueryRequest,
    QueryResponse,
    RunAccepted,
    RunListItem,
)
from dataflow.config import load_pipeline
from dataflow.core.types import FileFormat
from dataflow.exceptions import (
    ConfigError,
    DataFlowError,
    ReaderError,
    UnsupportedFormatError,
    WorkspaceAccessError,
)
from dataflow.io import infer_schema, read_dataset, scan_dataset
from dataflow.pipeline import (
    PipelineRunner,
    RunStatus,
    RunStore,
    RunSummary,
    build_plan,
    new_run_id,
)
from dataflow.profiling import profile_dataset
from dataflow.quality import run_quality_checks
from dataflow.sql import SQLEngine
from dataflow.workspace import Workspace

MAX_LISTED_DATASETS = 1_000
_SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".dataflow"}


class RunManager:
    """Executes pipelines on a small thread pool and tracks their live status."""

    def __init__(self, store: RunStore, max_workers: int = 2) -> None:
        self.store = store
        self._live: dict[str, RunSummary] = {}
        self._lock = threading.Lock()
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="dataflow-run")

    def submit(self, runner: PipelineRunner) -> RunSummary:
        summary = runner.new_summary(new_run_id())
        self._update(summary)
        self._pool.submit(self._execute, runner, summary.run_id)
        return summary

    def _update(self, summary: RunSummary) -> None:
        with self._lock:
            self._live[summary.run_id] = summary.model_copy(deep=True)

    def _execute(self, runner: PipelineRunner, run_id: str) -> None:
        runner.on_update = self._update
        try:
            summary = runner.run(run_id)
        except Exception as exc:  # defensive: runner.run reports node errors itself
            with self._lock:
                summary = self._live[run_id]
            summary.status = RunStatus.FAILED
            summary.error = f"{type(exc).__name__}: {exc}"
        self._update(summary)
        self.store.save(summary)

    def get(self, run_id: str) -> RunSummary | None:
        with self._lock:
            live = self._live.get(run_id)
        return live if live is not None else self.store.load(run_id)

    def list(self, limit: int) -> list[RunSummary]:
        with self._lock:
            live = dict(self._live)
        stored = {r.run_id: r for r in self.store.list()}
        stored.update(live)
        runs = sorted(
            stored.values(),
            key=lambda r: (r.started_at is not None, r.started_at, r.run_id),
            reverse=True,
        )
        return runs[:limit]

    def shutdown(self) -> None:
        self._pool.shutdown(wait=True)


def _frame_records(frame: pl.DataFrame) -> list[dict[str, Any]]:
    return [
        {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}
        for row in frame.to_dicts()
    ]


def create_app(workspace: str | Path = ".", *, max_concurrent_runs: int = 2) -> FastAPI:
    """Build the API bound to ``workspace``."""
    ws = Workspace(workspace)
    runs = RunManager(RunStore(ws.root / ".dataflow" / "runs"), max_workers=max_concurrent_runs)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        runs.shutdown()

    app = FastAPI(
        title="DataFlow Engine API",
        version=__version__,
        description="Dataset metadata, profiling, data quality and pipeline execution.",
        lifespan=lifespan,
    )
    app.state.workspace = ws
    app.state.runs = runs

    @app.exception_handler(DataFlowError)
    async def dataflow_error_handler(_: Request, exc: DataFlowError) -> JSONResponse:
        status = 400
        if isinstance(exc, WorkspaceAccessError):
            status = 404 if "does not exist" in exc.message else 403
        elif isinstance(exc, ReaderError) and "not found" in exc.message:
            status = 404
        elif isinstance(exc, ConfigError | UnsupportedFormatError):
            status = 422
        return JSONResponse(status_code=status, content=exc.to_dict())

    def resolve(path: str) -> Path:
        return ws.resolve(path, must_exist=True)

    def detect_format(path: Path, fmt: FileFormat | None) -> str:
        if fmt is not None:
            return fmt.value
        if path.is_dir():
            return "directory"
        return FileFormat.from_path(path).value

    # -------------------------------------------------------------------- health

    @app.get("/health", tags=["system"])
    def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    # ------------------------------------------------------------------ datasets

    @app.get("/datasets", response_model=list[DatasetInfo], tags=["datasets"])
    def list_datasets() -> list[DatasetInfo]:
        """List supported data files in the workspace."""
        found: list[DatasetInfo] = []
        for path in sorted(ws.root.rglob("*")):
            rel = path.relative_to(ws.root)
            if any(part in _SKIP_DIRS or part.startswith(".") for part in rel.parts):
                continue
            if not path.is_file():
                continue
            try:
                fmt = FileFormat.from_path(path)
            except UnsupportedFormatError:
                continue
            found.append(
                DatasetInfo(path=rel.as_posix(), format=fmt.value, size_bytes=path.stat().st_size)
            )
            if len(found) >= MAX_LISTED_DATASETS:
                break
        return found

    @app.get("/datasets/metadata", response_model=DatasetMetadata, tags=["datasets"])
    def dataset_metadata(
        path: str = Query(min_length=1, max_length=1024),
        format: FileFormat | None = None,
    ) -> DatasetMetadata:
        """Schema, row count and size of one dataset (rows counted lazily)."""
        resolved = resolve(path)
        schema = infer_schema(resolved, format)
        rows = scan_dataset(resolved, format).select(pl.len()).collect().item()
        size = (
            sum(p.stat().st_size for p in resolved.rglob("*") if p.is_file())
            if resolved.is_dir()
            else resolved.stat().st_size
        )
        return DatasetMetadata(
            path=ws.relative(resolved),
            format=detect_format(resolved, format),
            size_bytes=size,
            rows=int(rows),
            columns=len(schema),
            schema=schema,
        )

    @app.post("/datasets/profile", tags=["datasets"])
    def dataset_profile(request: ProfileRequest) -> dict[str, Any]:
        resolved = resolve(request.path)
        frame = read_dataset(resolved, request.format)
        return profile_dataset(frame, request.path, bins=request.bins).to_dict()

    @app.post("/datasets/quality", tags=["datasets"])
    def dataset_quality(request: QualityRequest) -> dict[str, Any]:
        resolved = resolve(request.path)
        frame = read_dataset(resolved, request.format)

        def load_reference(name: str) -> pl.DataFrame:
            return read_dataset(resolve(request.references.get(name, name)))

        report = run_quality_checks(
            frame, request.rules, dataset=request.path, reference_loader=load_reference
        )
        return report.to_dict()

    @app.post("/query", response_model=QueryResponse, tags=["datasets"])
    def query(request: QueryRequest) -> QueryResponse:
        """Run read-only SQL over workspace files in a sandboxed DuckDB session."""
        with SQLEngine(workspace=ws, sandboxed=True) as engine:
            for name, path in request.tables.items():
                engine.register(name, path)
            frame = engine.query(request.sql, limit=request.limit + 1)
        truncated = frame.height > request.limit
        frame = frame.head(request.limit)
        return QueryResponse(
            columns=frame.columns,
            rows=_frame_records(frame),
            row_count=frame.height,
            truncated=truncated,
        )

    # ----------------------------------------------------------------- pipelines

    def load(request: PipelineRequest) -> tuple[Path, Any]:
        path = resolve(request.pipeline)
        if not path.is_file():
            raise HTTPException(status_code=422, detail="pipeline must be a YAML file")
        return path, load_pipeline(path, request.variables, allow_env=False)

    @app.post("/pipelines/validate", tags=["pipelines"])
    def validate_pipeline(request: PipelineRequest) -> dict[str, Any]:
        _, config = load(request)
        plan = build_plan(config)
        return {
            "valid": True,
            "name": config.name,
            "backend": request.backend or config.settings.backend,
            "order": plan.order,
            "dependencies": {k: sorted(v) for k, v in plan.dependencies.items()},
        }

    @app.post("/pipelines/run", response_model=RunAccepted, status_code=202, tags=["pipelines"])
    def run_pipeline(request: PipelineRequest) -> RunAccepted:
        """Start a pipeline run in the background; poll ``status_url`` for progress."""
        path, config = load(request)
        runner = PipelineRunner(config, base_dir=path.parent, workspace=ws, backend=request.backend)
        summary = runs.submit(runner)
        return RunAccepted(
            run_id=summary.run_id,
            status=summary.status.value,
            status_url=f"/runs/{summary.run_id}",
        )

    @app.get("/runs", response_model=list[RunListItem], tags=["pipelines"])
    def list_runs(limit: int = Query(default=50, ge=1, le=500)) -> list[RunListItem]:
        return [
            RunListItem(
                run_id=r.run_id,
                pipeline=r.pipeline,
                status=r.status.value,
                backend=r.backend,
                started_at=r.started_at.isoformat() if r.started_at else None,
                duration_seconds=r.duration_seconds,
                rows_written=r.rows_written,
            )
            for r in runs.list(limit)
        ]

    @app.get("/runs/{run_id}", tags=["pipelines"])
    def get_run(run_id: str) -> dict[str, Any]:
        summary = runs.get(run_id)
        if summary is None:
            raise HTTPException(status_code=404, detail=f"run {run_id!r} not found")
        return summary.to_dict()

    return app
