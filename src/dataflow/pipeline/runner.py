"""Pipeline execution: ordering, retries, failure handling and execution summaries."""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from dataflow.config.models import PipelineConfig
from dataflow.core.interfaces import ExecutionBackend
from dataflow.core.metrics import cpu_seconds, peak_rss_bytes
from dataflow.exceptions import DataFlowError, QualityCheckError, StepExecutionError
from dataflow.io.readers import read_dataset
from dataflow.io.writers import write_dataset
from dataflow.log import get_logger, log_event
from dataflow.pipeline.dag import ExecutionPlan, Node, NodeKind, build_plan
from dataflow.pipeline.models import NodeResult, NodeStatus, RunStatus, RunSummary
from dataflow.quality.engine import QualityEngine
from dataflow.transform.backends import get_backend
from dataflow.workspace import Workspace

EventCallback = Callable[[RunSummary], None]


def new_run_id() -> str:
    return f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"


class PipelineRunner:
    """Executes a validated :class:`PipelineConfig`.

    Args:
        config: The pipeline definition.
        base_dir: Directory relative paths are resolved against (usually the folder
            containing the pipeline file).
        workspace: Optional sandbox; when given, every path must resolve inside it.
        backend: Overrides ``settings.backend``.
        on_update: Called with the summary after every node state change (used by
            the REST API to expose live status).
        sleep: Injectable sleep function (tests use it to skip retry delays).
    """

    def __init__(
        self,
        config: PipelineConfig,
        *,
        base_dir: str | Path | None = None,
        workspace: Workspace | None = None,
        backend: str | None = None,
        on_update: EventCallback | None = None,
        sleep: Callable[[float], None] = time.sleep,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.workspace = workspace
        self.base_dir = (
            Path(base_dir) if base_dir else (workspace.root if workspace else Path.cwd())
        )
        self.backend_name = backend or config.settings.backend
        self.plan: ExecutionPlan = build_plan(config)
        self.on_update = on_update
        self._sleep = sleep
        self._logger = logger or get_logger("pipeline")
        self._datasets: dict[str, pl.DataFrame] = {}
        self._backends: dict[str, ExecutionBackend] = {}

    # -- helpers -------------------------------------------------------------------

    def resolve_path(self, path: str) -> Path:
        if self.workspace is not None:
            candidate = Path(path)
            if not candidate.is_absolute():
                candidate = self.base_dir / candidate
            return self.workspace.resolve(candidate)
        candidate = Path(path).expanduser()
        return candidate if candidate.is_absolute() else (self.base_dir / candidate).resolve()

    def _backend(self, name: str | None = None) -> ExecutionBackend:
        key = name or self.backend_name
        if key not in self._backends:
            self._backends[key] = get_backend(key)
        return self._backends[key]

    def _emit(self, summary: RunSummary) -> None:
        if self.on_update is not None:
            self.on_update(summary)

    def _load_reference(self, name: str) -> pl.DataFrame:
        if name in self._datasets:
            return self._datasets[name]
        return read_dataset(self.resolve_path(name))

    # -- node execution ------------------------------------------------------------

    def _execute(self, node: Node, result: NodeResult, summary: RunSummary) -> None:
        cfg = self.config
        match node.kind:
            case NodeKind.SOURCE:
                source = cfg.sources[node.name]
                path = self.resolve_path(source.path)
                frame = read_dataset(
                    path, source.format, source.options, streaming=source.streaming
                )
                self._datasets[node.name] = frame
                summary.rows_read += frame.height
                result.details["path"] = str(path)
            case NodeKind.STEP:
                step = cfg.steps[node.name]
                backend = self._backend(step.backend)
                tables = {d: self._datasets[d] for d in step.dependencies()}
                if step.sql is not None:
                    frame = backend.sql(step.sql, tables)
                else:
                    assert step.input is not None
                    frame = backend.apply(self._datasets[step.input], step.operations, tables)
                self._datasets[node.name] = frame
                result.details["backend"] = backend.name
            case NodeKind.QUALITY:
                assert node.index is not None
                check = cfg.quality[node.index]
                engine = QualityEngine(self._datasets, self._load_reference)
                report = engine.run(self._datasets[check.dataset], check.rules, check.dataset)
                summary.quality.append(report.to_dict())
                result.details["quality"] = report.summary()
                frame = self._datasets[check.dataset]
                if not report.passed:
                    if check.on_failure == "fail":
                        report.raise_on_failure()
                    result.status = NodeStatus.WARNING
                elif report.warnings:
                    result.status = NodeStatus.WARNING
            case NodeKind.SINK:
                sink = cfg.sinks[node.name]
                frame = self._datasets[sink.input]
                path = self.resolve_path(sink.path)
                files = write_dataset(frame, path, sink.format, sink.options)
                summary.rows_written += frame.height
                summary.outputs.extend(str(f) for f in files)
                result.details.update(path=str(path), files=len(files))
        result.rows = frame.height
        result.columns = frame.width

    def _run_node(self, node: Node, result: NodeResult, summary: RunSummary) -> None:
        settings = self.config.settings
        delay = settings.retry_delay_seconds
        max_attempts = settings.retries + 1
        result.status = NodeStatus.RUNNING
        result.started_at = datetime.now(UTC)
        self._emit(summary)
        start = time.perf_counter()
        try:
            for attempt in range(1, max_attempts + 1):
                result.attempts = attempt
                try:
                    self._execute(node, result, summary)
                    if result.status == NodeStatus.RUNNING:
                        result.status = NodeStatus.SUCCESS
                    return
                except QualityCheckError:
                    raise  # deterministic; retrying cannot help
                except Exception as exc:
                    if attempt >= max_attempts:
                        raise
                    log_event(
                        self._logger,
                        logging.WARNING,
                        "node attempt failed; retrying",
                        node=node.id,
                        attempt=attempt,
                        error=str(exc),
                        delay_seconds=delay,
                    )
                    self._sleep(delay)
                    delay *= settings.retry_backoff
        finally:
            result.duration_seconds = round(time.perf_counter() - start, 6)
            result.finished_at = datetime.now(UTC)

    # -- public API ----------------------------------------------------------------

    def new_summary(self, run_id: str | None = None) -> RunSummary:
        return RunSummary(
            run_id=run_id or new_run_id(),
            pipeline=self.config.name,
            backend=self.backend_name,
            nodes=[
                NodeResult(node_id=node_id, kind=node.kind.value, name=node.name)
                for node_id in self.plan.order
                for node in [self.plan.nodes[node_id]]
            ],
        )

    def run(self, run_id: str | None = None) -> RunSummary:
        """Execute the pipeline. Never raises for node failures; inspect ``status``."""
        summary = self.new_summary(run_id)
        summary.status = RunStatus.RUNNING
        summary.started_at = datetime.now(UTC)
        cpu_start = cpu_seconds()
        wall_start = time.perf_counter()
        self._datasets.clear()
        log_event(
            self._logger,
            logging.INFO,
            "pipeline started",
            pipeline=self.config.name,
            run_id=summary.run_id,
            backend=self.backend_name,
            nodes=len(summary.nodes),
        )
        self._emit(summary)
        blocked: set[str] = set()
        aborted = False
        for result in summary.nodes:
            node = self.plan.nodes[result.node_id]
            if aborted or result.node_id in blocked:
                result.status = NodeStatus.SKIPPED
                result.error = "skipped: upstream failure" if not aborted else "skipped: fail_fast"
                continue
            try:
                self._run_node(node, result, summary)
                log_event(
                    self._logger,
                    logging.INFO,
                    "node finished",
                    node=node.id,
                    status=result.status.value,
                    rows=result.rows,
                    duration_seconds=result.duration_seconds,
                    attempts=result.attempts,
                )
            except Exception as exc:
                result.status = NodeStatus.FAILED
                result.error = exc.message if isinstance(exc, DataFlowError) else repr(exc)
                summary.error = summary.error or f"{node.id}: {result.error}"
                log_event(
                    self._logger,
                    logging.ERROR,
                    "node failed",
                    node=node.id,
                    attempts=result.attempts,
                    error=result.error,
                )
                blocked |= self.plan.dependents(node.id)
                if self.config.settings.fail_fast:
                    aborted = True
            self._emit(summary)

        failed = any(r.status == NodeStatus.FAILED for r in summary.nodes)
        summary.status = RunStatus.FAILED if failed else RunStatus.SUCCESS
        summary.finished_at = datetime.now(UTC)
        summary.duration_seconds = round(time.perf_counter() - wall_start, 6)
        summary.cpu_seconds = round(cpu_seconds() - cpu_start, 6)
        summary.peak_memory_bytes = peak_rss_bytes()
        if summary.duration_seconds > 0:
            summary.throughput_rows_per_second = round(
                summary.rows_read / summary.duration_seconds, 2
            )
        log_event(
            self._logger,
            logging.INFO if not failed else logging.ERROR,
            "pipeline finished",
            pipeline=self.config.name,
            run_id=summary.run_id,
            status=summary.status.value,
            duration_seconds=summary.duration_seconds,
            rows_read=summary.rows_read,
            rows_written=summary.rows_written,
        )
        self._emit(summary)
        return summary

    def dataset(self, name: str) -> pl.DataFrame:
        """Return a dataset materialized by the last run (useful in tests/notebooks)."""
        try:
            return self._datasets[name]
        except KeyError:
            raise StepExecutionError(f"Dataset {name!r} was not materialized") from None


def run_pipeline(
    config: PipelineConfig,
    *,
    base_dir: str | Path | None = None,
    workspace: Workspace | None = None,
    backend: str | None = None,
) -> RunSummary:
    """Convenience wrapper around :class:`PipelineRunner`."""
    return PipelineRunner(config, base_dir=base_dir, workspace=workspace, backend=backend).run()
