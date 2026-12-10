"""Benchmark orchestration and measurement.

Each (engine, task) pair runs in a fresh, spawned child process so that one engine's
allocations, caches and thread pools cannot affect another's measurements. Inside the
child, every repetition is measured with:

* wall time (``time.perf_counter``),
* CPU utilization (process user + system CPU time / wall time, so values above 100%
  mean more than one core was busy),
* peak memory: the highest resident set size sampled every 5 ms during the task,
  minus the RSS just before the task started.

Memory sampling can miss very short spikes; treat peak memory as an approximation.
"""

from __future__ import annotations

import gc
import json
import multiprocessing
import os
import platform
import statistics
import threading
import time
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, field_validator

from dataflow.benchmark.tasks import ENGINES, TASKS, engine_version, get_tasks, output_path
from dataflow.exceptions import BenchmarkError

SAMPLE_INTERVAL_SECONDS = 0.005


class BenchmarkConfig(BaseModel):
    rows: int = Field(default=1_000_000, ge=1_000)
    engines: list[str] = Field(default_factory=lambda: list(ENGINES))
    tasks: list[str] | None = None
    repeat: int = Field(default=3, ge=1, le=50)
    warmup: int = Field(default=1, ge=0, le=10)
    seed: int = 42
    workdir: Path = Path(".dataflow/benchmarks")
    isolate: bool = True

    @field_validator("engines")
    @classmethod
    def _check_engines(cls, value: list[str]) -> list[str]:
        unknown = set(value) - set(ENGINES)
        if unknown:
            raise ValueError(f"unknown engines {sorted(unknown)}; choose from {list(ENGINES)}")
        return list(dict.fromkeys(value))

    @field_validator("tasks")
    @classmethod
    def _check_tasks(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        unknown = set(value) - set(TASKS)
        if unknown:
            raise ValueError(f"unknown tasks {sorted(unknown)}; choose from {list(TASKS)}")
        return list(dict.fromkeys(value))

    @property
    def task_names(self) -> list[str]:
        return self.tasks or list(TASKS)


class Measurement(BaseModel):
    seconds: float
    peak_memory_bytes: int
    cpu_percent: float
    output_rows: int


class BenchmarkResult(BaseModel):
    engine: str
    task: str
    rows: int
    status: str = "ok"
    error: str | None = None
    measurements: list[Measurement] = Field(default_factory=list)
    median_seconds: float | None = None
    min_seconds: float | None = None
    max_seconds: float | None = None
    stdev_seconds: float | None = None
    throughput_rows_per_second: float | None = None
    peak_memory_bytes: int | None = None
    median_cpu_percent: float | None = None
    output_rows: int | None = None

    def finalize(self) -> BenchmarkResult:
        if not self.measurements:
            return self
        times = [m.seconds for m in self.measurements]
        self.median_seconds = statistics.median(times)
        self.min_seconds = min(times)
        self.max_seconds = max(times)
        self.stdev_seconds = statistics.stdev(times) if len(times) > 1 else 0.0
        self.throughput_rows_per_second = (
            self.rows / self.median_seconds if self.median_seconds > 0 else None
        )
        self.peak_memory_bytes = max(m.peak_memory_bytes for m in self.measurements)
        self.median_cpu_percent = statistics.median(m.cpu_percent for m in self.measurements)
        self.output_rows = self.measurements[-1].output_rows
        return self


class BenchmarkReport(BaseModel):
    run_id: str
    created_at: datetime
    config: dict[str, Any]
    environment: dict[str, Any]
    results: list[BenchmarkResult]

    def to_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


# --------------------------------------------------------------------- measurement


class _MemorySampler:
    def __init__(self) -> None:
        import psutil

        self._process = psutil.Process(os.getpid())
        self._stop = threading.Event()
        self.peak = 0
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            self.peak = max(self.peak, self._process.memory_info().rss)
            self._stop.wait(SAMPLE_INTERVAL_SECONDS)

    def __enter__(self) -> _MemorySampler:
        self.peak = self._process.memory_info().rss
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join()
        self.peak = max(self.peak, self._process.memory_info().rss)


def measure_task(
    engine: str, task: str, paths: dict[str, str], repeat: int, warmup: int = 1
) -> list[dict[str, Any]]:
    """Run ``warmup`` unmeasured runs, then measure ``repeat`` runs of one task.

    Warm-up runs absorb one-time costs (lazy imports, file-system cache) that would
    otherwise distort the first measurement.
    """
    try:
        import psutil
    except ImportError as exc:
        raise BenchmarkError(
            "Benchmarks require psutil: pip install 'dataflow-engine[benchmark]'"
        ) from exc
    func = get_tasks(engine)[task]
    process = psutil.Process(os.getpid())
    for _ in range(warmup):
        func(paths)
    results: list[dict[str, Any]] = []
    for _ in range(repeat):
        gc.collect()
        baseline = process.memory_info().rss
        cpu_before = process.cpu_times()
        with _MemorySampler() as sampler:
            start = time.perf_counter()
            rows = func(paths)
            elapsed = time.perf_counter() - start
        cpu_after = process.cpu_times()
        cpu = (cpu_after.user - cpu_before.user) + (cpu_after.system - cpu_before.system)
        results.append(
            {
                "seconds": elapsed,
                "peak_memory_bytes": max(0, sampler.peak - baseline),
                "cpu_percent": round(100.0 * cpu / elapsed, 2) if elapsed > 0 else 0.0,
                "output_rows": rows,
            }
        )
    return results


# --------------------------------------------------------------------- orchestration


def prepare_inputs(config: BenchmarkConfig) -> dict[str, str]:
    """Generate (or reuse cached) synthetic input files for the benchmark."""
    from dataflow.generate import generate_dataset
    from dataflow.io import write_dataset

    workdir = config.workdir
    workdir.mkdir(parents=True, exist_ok=True)
    stem = f"{config.rows}-{config.seed}"
    paths = {
        "shipments_csv": workdir / f"shipments-{stem}.csv",
        "shipments_parquet": workdir / f"shipments-{stem}.parquet",
        "products_parquet": workdir / f"products-{stem}.parquet",
    }
    if not all(p.exists() for p in paths.values()):
        shipments = generate_dataset("shipments", config.rows, config.seed)
        write_dataset(shipments, paths["shipments_csv"])
        write_dataset(shipments, paths["shipments_parquet"])
        write_dataset(
            generate_dataset("products", config.rows, config.seed), paths["products_parquet"]
        )
    return {k: str(v.resolve()) for k, v in paths.items()}


def environment_info(engines: list[str]) -> dict[str, Any]:
    info: dict[str, Any] = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor() or None,
        "cpu_count": os.cpu_count(),
        "versions": {engine: engine_version(engine) for engine in engines},
    }
    try:
        import psutil

        info["total_memory_bytes"] = psutil.virtual_memory().total
    except ImportError:  # pragma: no cover
        info["total_memory_bytes"] = None
    return info


def _engine_available(engine: str) -> bool:
    return engine_version(engine) is not None


def run_benchmark(
    config: BenchmarkConfig, progress: Callable[[str], None] | None = None
) -> BenchmarkReport:
    """Run every configured (engine, task) pair and return the report."""
    notify = progress or (lambda _msg: None)
    notify(f"Preparing {config.rows:,}-row synthetic dataset in {config.workdir}")
    inputs = prepare_inputs(config)
    results: list[BenchmarkResult] = []
    context = multiprocessing.get_context("spawn")
    for engine in config.engines:
        paths = {**inputs, "output_parquet": str(output_path(config.workdir, engine).resolve())}
        for task in config.task_names:
            result = BenchmarkResult(engine=engine, task=task, rows=config.rows)
            if not _engine_available(engine):
                result.status = "skipped"
                result.error = f"{engine} is not installed"
                results.append(result)
                continue
            notify(f"{engine}: {task}")
            try:
                if config.isolate:
                    with ProcessPoolExecutor(max_workers=1, mp_context=context) as pool:
                        raw = pool.submit(
                            measure_task, engine, task, paths, config.repeat, config.warmup
                        ).result()
                else:
                    raw = measure_task(engine, task, paths, config.repeat, config.warmup)
                result.measurements = [Measurement(**m) for m in raw]
                result.finalize()
            except Exception as exc:
                result.status = "error"
                result.error = f"{type(exc).__name__}: {exc}"
            results.append(result)
    for engine in config.engines:
        output_path(config.workdir, engine).unlink(missing_ok=True)
    now = datetime.now(UTC)
    return BenchmarkReport(
        run_id=f"{now:%Y%m%dT%H%M%S}",
        created_at=now,
        config=config.model_dump(mode="json"),
        environment=environment_info(config.engines),
        results=results,
    )
