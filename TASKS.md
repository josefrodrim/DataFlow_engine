# Tasks

Last updated: 2026-12-10.

## Implemented

### Milestone 1: Scaffolding and core interfaces
- [x] src-layout package, `pyproject.toml` (uv, hatchling), optional extras
- [x] Protocols: `DatasetReader`, `DatasetWriter`, `ExecutionBackend`
- [x] `DataFlowError` hierarchy with `to_dict()`
- [x] Structured logging (Rich text / JSON lines)
- [x] `Workspace` path sandbox (traversal, absolute paths, symlink escapes)

### Milestone 2: Ingestion and transformation
- [x] CSV/JSON/JSONL/Parquet readers: read, lazy scan, batches, streaming collect
- [x] Schema inference, delimiters, null values, schema overrides
- [x] Streaming encoding validation; non-UTF-8 transcoding; gzip/zstd input
- [x] Hive-partitioned directory input with schema unification
- [x] Writers with compression and Hive partitioning (sanitized partition values)
- [x] 14 operations; Polars backend (lazy) and DuckDB backend (CTE compiler)
- [x] Backend parity test suite

### Milestone 3: YAML pipeline execution
- [x] `PipelineConfig` with reference validation and `${var}` / `${env.X}` interpolation
- [x] YAML 1.1 `on:`/`off:` boolean-key normalization
- [x] DAG build, deterministic topological order, cycle detection
- [x] Runner: retries with backoff, fail-fast / continue, downstream skipping
- [x] Run summaries (duration, throughput, peak RSS, CPU) and atomic JSON run store

### Milestone 4: Data quality and profiling
- [x] Rules: schema, not_null, unique, no_duplicates, range, regex, allowed_values,
      referential, row_count; error/warning severities
- [x] Structured quality reports (summary, score, samples)
- [x] Profiler: stats, quantiles, histograms, top values, cardinality, missing ratios

### Milestone 5: CLI and example pipelines
- [x] `init`, `validate`, `run`, `profile`, `quality`, `schema`, `query`, `generate`,
      `benchmark`, `serve`
- [x] Example pipelines (Polars and DuckDB) and an example rule file
- [x] Synthetic inventory/logistics generator with defect injection

### Milestone 6: Benchmarking framework
- [x] Seven tasks implemented for Pandas, Polars and DuckDB with equal-result tests
- [x] Process isolation, warm-up, median/min/max/stdev, throughput, peak memory, CPU%

### Milestone 7: REST API and dashboard
- [x] FastAPI: health, datasets, metadata, profile, quality, sandboxed SQL, pipeline
      validate/run, run status
- [x] Streamlit dashboard: runs, durations, throughput, memory, quality, statistics,
      benchmarks

### Milestone 9: Documentation, testing, CI/CD
- [x] README, ARCHITECTURE, CONTRIBUTING, CHANGELOG, SECURITY, ROADMAP, LICENSE
- [x] docs: installation, CLI, pipelines, API, benchmarks
- [x] Unit, integration and e2e tests; 98% line coverage measured locally
- [x] Ruff + mypy `--strict` clean; pre-commit config
- [x] GitHub Actions workflow (lint, test matrix, Docker build), Dockerfile
- [x] JSON Schema for pipeline files (`configs/pipeline.schema.json`)

## Pending
- [ ] Run the CI workflow on GitHub (Linux/Windows matrix not verified locally)
- [ ] Build and run the Docker image (Docker was not used in this environment)
- [ ] Parallel execution of independent DAG branches
- [ ] Keep Polars data lazy between pipeline steps (end-to-end streaming)
- [ ] Freshness and custom SQL quality rules
- [ ] Optional API authentication

## Blocked
- [ ] **Milestone 8: Rust/PyO3/Maturin extensions.** No Rust toolchain (`cargo`) is
      installed in the development environment, so nothing can be built or tested.
      Unblock: install Rust via rustup, then add a `rust/` crate built with Maturin as an
      optional extension with a pure-Python fallback.
