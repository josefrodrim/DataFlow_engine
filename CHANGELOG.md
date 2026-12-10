# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- Documentation now separates implemented, CI-verified, unverified and pending
  features (README status table, TASKS, ROADMAP).
- `.gitignore` excludes local secret files (`.env*`, `*.pem`, `*.key`).

### Known issues
- GitHub Actions test jobs fail on Python 3.13 (all OSes). They pass on 3.12 in CI and
  on 3.13 locally; the cause is not yet identified.

## [0.1.0] - 2026-12-10

### Added
- Core interfaces (`DatasetReader`, `DatasetWriter`, `ExecutionBackend`), an exception
  hierarchy, structured logging (text/JSON) and workspace path sandboxing.
- Readers for CSV, JSON, JSONL and Parquet: schema inference, delimiters, streaming
  encoding validation, gzip/zstd input, lazy scans, batch iteration and Hive-partitioned
  directories.
- Writers with compression (zstd, snappy, gzip, lz4, brotli) and Hive partitioning.
- 14 declarative transformation operations, with interchangeable Polars and DuckDB
  backends and a parity test suite.
- YAML pipelines: variables, validation, DAG ordering with cycle detection, retries
  with backoff, fail-fast or continue-on-failure, run summaries and a JSON run store.
- Data quality rules (schema, not_null, unique, no_duplicates, range, regex,
  allowed_values, referential, row_count) with structured reports.
- Dataset profiling: statistics, quantiles, histograms, top values, cardinality.
- `SQLEngine`: DuckDB SQL over local files, with a sandboxed mode.
- Seeded synthetic inventory/logistics data generator with optional defect injection.
- Pandas/Polars/DuckDB benchmark framework with process isolation.
- CLI commands: `init`, `validate`, `run`, `profile`, `quality`, `schema`, `query`,
  `generate`, `benchmark`, `serve`.
- FastAPI REST API and Streamlit dashboard.
- Docker image, GitHub Actions CI, pre-commit configuration and documentation.
