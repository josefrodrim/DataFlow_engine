# Roadmap

Status markers: **done** · *in progress* · planned. Detailed task tracking lives in
[TASKS.md](TASKS.md).

| Milestone | Scope | Status |
| --- | --- | --- |
| 1. Scaffolding and core interfaces | Package layout, protocols, exceptions, logging, workspace | **done** |
| 2. Ingestion and transformation | Readers, writers, operations, Polars and DuckDB backends | **done** |
| 3. YAML pipeline execution | Config schema, DAG, runner, retries, run store | **done** |
| 4. Data quality and profiling | Rules, reports, profiler | **done** |
| 5. CLI and example pipelines | All CLI commands, examples, starter template | **done** |
| 6. Benchmarking framework | Process-isolated Pandas/Polars/DuckDB comparison | **done** |
| 7. REST API and dashboard | FastAPI service, Streamlit dashboard | **done** |
| 8. Optional Rust extensions | PyO3/Maturin kernels | pending (blocked: no Rust toolchain; no Rust code exists) |
| 9. Docs, testing, CI/CD | Docs, unit/integration/e2e tests, GitHub Actions, Docker | *in progress*: CI green on Python 3.12, failing on 3.13 |

## Next

- **Fix the Python 3.13 CI jobs.** They fail on all OSes but pass locally; diagnose
  from the run logs first.

- **Parallel execution** of independent DAG branches (thread pool, configurable).
- **Lazy pipelines**: keep Polars `LazyFrame`s between steps and use `sink_parquet`,
  so pipelines stream end to end.
- **Incremental runs**: skip nodes whose inputs and configuration hashes are unchanged.
- **More quality rules**: freshness (max timestamp age), statistical bounds,
  cross-column conditions, custom SQL assertions.
- **Rust extensions** (milestone 8): PyO3 kernels for hot paths such as streaming
  encoding validation and Hive path parsing, built with Maturin as an optional wheel,
  with a pure-Python fallback.
- **API hardening**: optional token authentication, request rate limits and a
  persistent run queue.
- **Connectors**: SQLite/PostgreSQL sources through DuckDB extensions, and object
  storage (S3-compatible) paths.
- **Data contracts**: generate quality rules from a profile ("snapshot" mode).
