# Architecture

DataFlow Engine follows a layered, ports-and-adapters design:

1. **Interfaces** (CLI, REST API, dashboard) parse input and render output. They hold
   no business logic.
2. **Core packages** implement ingestion, transformation, orchestration, quality,
   profiling, SQL and benchmarking.
3. **Engines** (Polars, DuckDB, PyArrow) do the actual data processing. Core code
   reaches them through small protocols, so engines can be swapped or added.

```mermaid
flowchart TB
    subgraph adapters[Interface adapters]
        cli[cli/main.py<br/>Typer + Rich]
        api[api/app.py<br/>FastAPI]
        dash[dashboard/app.py<br/>Streamlit + Plotly]
    end
    subgraph core[Core]
        config[config<br/>Pydantic models, YAML loader, variables]
        pipeline[pipeline<br/>DAG, runner, retries, run store]
        transform[transform<br/>operations + backend registry]
        quality[quality<br/>rules + engine + reports]
        profiling[profiling]
        sql[sql<br/>SQLEngine]
        io[io<br/>readers, writers, encoding]
        generate[generate<br/>synthetic data]
        benchmark[benchmark]
        ports[core/interfaces.py<br/>DatasetReader, DatasetWriter, ExecutionBackend]
        ws[workspace.py<br/>path sandbox]
    end
    cli & api & dash --> core
    pipeline --> config & transform & quality & io & ws
    transform --> ports
    io --> ports
    ports -.implemented by.-> polarsb[PolarsBackend] & duckdbb[DuckDBBackend] & readers[CSV/JSON/JSONL/Parquet readers]
```

## Package map

| Package | Responsibility |
| --- | --- |
| `dataflow.core` | Protocols (`interfaces.py`), file formats and dtype names (`types.py`), process metrics. |
| `dataflow.exceptions` | Error hierarchy rooted at `DataFlowError`. Every error serializes with `to_dict()`. |
| `dataflow.log` | Structured logging: Rich text or one-JSON-object-per-line. |
| `dataflow.workspace` | `Workspace.resolve()` keeps every path inside a root, which blocks traversal and symlink escapes. |
| `dataflow.io` | Readers (read / scan / iter_batches), writers (compression, Hive partitioning), streaming encoding validation, reader/writer registries. |
| `dataflow.transform` | Pydantic operation models (discriminated union on `op`), plus the Polars backend (lazy plan, one `collect`) and the DuckDB backend (CTE chain compiled to one SQL query). |
| `dataflow.config` | `PipelineConfig` schema with reference validation, YAML loading, `${var}` / `${env.NAME}` interpolation. |
| `dataflow.pipeline` | `build_plan()` (graphlib topological sort, cycle detection), `PipelineRunner` (retries, failure propagation, metrics), `RunStore` (atomic JSON persistence). |
| `dataflow.quality` | Rule models, `QualityEngine`, `QualityReport` (errors vs. warnings, score). |
| `dataflow.profiling` | `profile_dataset()` / `profile_column()`. |
| `dataflow.sql` | `SQLEngine`: DuckDB views over files, or an in-memory sandbox with external access disabled. |
| `dataflow.generate` | Seeded synthetic products, warehouses, inventory and shipments, with optional defect injection. |
| `dataflow.benchmark` | Task implementations per engine, a process-isolated measurement runner, and reports. |

## Data exchange

`polars.DataFrame` is the exchange type between components. It is backed by Arrow, so
moving data into DuckDB (`con.register(name, frame.to_arrow())`) and back
(`relation.pl()`) is zero-copy for most types.

## Pipeline execution

```mermaid
sequenceDiagram
    participant U as User (CLI/API)
    participant L as config.loader
    participant P as pipeline.dag
    participant R as PipelineRunner
    participant B as ExecutionBackend
    participant Q as QualityEngine
    U->>L: load_pipeline(yaml, variables)
    L-->>U: PipelineConfig (validated)
    U->>R: PipelineRunner(config).run()
    R->>P: build_plan(config)
    P-->>R: nodes in topological order
    loop every node
        alt source
            R->>R: read_dataset (with retries)
        else step
            R->>B: apply(frame, operations, tables) / sql(query, tables)
        else quality
            R->>Q: run(frame, rules)
            Q-->>R: report (fail -> node fails, warn -> node warning)
        else sink
            R->>R: write_dataset (with retries)
        end
        R-->>U: on_update(summary)
    end
    R-->>U: RunSummary (status, metrics, quality reports)
```

The graph has four node kinds: `source:<name>`, `step:<name>`, `quality:<dataset>_<i>`
and `sink:<name>`.

- A step depends on its `input`, on join `right` datasets, and on the `inputs` of a
  SQL step or SQL operation.
- A quality node depends on its dataset and on any referential-integrity reference
  that is a pipeline dataset.
- A sink depends on its input dataset **and** on every `on_failure: fail` quality
  check of that dataset.

When a node fails, every node downstream of it is marked `skipped`. With `fail_fast`
(the default), the runner also skips every remaining node. Retries
(`settings.retries`, exponential backoff) apply to every node kind except quality
failures, because a deterministic check would fail again.

## Backends

| | Polars backend | DuckDB backend |
| --- | --- | --- |
| Execution | Builds a `LazyFrame` and collects once (streaming engine optional) | Compiles operations into chained CTEs and runs one query |
| Expressions | `pl.sql_expr` | Native SQL |
| Row order | Preserved (`maintain_order=True`) | Guaranteed only after `sort`. The backend re-applies a pending `ORDER BY` after order-preserving operations. |
| Result types | Counts normalized to Int64 | `HUGEINT` sums normalized to Int64 |

Parity tests (`tests/unit/test_transform.py::test_backend_parity`) run every operation
on both backends and compare the results, ignoring row order.

## Extension points

- `dataflow.io.register_reader()` / `register_writer()` add a new file format.
- `dataflow.transform.register_backend(name, factory)` adds an execution backend (any
  object that satisfies `ExecutionBackend`).
- Add a quality rule by creating a Pydantic model in `quality/rules.py`, adding it to
  the `QualityRule` union, and handling it in `QualityEngine.evaluate`.

## Error handling

Every intentional error subclasses `DataFlowError` and carries `message` and
`details`. The CLI maps these errors to exit code 2 (1 means a pipeline or quality
failure). The API maps them to HTTP status codes: `WorkspaceAccessError` → 403 or 404,
`ConfigError` → 422, others → 400.
