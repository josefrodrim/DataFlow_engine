# DataFlow Engine

A local-first data engineering and ETL framework built on [Polars](https://pola.rs) and
[DuckDB](https://duckdb.org). Use it to read, validate, transform, query, profile and
export structured datasets on one machine. Pipelines are declarative YAML files, and
two execution backends can be swapped for one another.

DataFlow Engine is a conventional data processing tool. It contains no machine
learning or AI functionality, and every dataset it generates is synthetic and
non-personal.

## Project status

| Status | Scope |
| --- | --- |
| **Implemented and tested locally** | Ingestion, transformation (Polars + DuckDB), YAML pipelines, data quality, profiling, SQL engine, export, synthetic data generator, benchmarks, CLI, REST API, dashboard. 217 tests, 98% line coverage (macOS, Python 3.12 and 3.13). |
| **Verified in GitHub Actions** | Lint (ruff + mypy), Docker build, and tests on Python 3.12 for Linux, macOS and Windows. |
| **Unverified / open** | The Python 3.13 test jobs fail in CI on all three OSes. The same suite passes locally on Python 3.13.18 (macOS), and the root cause is not yet identified (see [TASKS.md](TASKS.md)). |
| **Pending** | Optional Rust (PyO3/Maturin) extensions (milestone 8): not started, because no Rust toolchain was available. |

## Features

| Area | What you get |
| --- | --- |
| **Ingestion** | CSV, JSON, JSONL and Parquet readers. Schema inference, custom delimiters, encoding validation, gzip/zstd input, lazy streaming scans, batch iteration and Hive-partitioned directories. |
| **Transformation** | 14 declarative operations (filter, select, drop, rename, sort, deduplicate, derive, cast, fill_null, drop_nulls, join, aggregate, limit, sql). Two backends, **Polars** and **DuckDB**, checked against each other by parity tests. |
| **Pipelines** | YAML definitions with `${variables}`, validation, dependency resolution (DAG), retries with exponential backoff, `fail_fast` or continue-on-failure, structured logs and JSON run summaries. |
| **Data quality** | Rules for schema, missing values, duplicates, unique keys, numeric ranges, regex patterns, allowed values, referential integrity and row counts. Each rule is an error or a warning. Reports are structured JSON. |
| **Profiling** | Per-column statistics, quantiles, histograms, top values, cardinality, missing-value ratios and dataset summaries. |
| **SQL** | DuckDB SQL over local files, with joins and aggregations across datasets. A sandbox mode blocks file access outside the workspace. |
| **Export** | CSV, JSON, JSONL and Parquet output. Compression options: zstd, snappy, gzip, lz4, brotli. Hive partitioning is available. |
| **Benchmarks** | Pandas vs Polars vs DuckDB on reproducible synthetic logistics data. Measures time, throughput, peak memory and CPU. Each run happens in an isolated process. |
| **Interfaces** | A Typer CLI, a FastAPI REST API (scoped to a workspace) and a Streamlit dashboard. |

## Installation

Requires Python 3.12 or newer. With [uv](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/josefrodrim/DataFlow_engine.git
cd DataFlow_engine
uv sync --all-extras          # core + api + dashboard + benchmark extras + dev tools
uv run dataflow --version
```

With pip, install the core package and only the extras you need:

```bash
pip install -e .                    # core: CLI, pipelines, quality, profiling, SQL
pip install -e ".[api]"             # + REST API (FastAPI, Uvicorn)
pip install -e ".[dashboard]"       # + Streamlit dashboard (Streamlit, Plotly)
pip install -e ".[benchmark]"       # + Pandas and psutil for benchmarks
```

See [docs/installation.md](docs/installation.md) for Docker and development setup.

## Quickstart

```bash
# 1. Create synthetic inventory/logistics data (1% of rows get injected defects)
uv run dataflow generate --rows 100000 --output examples/data --dirty-ratio 0.01

# 2. Validate the example pipeline and print its execution plan
uv run dataflow validate examples/pipelines/inventory_etl.yaml

# 3. Run it (Polars backend by default; --backend duckdb to switch)
uv run dataflow run examples/pipelines/inventory_etl.yaml

# 4. Inspect data
uv run dataflow profile examples/data/inventory.parquet
uv run dataflow quality examples/data/inventory.parquet \
    --rules examples/quality/inventory_rules.yaml \
    --reference warehouses=examples/data/warehouses.parquet
uv run dataflow query "SELECT region, SUM(stock_value) FROM enriched_inventory GROUP BY 1" \
    --table enriched_inventory=examples/output/enriched_inventory

# 5. Compare engines
uv run dataflow benchmark --rows 1000000

# 6. Serve the API and open the dashboard
uv run dataflow serve --workspace .
uv run streamlit run dashboard/app.py -- --workspace .
```

To start a new project from a template, run `dataflow init my-project --sample-rows 10000`.

## A pipeline at a glance

```yaml
name: inventory_etl
variables:
  data_dir: ../data
settings:
  backend: polars        # or duckdb
  retries: 1
sources:
  inventory:  {path: "${data_dir}/inventory.parquet"}
  warehouses: {path: "${data_dir}/warehouses.parquet"}
steps:
  clean_inventory:
    input: inventory
    operations:
      - {op: drop_nulls, columns: [sku, quantity]}
      - {op: filter, expr: "quantity >= 0"}
      - {op: derive, columns: {stock_value: "quantity * unit_cost"}}
  by_region:
    sql: SELECT region, SUM(stock_value) AS value FROM enriched GROUP BY region
    inputs: [enriched]
  enriched:
    input: clean_inventory
    operations:
      - {op: join, right: warehouses, on: warehouse_id}
quality:
  - dataset: enriched
    rules:
      - {type: unique, columns: [record_id]}
      - {type: referential, column: warehouse_id, reference: warehouses, reference_column: warehouse_id}
sinks:
  out: {input: by_region, path: ../output/by_region.parquet, options: {compression: zstd}}
```

Steps can be declared in any order; DataFlow derives the execution order from their
references. Sinks wait for every blocking quality check on their input, so data that
fails validation is never exported. Full reference: [docs/pipelines.md](docs/pipelines.md).

## Using it as a library

```python
from dataflow.config import load_pipeline
from dataflow.pipeline import PipelineRunner
from dataflow.io import read_dataset
from dataflow.quality import parse_rules, run_quality_checks
from dataflow.profiling import profile_dataset

summary = PipelineRunner(load_pipeline("pipeline.yaml"), base_dir=".").run()
print(summary.status, summary.rows_written)

frame = read_dataset("data/inventory.parquet")
report = run_quality_checks(frame, parse_rules([{"type": "not_null", "columns": ["sku"]}]))
print(report.summary())
print(profile_dataset(frame).column("quantity").quantiles)
```

## Architecture

```mermaid
flowchart LR
    subgraph Interfaces
        CLI[Typer CLI]
        API[FastAPI REST API]
        DASH[Streamlit dashboard]
    end
    subgraph Core["Core (framework-agnostic)"]
        CFG[config: YAML + Pydantic]
        PIPE[pipeline: DAG, runner, run store]
        TR[transform: operations]
        QA[quality]
        PROF[profiling]
        SQL[sql engine]
        IO[io: readers / writers]
        GEN[generate: synthetic data]
        BENCH[benchmark]
    end
    subgraph Engines
        PL[(Polars)]
        DD[(DuckDB)]
        PA[(PyArrow)]
    end
    CLI --> CFG & PIPE & QA & PROF & SQL & GEN & BENCH
    API --> PIPE & QA & PROF & SQL
    DASH --> PIPE & PROF & BENCH
    PIPE --> CFG & TR & QA & IO
    TR -->|ExecutionBackend protocol| PL & DD
    IO --> PL & PA
    SQL --> DD
```

The CLI, API and dashboard are thin adapters over the core packages. The core depends
only on protocols (`DatasetReader`, `DatasetWriter`, `ExecutionBackend`). See
[ARCHITECTURE.md](ARCHITECTURE.md) for details.

## Benchmarks

`dataflow benchmark` generates a seeded synthetic shipments dataset and times seven
tasks in each engine: read CSV, read Parquet, filter + aggregate, join + aggregate,
sort, deduplicate and write Parquet. Each (engine, task) pair runs in a fresh process,
with one warm-up run and N measured runs. The results JSON records the hardware and
library versions. Results depend heavily on hardware, data shape and OS file cache,
so run the benchmark on your own machine. This repository publishes no numbers. See
[docs/benchmarks.md](docs/benchmarks.md) for the methodology.

## Documentation

- [Installation](docs/installation.md)
- [CLI reference](docs/cli.md)
- [Pipeline reference: operations and rules](docs/pipelines.md)
- [REST API reference](docs/api.md)
- [Benchmark methodology](docs/benchmarks.md)
- [Architecture](ARCHITECTURE.md) · [Roadmap](ROADMAP.md) · [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## Known limitations

- **Single node only.** Datasets must fit on one machine. Pipeline steps are
  materialized in memory between nodes. Streaming (`streaming: true` on sources) only
  reduces peak memory while reading.
- **Sequential execution.** Pipeline nodes run one at a time in topological order;
  independent branches do not run in parallel yet.
- **Expressions use SQL syntax.** `filter` and `derive` expressions are SQL. The
  Polars backend supports a smaller SQL function set than DuckDB, so an expression
  that works on one backend may fail on the other.
- **Row order on DuckDB.** Without an explicit `sort`, DuckDB output order is not
  guaranteed. `deduplicate` with `keep: first|last` needs `order_by` to be
  deterministic on DuckDB.
- **Encodings.** Non-UTF-8 CSV/JSON files are transcoded in memory, so lazy scanning
  is unavailable for them. zstd-compressed input must be UTF-8.
- **JSON (array) files** are loaded eagerly. Use JSONL for large data.
- **REST API has no authentication.** It binds to `127.0.0.1` by default; put it
  behind an authenticating proxy before exposing it. Run state lives in memory plus
  JSON files and is not shared across API processes.
- **Benchmarks** sample memory every 5 ms, so very short allocation spikes can be
  missed. CPU% is process CPU time divided by wall time.
- **Rust extensions** (optional milestone 8) are not implemented; the project is pure
  Python. See [ROADMAP.md](ROADMAP.md).
- **Python 3.13 in CI** currently fails (cause under investigation); Python 3.12 is the
  verified version.

## License

[MIT](LICENSE)
