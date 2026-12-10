# Benchmark methodology

`dataflow benchmark` (or `uv run python benchmarks/run_benchmarks.py`) compares
**Pandas**, **Polars** and **DuckDB** on common ETL operations. It covers
conventional data processing only.

## Dataset

The benchmark uses the synthetic `shipments` table from `dataflow.generate`: 11
columns of IDs, categorical codes, quantities, weights, costs and timestamps. The
`products` dimension is used for the join task. The data is fully determined by
`--rows` and `--seed`. Input files are cached in the work directory as
`shipments-<rows>-<seed>.{csv,parquet}`.

## Tasks

| Task | Work performed |
| --- | --- |
| `read_csv` | Load the CSV fully into memory, parsing timestamps. |
| `read_parquet` | Load the Parquet file fully into memory. |
| `filter_aggregate` | Keep `status = 'delivered'`, group by carrier and region, then compute the count, sum and mean. |
| `join_aggregate` | Inner-join shipments with products on `sku`, then sum `quantity * unit_cost` per category. |
| `sort` | Sort all rows by `freight_cost DESC, shipment_id`. |
| `deduplicate` | Distinct `(sku, origin_warehouse, destination_region)`. |
| `write_parquet` | Read the Parquet file and write it back with zstd compression. |

Each implementation returns the row count of its result, which forces full
materialization. `tests/unit/test_benchmark.py::test_engines_agree` checks that all
engines produce results of the same size for every task.

## Measurement

- Each (engine, task) pair runs in a **fresh spawned process**, so caches, thread
  pools and allocator state do not leak between engines.
- **Warm-up:** `--warmup` unmeasured runs (default 1) absorb lazy imports and
  first-touch costs.
- **Time:** `time.perf_counter()` around the task. The report gives the median,
  minimum, maximum and standard deviation of `--repeat` runs.
- **Throughput:** input rows divided by the median time.
- **Peak memory:** the highest RSS, sampled every 5 ms in a background thread, minus
  the RSS just before the run. Memory that an engine keeps from a previous repetition
  is not counted again.
- **CPU utilization:** (user + system CPU time) / wall time × 100. Values above 100%
  mean that the engine used several cores.

The results JSON records the Python version, the platform, the CPU count, total
memory and the version of each engine.

## Caveats

- Results depend on hardware, storage, OS page cache (input files are usually warm
  after the first run), library versions and data shape. Compare numbers only within
  one results file.
- Memory sampling can miss allocations shorter than about 5 ms.
- The Pandas tasks use the default NumPy-backed dtypes and the default Parquet engine
  (PyArrow). Other configurations can perform differently.
- This repository publishes no benchmark numbers. Run the benchmark on your own
  hardware and keep the generated JSON with any result you share.
