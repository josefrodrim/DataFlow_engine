# CLI reference

```
dataflow [--log-level LEVEL] [--log-format text|json] [--version] COMMAND [ARGS]
```

| Global option | Env var | Default |
| --- | --- | --- |
| `--log-level` | `DATAFLOW_LOG_LEVEL` | `WARNING` (use `INFO` to see per-node events) |
| `--log-format` | `DATAFLOW_LOG_FORMAT` | `text` (`json` prints one JSON object per line to stderr) |

**Exit codes:** `0` success · `1` pipeline run failed or a quality check failed · `2`
invalid usage, configuration or input.

Run `dataflow COMMAND --help` for the full option list of any command.

## `dataflow init [DIRECTORY]`

Creates `pipelines/example.yaml`, `quality/rules.yaml`, `data/`, `output/`,
`.dataflow/runs/` and `.gitignore`. Existing files are kept unless you pass `--force`.

```bash
dataflow init my-project --sample-rows 10000   # also generate sample data
```

## `dataflow validate PIPELINE [--var KEY=VALUE ...]`

Validates the schema, the references and the absence of cycles, then prints the
execution plan.

## `dataflow run PIPELINE`

| Option | Description |
| --- | --- |
| `--var/-v KEY=VALUE` | Override a pipeline variable (repeatable). |
| `--backend polars\|duckdb` | Override `settings.backend`. |
| `--runs-dir PATH` | Where run summaries are stored (default `.dataflow/runs`). |
| `--summary-json PATH` | Also write the summary to this path. |

```bash
dataflow run examples/pipelines/inventory_etl.yaml --var data_dir=/data/inv --backend duckdb
dataflow --log-level INFO --log-format json run pipeline.yaml 2> run.log
```

## `dataflow profile DATASET`

Options: `--format/-f`, `--delimiter`, `--encoding`, `--bins` (1–200, default 10),
`--output/-o profile.json`.

## `dataflow quality DATASET`

| Option | Description |
| --- | --- |
| `--rules/-r rules.yaml` | YAML file with a top-level `rules:` list (see [pipelines.md](pipelines.md#quality)). Without it, baseline warning checks run: nulls per column and duplicate rows. |
| `--reference NAME=PATH` | Dataset for `referential` rules. Without it, `reference` is treated as a path. |
| `--output/-o report.json` | Write the JSON report. |

Exits with `1` when any `error`-severity rule fails.

## `dataflow schema DATASET`

Prints the inferred column types without loading all rows.

## `dataflow query SQL`

Runs DuckDB SQL over local files.

| Option | Description |
| --- | --- |
| `--table/-t NAME=PATH` | Register a file or partitioned directory as a table (repeatable). |
| `--dir/-d DIR` | Register every data file in `DIR` under its file-name stem. |
| `--limit N` | Return at most N rows. |
| `--output/-o FILE` | Save the result; the format comes from the extension. |
| `--explain` | Print the query plan instead of running the query. |

When you pass neither `--table` nor `--dir` and `./data` exists, the files in it are
registered automatically.

```bash
dataflow query "SELECT COUNT(*) FROM dataset" --table dataset=data/inventory.parquet
dataflow query "SELECT w.region, SUM(i.quantity) FROM inventory i JOIN warehouses w USING (warehouse_id) GROUP BY 1" --dir data -o out.csv
```

## `dataflow generate`

| Option | Default | Description |
| --- | --- | --- |
| `--rows` | 100000 | Rows for inventory and shipments. Product and warehouse dimensions scale with it. |
| `--output/-o` | `data` | Output directory. |
| `--seed` | 42 | The same seed always produces identical data. |
| `--format/-f` | `parquet` | `csv`, `json`, `jsonl`, `parquet`. |
| `--dirty-ratio` | 0 | Fraction (0–0.5) of rows that get injected defects: nulls, negative quantities, malformed SKUs, unknown warehouses, duplicates. |
| `--kind` | all | `products`, `warehouses`, `inventory`, `shipments` (repeatable). |

## `dataflow benchmark`

| Option | Default | Description |
| --- | --- | --- |
| `--rows` | 1000000 | Synthetic shipment rows (minimum 1000). |
| `--engine` | all | `pandas`, `polars`, `duckdb` (repeatable). |
| `--task` | all | `read_csv`, `read_parquet`, `filter_aggregate`, `join_aggregate`, `sort`, `deduplicate`, `write_parquet`. |
| `--repeat` | 3 | Measured runs per task. |
| `--warmup` | 1 | Unmeasured runs per task. |
| `--seed` | 42 | Dataset seed. |
| `--workdir` | `.dataflow/benchmarks` | Input cache and default results location. |
| `--output/-o` | `<workdir>/results-<id>.json` | Results file. |

Requires the `benchmark` extra.

## `dataflow serve`

Starts the REST API. Options: `--workspace` (default `.`), `--host` (default
`127.0.0.1`), `--port` (default 8000). Requires the `api` extra. See [api.md](api.md).
