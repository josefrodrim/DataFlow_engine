# Pipeline reference

A pipeline is a YAML file validated by `dataflow.config.PipelineConfig`. For editor
autocompletion, add this line at the top of the file:

```yaml
# yaml-language-server: $schema=../../configs/pipeline.schema.json
```

To regenerate the schema, run `uv run python scripts/export_schema.py`.

## Top-level keys

| Key | Type | Description |
| --- | --- | --- |
| `name` | string (required) | Letters, digits, `_`, `-`, `.`. |
| `description` | string | Free text. |
| `version` | string/int | Your own version label. |
| `variables` | map | Values for `${name}` placeholders. CLI `--var` overrides them. |
| `settings` | map | See below. |
| `sources` | map (≥1) | Named input datasets. |
| `steps` | map | Named derived datasets. |
| `quality` | list | Rule sets evaluated against datasets. |
| `sinks` | map | Named outputs. |

Sources and steps share one namespace of dataset names (`[A-Za-z_][A-Za-z0-9_]*`).
Unknown keys are rejected.

### Variables

- `${name}` is replaced by the variable value. Run `dataflow run p.yaml --var name=value` to override.
- `${name:-default}` uses the default when the variable is undefined.
- `${env.NAME}` reads an environment variable (disabled in the REST API).
- `$${name}` produces the literal text `${name}`.

An undefined variable without a default is a configuration error.

### Settings

| Key | Default | Description |
| --- | --- | --- |
| `backend` | `polars` | `polars` or `duckdb`. A step can override it with its own `backend:`. |
| `retries` | `0` | Extra attempts per node (0–10). Failed quality checks are never retried. |
| `retry_delay_seconds` | `0` | Delay before the first retry. |
| `retry_backoff` | `2.0` | Multiplier applied to the delay after each retry. |
| `fail_fast` | `true` | Stop at the first failure. With `false`, independent branches keep running and only downstream nodes are skipped. |

Relative paths resolve against the directory of the pipeline file.

## Sources

```yaml
sources:
  inventory:
    path: data/inventory.csv        # file or (partitioned) directory
    format: csv                     # optional; inferred from the extension
    streaming: false                # read with the Polars streaming engine
    options:
      delimiter: ","
      encoding: utf-8               # validated before reading
      has_header: true
      quote_char: '"'
      skip_rows: 0
      null_values: ["NA", ""]
      infer_schema_length: 10000    # null = scan the whole file
      schema_overrides: {sku: string, quantity: int64}
      ignore_errors: false
      validate_encoding: true
      try_parse_dates: false
```

Supported dtype names: `int8 int16 int32 int64 uint8 uint16 uint32 uint64 float32
float64 string bool date datetime`. Accepted aliases: `int`, `integer`, `bigint`,
`float`, `double`, `str`, `utf8`, `varchar`, `text`, `boolean`, `timestamp`.

## Steps

A step either applies operations to one `input`:

```yaml
steps:
  clean:
    input: inventory
    backend: duckdb        # optional per-step override
    operations: [...]
```

or runs a SQL query over named `inputs`:

```yaml
steps:
  summary:
    sql: SELECT region, COUNT(*) AS n FROM enriched GROUP BY region
    inputs: [enriched]
```

### Operations

Operations run in order. Expressions use SQL syntax.

| `op` | Fields | Notes |
| --- | --- | --- |
| `filter` | `expr` | Keeps rows where the boolean SQL expression is true, e.g. `"qty > 0 AND status = 'ok'"`. |
| `select` | `columns` | Keeps and reorders columns. |
| `drop` | `columns` | Removes columns. Every listed column must exist. |
| `rename` | `mapping` | `{old: new}`. |
| `sort` | `by`, `descending` (bool or list), `nulls_last` (default true) | |
| `deduplicate` | `subset`, `keep` (`first`/`last`/`any`), `order_by` | On DuckDB, `first`/`last` need `order_by` to be deterministic. |
| `derive` | `columns: {name: expr}` | Adds or replaces columns. Every expression sees the input columns. |
| `cast` | `columns: {name: dtype}`, `strict` (default true) | Non-strict casts turn invalid values into null. |
| `fill_null` | `values: {col: value}` **or** `strategy` (`mean`/`min`/`max`/`zero`) + `columns` | |
| `drop_nulls` | `columns` (optional) | Without `columns`, a null in any column drops the row. |
| `join` | `right`, `on` **or** `left_on`+`right_on`, `how`, `suffix` | `how`: `inner`, `left`, `right`, `full`, `semi`, `anti`, `cross`. Key columns are coalesced into the left key names. Clashing right-side columns get `suffix` (default `_right`). |
| `aggregate` | `group_by`, `aggregations: [{column, func, alias}]` | `func`: `sum mean min max count n_unique median std first last`. Use `column: "*"` with `count` to count rows. The default output name is `<column>_<func>`. |
| `limit` | `n` | Keeps the first `n` rows (after any `sort`). |
| `sql` | `query`, `tables` | The current dataset is `self`. Other datasets must be listed in `tables`. |

## Quality

```yaml
quality:
  - dataset: enriched
    on_failure: fail      # fail (default): node fails and blocks sinks of this dataset
                          # warn: report only
    rules:
      - type: not_null
        columns: [sku]
        severity: error   # error (default) or warning
        name: sku present # optional display name
```

| `type` | Fields | Fails when |
| --- | --- | --- |
| `schema` | `columns: {name: dtype \| any}`, `allow_extra` (default true) | A column is missing, has a different dtype, or is unexpected (with `allow_extra: false`). |
| `not_null` | `columns`, `max_null_ratio` (default 0) | The null ratio of any listed column exceeds the limit. |
| `unique` | `columns` | A non-null key value appears more than once. |
| `no_duplicates` | `subset` (optional) | Two rows are identical over `subset` (default: all columns). |
| `range` | `column`, `min`, `max`, `inclusive` | A non-null value is outside the bounds. |
| `regex` | `column`, `pattern` | A non-null value does not fully match the pattern. |
| `allowed_values` | `column`, `values` | A non-null value is not in the list. |
| `referential` | `column`, `reference`, `reference_column` | A non-null value has no match. `reference` is a pipeline dataset name or a file path. |
| `row_count` | `min`, `max` | The row count is out of bounds. |

Every report lists the failed rows, the failure ratio and up to 5 sample values for
each rule. It also includes a summary: `passed`, `errors`, `warnings` and `score`
(the share of rules that passed). A report passes when no `error`-severity rule fails.

## Sinks

```yaml
sinks:
  enriched:
    input: enriched_inventory
    path: output/enriched           # directory when partitioned
    format: parquet                 # optional; inferred from the extension
    options:
      compression: zstd             # parquet: zstd snappy gzip lz4 brotli uncompressed
                                    # csv/jsonl: uncompressed gzip zstd; json: uncompressed gzip
      partition_by: [region]        # Hive layout: region=north/part-00000.parquet
      delimiter: ","                # csv
      include_header: true          # csv
      overwrite: true
      row_group_size: null          # parquet
```

## Run summaries

`dataflow run` saves each run summary to `.dataflow/runs/<run_id>.json`. A summary
contains the status, per-node status, rows, duration and attempts, rows read and
written, throughput (rows read per second of wall time), peak RSS (Unix only), CPU
seconds, quality reports and output files. The dashboard reads these files.

## Examples

- [`examples/pipelines/inventory_etl.yaml`](../examples/pipelines/inventory_etl.yaml):
  cleaning, a join, a SQL step, blocking and warning quality checks, and partitioned
  Parquet plus CSV sinks.
- [`examples/pipelines/shipments_duckdb.yaml`](../examples/pipelines/shipments_duckdb.yaml):
  the DuckDB backend, date arithmetic and grouped statistics with JSON output.
