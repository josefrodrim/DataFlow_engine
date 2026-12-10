# REST API reference

Start the server:

```bash
uv run dataflow serve --workspace ./my-project --port 8000
```

Interactive OpenAPI docs are served at `http://127.0.0.1:8000/docs`.

## Security model

- **Workspace confinement:** every `path`, `pipeline`, `tables` and `references`
  value is resolved inside the workspace. Paths that escape it (`..`, absolute paths
  outside it, symlinks pointing outside) get `403`.
- **SQL sandbox:** `/query` loads the requested tables into memory through the
  workspace-checked readers. It then disables DuckDB external access and locks the
  configuration, so SQL such as `read_csv('/etc/passwd')` fails.
- **No environment leakage:** `${env.NAME}` interpolation is disabled for pipelines
  started through the API.
- **Validation:** request bodies reject unknown fields and enforce size limits.
- **No authentication.** The server binds to localhost by default. Do not expose it
  publicly without an authenticating reverse proxy.

Errors use this format: `{"error": "<ExceptionClass>", "message": "...", "details": {...}}`.
`WorkspaceAccessError` returns 403 (404 when the path does not exist). Configuration
or format errors return 422. Other framework errors return 400. Request validation
errors return FastAPI's standard 422 body.

## Endpoints

### `GET /health`
`{"status": "ok", "version": "0.1.0"}`

### `GET /datasets`
Lists supported data files in the workspace (up to 1000), skipping hidden folders and
`.dataflow/`.

```json
[{"path": "data/inventory.parquet", "format": "parquet", "size_bytes": 1830042}]
```

### `GET /datasets/metadata?path=data/inventory.parquet[&format=parquet]`
Returns the schema, the row count (computed lazily), the column count and the size.

```json
{"path": "data/inventory.parquet", "format": "parquet", "size_bytes": 1830042,
 "rows": 100000, "columns": 8, "schema": {"record_id": "int64", "sku": "string"}}
```

### `POST /datasets/profile`
Body: `{"path": "data/inventory.parquet", "format": null, "bins": 10}`. Returns a
`DatasetProfile` (see `dataflow.profiling`).

### `POST /datasets/quality`
```json
{
  "path": "data/inventory.parquet",
  "rules": [
    {"type": "range", "column": "quantity", "min": 0},
    {"type": "referential", "column": "warehouse_id", "reference": "wh",
     "reference_column": "warehouse_id"}
  ],
  "references": {"wh": "data/warehouses.parquet"}
}
```
When `rules` is omitted, baseline checks run. The response is a quality report with
`results` and `summary`.

### `POST /query`
```json
{"sql": "SELECT status, COUNT(*) AS n FROM inv GROUP BY 1",
 "tables": {"inv": "data/inventory.parquet"}, "limit": 1000}
```
Response: `{"columns": [...], "rows": [{...}], "row_count": 4, "truncated": false}`.
`limit` ranges from 1 to 100000. Temporal values are returned as ISO-8601 strings.

### `POST /pipelines/validate`
Body: `{"pipeline": "pipelines/etl.yaml", "variables": {"data_dir": "../data"}}`.
Returns `{"valid": true, "name", "backend", "order": [...], "dependencies": {...}}`.

### `POST /pipelines/run` → `202 Accepted`
Body: `{"pipeline": "pipelines/etl.yaml", "variables": {}, "backend": "duckdb"}`.
The run is executed on a background thread pool (2 concurrent runs by default).

```json
{"run_id": "20261210T101500-1a2b3c4d", "status": "pending", "status_url": "/runs/20261210T101500-1a2b3c4d"}
```

### `GET /runs?limit=50`
Runs newest first (live runs and runs persisted under `.dataflow/runs/`).

### `GET /runs/{run_id}`
The full `RunSummary`, updated live while the run executes: `status`
(`pending|running|success|failed`), `nodes[]` with per-node status, rows, duration,
attempts and errors, plus `quality`, `rows_read`, `rows_written`,
`throughput_rows_per_second`, `peak_memory_bytes` and `outputs`.

## Example session

```bash
curl -s localhost:8000/datasets/metadata?path=data/inventory.parquet
RUN=$(curl -s -X POST localhost:8000/pipelines/run \
  -H 'content-type: application/json' \
  -d '{"pipeline": "pipelines/example.yaml"}' | python -c 'import sys,json;print(json.load(sys.stdin)["run_id"])')
curl -s localhost:8000/runs/$RUN
```
