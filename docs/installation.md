# Installation

## Requirements

- Python 3.12 or newer (verified in CI on 3.12 for Linux, macOS and Windows; 3.13 passes
  locally on macOS but currently fails in CI)
- macOS, Linux or Windows
- Optional: Docker

## With uv (recommended)

```bash
git clone https://github.com/josefrodrim/DataFlow_engine.git
cd DataFlow_engine
uv sync --all-extras        # installs every extra plus the dev tools from uv.lock
uv run dataflow --version
```

For only the core package: `uv sync --no-dev`. To add an extra: `uv sync --extra api`.

## With pip

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[all]"       # or a subset: .[api], .[dashboard], .[benchmark]
```

| Extra | Adds | Needed for |
| --- | --- | --- |
| *(core)* | polars, duckdb, pyarrow, pydantic, typer, rich, pyyaml, numpy | CLI, pipelines, quality, profiling, SQL, generator |
| `api` | fastapi, uvicorn | `dataflow serve` |
| `dashboard` | streamlit, plotly | `streamlit run dashboard/app.py` |
| `benchmark` | pandas, psutil | `dataflow benchmark` |

## Docker

```bash
docker build -t dataflow-engine .
docker run --rm -v "$PWD:/workspace" dataflow-engine generate --rows 10000
docker run --rm -v "$PWD:/workspace" dataflow-engine run pipelines/example.yaml
docker run --rm -p 8000:8000 -v "$PWD:/workspace" dataflow-engine \
    serve --workspace /workspace --host 0.0.0.0
docker run --rm -p 8501:8501 -v "$PWD:/workspace" --entrypoint streamlit dataflow-engine \
    run /app/dashboard/app.py --server.address 0.0.0.0 -- --workspace /workspace
```

The container runs as an unprivileged user (uid 1000). Binding the API to `0.0.0.0`
inside a container is required to reach it from the host. Do not publish that port
to an untrusted network, because the API has no authentication.

## Development setup

```bash
uv sync --all-extras
uv run pre-commit install
./scripts/check.sh          # ruff format/lint, mypy --strict, pytest with an 85% coverage gate
```
