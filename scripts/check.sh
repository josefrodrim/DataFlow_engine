#!/usr/bin/env bash
# Run the same checks as CI: format, lint, types, tests with coverage gate.
set -euo pipefail
uv run ruff format --check src tests dashboard
uv run ruff check src tests dashboard
uv run mypy
uv run pytest --cov --cov-fail-under=85 "$@"
