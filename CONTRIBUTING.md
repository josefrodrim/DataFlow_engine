# Contributing

Bug reports, documentation fixes and code contributions are welcome.

## Ground rules

- DataFlow Engine is a conventional data engineering tool. Do not contribute machine
  learning, AI model or LLM functionality.
- Use only synthetic, non-personal test data. Never commit real, confidential or
  regulated data.
- Contribute only code you have the right to license under MIT. Do not include code
  that belongs to an employer, a client or any other third party.
- Every new dependency must have an MIT-compatible open-source license.

## Development workflow

```bash
uv sync --all-extras
uv run pre-commit install
git checkout -b feature/my-change
# ...edit...
./scripts/check.sh            # format check, lint, mypy --strict, tests with coverage gate
```

Before you open a pull request:

1. Add tests. Unit tests go in `tests/unit`, cross-module and interface tests in
   `tests/integration`, and subprocess-level CLI flows in `tests/e2e`. Core-module
   coverage must stay at or above 85%.
2. Keep business logic out of `cli/`, `api/` and `dashboard/`. Those folders only
   adapt and render.
3. If you add or change a transformation, add a case to `PARITY_CASES` in
   `tests/unit/test_transform.py` so both backends stay consistent.
4. Update the docs (`docs/`, `README.md`) and add a line under *Unreleased* in
   `CHANGELOG.md`.

## Style

- Ruff formatting (line length 100) and lint rules as configured in `pyproject.toml`.
- Full type annotations; `mypy --strict` must pass.
- Raise subclasses of `dataflow.exceptions.DataFlowError` for expected failures.
- Use `dataflow.log.log_event` for structured log fields.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/), for example
`feat(quality): add freshness rule` or `fix(io): handle empty CSV partitions`.
