# benchmarks

Reproducible Pandas vs Polars vs DuckDB comparison on synthetic logistics data.

```bash
uv sync --extra benchmark
uv run python benchmarks/run_benchmarks.py --rows 1000000 --repeat 5
# equivalent: uv run dataflow benchmark --rows 1000000 --repeat 5
```

- Input files are cached in `benchmarks/.cache/` (git-ignored).
- Result JSON files are written to `benchmarks/results/` (git-ignored). Each file
  records the environment (CPU count, platform, library versions).

The methodology is described in [docs/benchmarks.md](../docs/benchmarks.md). This
repository contains no published benchmark numbers on purpose: measure on your own
hardware.
