"""Templates written by ``dataflow init``."""

from __future__ import annotations

from pathlib import Path

PIPELINE_TEMPLATE = """\
# Starter pipeline created by `dataflow init`.
# Generate sample data:  dataflow generate --rows 10000 --output data
# Validate:              dataflow validate pipelines/example.yaml
# Run:                   dataflow run pipelines/example.yaml
name: example
description: Starter inventory pipeline.

variables:
  data_dir: ../data
  output_dir: ../output

settings:
  backend: polars
  retries: 1
  retry_delay_seconds: 0.5

sources:
  inventory:
    path: ${data_dir}/inventory.parquet
  warehouses:
    path: ${data_dir}/warehouses.parquet

steps:
  clean_inventory:
    input: inventory
    operations:
      - op: drop_nulls
        columns: [sku, quantity]
      - op: filter
        expr: "quantity >= 0"
      - op: derive
        columns:
          stock_value: "quantity * unit_cost"
  stock_by_region:
    input: clean_inventory
    operations:
      - op: join
        right: warehouses
        on: warehouse_id
      - op: aggregate
        group_by: [region]
        aggregations:
          - {column: quantity, func: sum, alias: units}
          - {column: stock_value, func: sum, alias: stock_value}
      - op: sort
        by: [region]

quality:
  - dataset: clean_inventory
    rules:
      - type: not_null
        columns: [sku, warehouse_id]
      - type: range
        column: quantity
        min: 0

sinks:
  stock_by_region:
    input: stock_by_region
    path: ${output_dir}/stock_by_region.csv
"""

RULES_TEMPLATE = """\
# Rules for `dataflow quality data/inventory.parquet --rules quality/rules.yaml`
rules:
  - type: not_null
    columns: [sku, warehouse_id]
  - type: unique
    columns: [record_id]
  - type: range
    column: quantity
    min: 0
  - type: regex
    column: sku
    pattern: "SKU-[0-9]{6}"
"""

GITIGNORE_TEMPLATE = """\
output/
.dataflow/
"""


def scaffold_project(directory: Path, *, force: bool = False) -> list[Path]:
    """Create the starter layout. Existing files are kept unless ``force`` is set."""
    files = {
        directory / "pipelines" / "example.yaml": PIPELINE_TEMPLATE,
        directory / "quality" / "rules.yaml": RULES_TEMPLATE,
        directory / ".gitignore": GITIGNORE_TEMPLATE,
    }
    for sub in ("data", "output", ".dataflow/runs"):
        (directory / sub).mkdir(parents=True, exist_ok=True)
    created: list[Path] = []
    for path, content in files.items():
        if path.exists() and not force:
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        created.append(path)
    return created
