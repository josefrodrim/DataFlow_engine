# configs

- `pipeline.schema.json`: JSON Schema for pipeline YAML files, generated from
  `dataflow.config.PipelineConfig` by `uv run python scripts/export_schema.py`. Point
  your editor at it for validation and autocompletion:

  ```yaml
  # yaml-language-server: $schema=../../configs/pipeline.schema.json
  ```

- `quality_baseline.yaml`: a general-purpose rule set to use with
  `dataflow quality <dataset> --rules configs/quality_baseline.yaml`.
