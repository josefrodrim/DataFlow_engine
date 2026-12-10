"""Guards that repository artifacts (examples, configs, docs snippets) stay valid."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from dataflow.config import PipelineConfig, load_pipeline, load_yaml, parse_pipeline
from dataflow.pipeline import build_plan
from dataflow.quality import parse_rules

REPO = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("path", sorted((REPO / "examples" / "pipelines").glob("*.yaml")))
def test_example_pipelines_validate(path: Path) -> None:
    build_plan(load_pipeline(path))


@pytest.mark.parametrize(
    "path",
    [
        REPO / "examples" / "quality" / "inventory_rules.yaml",
        REPO / "configs" / "quality_baseline.yaml",
    ],
)
def test_rule_files_validate(path: Path) -> None:
    assert parse_rules(load_yaml(path)["rules"])


def test_json_schema_is_current() -> None:
    stored = json.loads((REPO / "configs" / "pipeline.schema.json").read_text())
    expected = PipelineConfig.model_json_schema()
    expected["title"] = "DataFlow Engine pipeline"
    assert stored == expected, "run: uv run python scripts/export_schema.py"


def test_readme_pipeline_snippet_validates() -> None:
    readme = (REPO / "README.md").read_text()
    snippets = re.findall(r"```yaml\n(.*?)```", readme, flags=re.S)
    pipelines = [yaml.safe_load(s) for s in snippets if s.startswith("name:")]
    assert pipelines
    for data in pipelines:
        build_plan(parse_pipeline(data))
