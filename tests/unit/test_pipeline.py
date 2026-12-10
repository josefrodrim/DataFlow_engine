from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest
import yaml

from dataflow.config import load_pipeline, load_yaml, parse_pipeline
from dataflow.exceptions import (
    ConfigError,
    DataFlowError,
    PipelineValidationError,
    StepExecutionError,
)
from dataflow.pipeline import (
    NodeStatus,
    PipelineRunner,
    RunStatus,
    RunStore,
    build_plan,
    run_pipeline,
)
from dataflow.workspace import Workspace


def base_config(**overrides: Any) -> dict[str, Any]:
    config: dict[str, Any] = {
        "name": "test_pipeline",
        "sources": {
            "inventory": {"path": "data/inventory.csv"},
            "warehouses": {"path": "data/warehouses.parquet"},
        },
        "steps": {
            "clean": {
                "input": "inventory",
                "operations": [
                    {"op": "drop_nulls", "columns": ["sku", "quantity"]},
                    {"op": "filter", "expr": "quantity >= 0"},
                ],
            },
            "enriched": {
                "input": "clean",
                "operations": [{"op": "join", "right": "warehouses", "on": "warehouse_id"}],
            },
            "by_region": {
                "sql": "SELECT region, SUM(quantity) AS units FROM enriched GROUP BY region",
                "inputs": ["enriched"],
            },
        },
        "quality": [
            {
                "dataset": "enriched",
                "rules": [{"type": "not_null", "columns": ["region"]}],
            }
        ],
        "sinks": {"out": {"input": "by_region", "path": "out/by_region.parquet"}},
    }
    config.update(overrides)
    return config


class TestConfig:
    def test_valid(self) -> None:
        config = parse_pipeline(base_config(version=2))
        assert config.version == "2"
        assert config.steps["enriched"].dependencies() == {"clean", "warehouses"}
        assert config.dataset_names == {"inventory", "warehouses", "clean", "enriched", "by_region"}

    @pytest.mark.parametrize(
        ("mutation", "message"),
        [
            ({"steps": {"x": {"input": "missing"}}}, "unknown dataset 'missing'"),
            ({"steps": {"inventory": {"input": "warehouses"}}}, "both sources and steps"),
            ({"steps": {"x": {"input": "x"}}}, "references itself"),
            ({"sinks": {"s": {"input": "nope", "path": "a.csv"}}}, "sink 's'"),
            (
                {"quality": [{"dataset": "nope", "rules": [{"type": "row_count", "min": 1}]}]},
                "quality[0]",
            ),
            ({"steps": {"bad-name": {"input": "inventory"}}}, "invalid step name"),
            ({"steps": {"x": {"sql": "SELECT 1"}}}, "must list the datasets"),
            (
                {
                    "steps": {
                        "x": {"sql": "SELECT 1", "input": "inventory", "inputs": ["inventory"]}
                    }
                },
                "cannot also",
            ),
            ({"steps": {"x": {}}}, "requires either"),
            (
                {"steps": {"x": {"input": "inventory", "inputs": ["warehouses"]}}},
                "only valid for SQL",
            ),
            ({"sources": {}}, "sources"),
            ({"settings": {"retries": 99}}, "retries"),
            ({"unknown_section": 1}, "unknown_section"),
        ],
    )
    def test_invalid(self, mutation: dict[str, Any], message: str) -> None:
        with pytest.raises(ConfigError) as info:
            parse_pipeline(base_config(**mutation))
        assert message in info.value.message

    def test_variables(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DF_TEST_DIR", "envdir")
        data = base_config(
            variables={"dir": "data", "ext": "csv"},
            sources={
                "inventory": {"path": "${dir}/inventory.${ext}"},
                "warehouses": {"path": "${env.DF_TEST_DIR}/w.parquet"},
            },
            description="cost is $${not_a_var} ${missing:-fallback}",
        )
        config = parse_pipeline(data, {"ext": "parquet"})
        assert config.sources["inventory"].path == "data/inventory.parquet"
        assert config.sources["warehouses"].path == "envdir/w.parquet"
        assert config.description == "cost is ${not_a_var} fallback"
        assert config.variables["ext"] == "parquet"

    def test_undefined_variable(self) -> None:
        with pytest.raises(ConfigError, match="Undefined variable"):
            parse_pipeline(base_config(description="${nope}"))
        with pytest.raises(ConfigError, match="mapping"):
            parse_pipeline(base_config(variables=["a"]))

    def test_load_yaml(self, tmp_path: Path) -> None:
        path = tmp_path / "p.yaml"
        path.write_text(
            yaml.safe_dump(base_config()).replace("on: warehouse_id", "on: warehouse_id")
        )
        assert load_pipeline(path).name == "test_pipeline"
        raw = tmp_path / "raw.yaml"
        raw.write_text("steps:\n  - op: join\n    on: id\n    off: 1\n")
        assert load_yaml(raw)["steps"][0]["on"] == "id"
        assert load_yaml(raw)["steps"][0]["off"] == 1
        with pytest.raises(ConfigError, match="not found"):
            load_yaml(tmp_path / "missing.yaml")
        bad = tmp_path / "bad.yaml"
        bad.write_text("a: [1, 2")
        with pytest.raises(ConfigError, match="Invalid YAML"):
            load_yaml(bad)
        scalar = tmp_path / "scalar.yaml"
        scalar.write_text("- 1\n")
        with pytest.raises(ConfigError, match="mapping"):
            load_yaml(scalar)
        binary = tmp_path / "bin.yaml"
        binary.write_bytes(b"\xff\xfe\x00")
        with pytest.raises(ConfigError, match="UTF-8"):
            load_yaml(binary)


class TestPlan:
    def test_order(self) -> None:
        plan = build_plan(parse_pipeline(base_config()))
        order = plan.order
        assert order.index("source:inventory") < order.index("step:clean")
        assert order.index("step:enriched") < order.index("quality:enriched_0")
        assert order.index("step:by_region") < order.index("sink:out")
        assert plan.dependents("step:clean") == {
            "step:enriched",
            "step:by_region",
            "quality:enriched_0",
            "sink:out",
        }

    def test_blocking_quality(self) -> None:
        config = parse_pipeline(base_config(sinks={"raw": {"input": "enriched", "path": "x.csv"}}))
        plan = build_plan(config)
        assert "quality:enriched_0" in plan.dependencies["sink:raw"]

    def test_cycle(self) -> None:
        config = parse_pipeline(
            base_config(
                steps={"a": {"input": "b"}, "b": {"input": "a"}},
                quality=[],
                sinks={},
            )
        )
        with pytest.raises(PipelineValidationError, match="cycle"):
            build_plan(config)


class TestRunner:
    @pytest.mark.parametrize("backend", ["polars", "duckdb"])
    def test_success(self, data_dir: Path, backend: str) -> None:
        events: list[str] = []
        config = parse_pipeline(base_config())
        runner = PipelineRunner(
            config,
            base_dir=data_dir.parent,
            backend=backend,
            on_update=lambda s: events.append(s.status.value),
        )
        summary = runner.run()
        assert summary.status is RunStatus.SUCCESS, summary.error
        assert summary.backend == backend
        assert summary.rows_read == 10
        assert summary.rows_written == 2
        assert summary.quality[0]["summary"]["passed"] is True
        assert summary.node("step:clean").rows == 3
        assert summary.node("step:enriched").details["backend"] == backend
        assert summary.counts == {"success": len(summary.nodes)}
        assert events[0] == "running"
        assert events[-1] == "success"
        out = pl.read_parquet(data_dir.parent / "out" / "by_region.parquet")
        assert dict(
            zip(out.sort("region")["region"], out.sort("region")["units"], strict=True)
        ) == {
            "north": 17,
            "south": 5,
        }
        assert runner.dataset("by_region").height == 2
        with pytest.raises(StepExecutionError):
            runner.dataset("nope")
        with pytest.raises(KeyError):
            summary.node("nope")

    def test_quality_failure_blocks_sink(self, data_dir: Path) -> None:
        config = parse_pipeline(
            base_config(
                quality=[{"dataset": "by_region", "rules": [{"type": "row_count", "min": 100}]}]
            )
        )
        summary = run_pipeline(config, base_dir=data_dir.parent)
        assert summary.status is RunStatus.FAILED
        quality = summary.node("quality:by_region_0")
        assert quality.status is NodeStatus.FAILED
        assert quality.attempts == 1  # quality failures are not retried
        assert summary.node("sink:out").status is NodeStatus.SKIPPED
        assert not (data_dir.parent / "out").exists()

    def test_quality_warn(self, data_dir: Path) -> None:
        config = parse_pipeline(
            base_config(
                quality=[
                    {
                        "dataset": "inventory",
                        "on_failure": "warn",
                        "rules": [{"type": "not_null", "columns": ["sku"]}],
                    },
                    {
                        "dataset": "clean",
                        "rules": [{"type": "row_count", "max": 1, "severity": "warning"}],
                    },
                ]
            )
        )
        summary = run_pipeline(config, base_dir=data_dir.parent)
        assert summary.status is RunStatus.SUCCESS
        assert summary.node("quality:inventory_0").status is NodeStatus.WARNING
        assert summary.node("quality:clean_1").status is NodeStatus.WARNING

    def test_retries(self, data_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        import dataflow.pipeline.runner as runner_module

        calls = {"n": 0}
        original = runner_module.read_dataset

        def flaky(*args: Any, **kwargs: Any) -> pl.DataFrame:
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("transient")
            return original(*args, **kwargs)

        monkeypatch.setattr(runner_module, "read_dataset", flaky)
        delays: list[float] = []
        config = parse_pipeline(
            base_config(settings={"retries": 2, "retry_delay_seconds": 0.5, "retry_backoff": 3})
        )
        summary = PipelineRunner(config, base_dir=data_dir.parent, sleep=delays.append).run()
        assert summary.status is RunStatus.SUCCESS
        assert summary.node("source:inventory").attempts == 2
        assert delays == [0.5]

    def test_retries_exhausted(self, data_dir: Path) -> None:
        delays: list[float] = []
        config = parse_pipeline(
            base_config(
                sources={
                    "inventory": {"path": "data/missing.csv"},
                    "warehouses": {"path": "data/warehouses.parquet"},
                },
                settings={"retries": 2, "retry_delay_seconds": 1, "retry_backoff": 2},
            )
        )
        summary = PipelineRunner(config, base_dir=data_dir.parent, sleep=delays.append).run()
        assert summary.status is RunStatus.FAILED
        failed = summary.node("source:inventory")
        assert failed.attempts == 3
        assert delays == [1, 2]
        assert "not found" in (failed.error or "")
        assert summary.error and summary.error.startswith("source:inventory")
        skipped = [n for n in summary.nodes if n.status is NodeStatus.SKIPPED]
        assert skipped and all(n.error for n in skipped)

    def test_continue_on_failure(self, data_dir: Path) -> None:
        config = parse_pipeline(
            base_config(
                settings={"fail_fast": False},
                steps={
                    "broken": {
                        "input": "inventory",
                        "operations": [{"op": "select", "columns": ["nope"]}],
                    },
                    "ok": {"input": "warehouses", "operations": [{"op": "limit", "n": 1}]},
                },
                quality=[],
                sinks={
                    "a": {"input": "broken", "path": "out/a.csv"},
                    "b": {"input": "ok", "path": "out/b.csv"},
                },
            )
        )
        summary = run_pipeline(config, base_dir=data_dir.parent)
        assert summary.status is RunStatus.FAILED
        assert summary.node("step:broken").status is NodeStatus.FAILED
        assert summary.node("sink:a").status is NodeStatus.SKIPPED
        assert summary.node("sink:b").status is NodeStatus.SUCCESS
        assert (data_dir.parent / "out" / "b.csv").exists()

    def test_workspace_enforced(self, data_dir: Path, tmp_path: Path) -> None:
        workspace = Workspace(data_dir.parent)
        config = parse_pipeline(
            base_config(sinks={"out": {"input": "by_region", "path": "../../escape.csv"}})
        )
        summary = run_pipeline(config, workspace=workspace)
        assert summary.status is RunStatus.FAILED
        assert "escapes" in (summary.node("sink:out").error or "")

    def test_absolute_paths_and_reference_file(self, data_dir: Path) -> None:
        config = parse_pipeline(
            base_config(
                sources={"inventory": {"path": str(data_dir / "inventory.csv")}},
                steps={},
                quality=[
                    {
                        "dataset": "inventory",
                        "on_failure": "warn",
                        "rules": [
                            {
                                "type": "referential",
                                "column": "warehouse_id",
                                "reference": "data/warehouses.parquet",
                                "reference_column": "warehouse_id",
                            }
                        ],
                    }
                ],
                sinks={},
            )
        )
        summary = run_pipeline(config, base_dir=data_dir.parent)
        assert summary.status is RunStatus.SUCCESS
        assert summary.quality[0]["results"][0]["sample"] == ["WH-09"]

    def test_step_backend_override(self, data_dir: Path) -> None:
        data = base_config()
        data["steps"]["clean"]["backend"] = "duckdb"
        summary = run_pipeline(parse_pipeline(data), base_dir=data_dir.parent)
        assert summary.node("step:clean").details["backend"] == "duckdb"
        assert summary.node("step:enriched").details["backend"] == "polars"


class TestRunStore:
    def test_roundtrip(self, tmp_path: Path, data_dir: Path) -> None:
        store = RunStore(tmp_path / "runs")
        assert store.list() == []
        summary = run_pipeline(parse_pipeline(base_config()), base_dir=data_dir.parent)
        path = store.save(summary)
        assert path.exists()
        loaded = store.load(summary.run_id)
        assert loaded is not None and loaded.run_id == summary.run_id
        assert store.load("unknown") is None
        (tmp_path / "runs" / "corrupt.json").write_text("{")
        second = summary.model_copy(update={"run_id": "second"})
        store.save(second)
        assert {r.run_id for r in store.list()} == {summary.run_id, "second"}
        assert len(store.list(limit=1)) == 1
        with pytest.raises(DataFlowError):
            store.load("../etc/passwd")
