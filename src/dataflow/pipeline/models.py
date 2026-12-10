"""Execution result models (node results and run summaries)."""

from __future__ import annotations

import json
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class NodeStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    WARNING = "warning"
    FAILED = "failed"
    SKIPPED = "skipped"


class RunStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


class NodeResult(BaseModel):
    node_id: str
    kind: str
    name: str
    status: NodeStatus = NodeStatus.PENDING
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_seconds: float = 0.0
    attempts: int = 0
    rows: int | None = None
    columns: int | None = None
    error: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)


class RunSummary(BaseModel):
    run_id: str
    pipeline: str
    backend: str
    status: RunStatus = RunStatus.PENDING
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_seconds: float = 0.0
    rows_read: int = 0
    rows_written: int = 0
    throughput_rows_per_second: float = 0.0
    peak_memory_bytes: int | None = None
    cpu_seconds: float = 0.0
    nodes: list[NodeResult] = Field(default_factory=list)
    quality: list[dict[str, Any]] = Field(default_factory=list)
    outputs: list[str] = Field(default_factory=list)
    error: str | None = None

    def node(self, node_id: str) -> NodeResult:
        for node in self.nodes:
            if node.node_id == node_id:
                return node
        raise KeyError(node_id)

    @property
    def counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for node in self.nodes:
            counts[node.status.value] = counts.get(node.status.value, 0) + 1
        return counts

    def to_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)
