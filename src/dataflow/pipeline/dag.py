"""Build the execution graph of a pipeline and resolve its order."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from graphlib import CycleError, TopologicalSorter

from dataflow.config.models import PipelineConfig
from dataflow.exceptions import PipelineValidationError


class NodeKind(StrEnum):
    SOURCE = "source"
    STEP = "step"
    QUALITY = "quality"
    SINK = "sink"


@dataclass(frozen=True)
class Node:
    kind: NodeKind
    name: str
    index: int | None = None  # position in the ``quality`` list

    @property
    def id(self) -> str:
        return f"{self.kind.value}:{self.name}"


@dataclass
class ExecutionPlan:
    nodes: dict[str, Node]
    dependencies: dict[str, set[str]]
    order: list[str] = field(default_factory=list)

    def dependents(self, node_id: str) -> set[str]:
        """All nodes that (transitively) depend on ``node_id``."""
        result: set[str] = set()
        frontier = [node_id]
        while frontier:
            current = frontier.pop()
            for candidate, deps in self.dependencies.items():
                if current in deps and candidate not in result:
                    result.add(candidate)
                    frontier.append(candidate)
        return result


def _dataset_node(config: PipelineConfig, dataset: str) -> str:
    kind = NodeKind.SOURCE if dataset in config.sources else NodeKind.STEP
    return f"{kind.value}:{dataset}"


def build_plan(config: PipelineConfig) -> ExecutionPlan:
    """Create nodes and edges, then compute a deterministic topological order.

    Sinks depend on blocking (``on_failure: fail``) quality checks of their input, so
    data that fails validation is never exported.
    """
    nodes: dict[str, Node] = {}
    deps: dict[str, set[str]] = {}

    for name in config.sources:
        node = Node(NodeKind.SOURCE, name)
        nodes[node.id] = node
        deps[node.id] = set()
    for name, step in config.steps.items():
        node = Node(NodeKind.STEP, name)
        nodes[node.id] = node
        deps[node.id] = {_dataset_node(config, d) for d in step.dependencies()}
    blocking: dict[str, set[str]] = {}
    for index, check in enumerate(config.quality):
        node = Node(NodeKind.QUALITY, f"{check.dataset}_{index}", index)
        nodes[node.id] = node
        refs = {
            ref for rule in check.rules for ref in rule.references() if ref in config.dataset_names
        }
        deps[node.id] = {_dataset_node(config, d) for d in {check.dataset} | refs}
        if check.on_failure == "fail":
            blocking.setdefault(check.dataset, set()).add(node.id)
    for name, sink in config.sinks.items():
        node = Node(NodeKind.SINK, name)
        nodes[node.id] = node
        deps[node.id] = {_dataset_node(config, sink.input)} | blocking.get(sink.input, set())

    sorter: TopologicalSorter[str] = TopologicalSorter()
    for node_id in nodes:  # insertion order keeps the plan deterministic
        sorter.add(node_id, *sorted(deps[node_id]))
    try:
        order = list(sorter.static_order())
    except CycleError as exc:
        cycle = " -> ".join(exc.args[1]) if len(exc.args) > 1 else str(exc)
        raise PipelineValidationError(
            f"Pipeline contains a dependency cycle: {cycle}", details={"cycle": exc.args[1:]}
        ) from exc
    return ExecutionPlan(nodes=nodes, dependencies=deps, order=order)
