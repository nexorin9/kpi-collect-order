"""Validated intermediate representation for scheduling DAGs.

The worker deliberately keeps this model independent of any scheduler SDK.  A
DAG can therefore be loaded from a scrubbed JSON fixture, checked offline, and
only later translated by a scheduler adapter.  The three node fields listed in
``ADJUSTABLE_KEYS`` are the only fields a trial is allowed to mutate.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final


ADJUSTABLE_KEYS: Final = frozenset({"wait_seconds", "retry_edge", "skip_until"})


@dataclass(frozen=True, slots=True)
class DAGEdge:
    """A directed dependency edge from ``upstream`` to ``downstream``."""

    upstream: str
    downstream: str

    def __post_init__(self) -> None:
        if not self.upstream or not self.downstream:
            raise ValueError("DAG edge endpoints must be non-empty")


@dataclass(frozen=True, slots=True)
class DAGNode:
    """A scheduler node and its small, explicitly mutable configuration."""

    node_id: str
    depends_on: tuple[str, ...] = ()
    wait_seconds: float = 0.0
    retry_edge: tuple[str, str] | None = None
    skip_until: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict, compare=True)

    def __post_init__(self) -> None:
        if not self.node_id:
            raise ValueError("DAG node_id must be non-empty")
        if len(set(self.depends_on)) != len(self.depends_on):
            raise ValueError(f"node {self.node_id!r} has duplicate dependencies")
        if self.wait_seconds < 0:
            raise ValueError("wait_seconds must be non-negative")
        if self.retry_edge is not None:
            if (
                not isinstance(self.retry_edge, tuple)
                or len(self.retry_edge) != 2
                or not all(isinstance(item, str) and item for item in self.retry_edge)
            ):
                raise ValueError("retry_edge must be a pair of non-empty node ids")

    def adjustable_values(self) -> dict[str, object]:
        """Return only fields that candidate generation is allowed to change."""
        return {
            "wait_seconds": self.wait_seconds,
            "retry_edge": self.retry_edge,
            "skip_until": self.skip_until,
        }

    @classmethod
    def from_mapping(cls, payload: Mapping[str, Any]) -> "DAGNode":
        """Build a node from JSON-like input while preserving strict checks."""
        raw_dependencies = payload.get("depends_on", ())
        if isinstance(raw_dependencies, str) or not isinstance(raw_dependencies, Sequence):
            raise ValueError("depends_on must be a sequence of node ids")
        retry_edge = payload.get("retry_edge")
        if retry_edge is not None:
            retry_edge = tuple(retry_edge)
        return cls(
            node_id=str(payload.get("node_id", payload.get("id", ""))),
            depends_on=tuple(str(item) for item in raw_dependencies),
            wait_seconds=float(payload.get("wait_seconds", 0.0)),
            retry_edge=retry_edge,
            skip_until=payload.get("skip_until"),
            metadata=dict(payload.get("metadata", {})),
        )


@dataclass(frozen=True, slots=True)
class DAGIR:
    """A validated DAG intermediate representation.

    ``edges`` is optional because many scheduler exports express dependencies
    on each node.  ``effective_edges`` exposes both forms, de-duplicated, so
    cycle and dangling-reference checks have one deterministic view.
    """

    nodes: tuple[DAGNode, ...]
    edges: tuple[DAGEdge, ...] = ()

    def __post_init__(self) -> None:
        ids = [node.node_id for node in self.nodes]
        if len(ids) != len(set(ids)):
            raise ValueError("DAG contains duplicate node ids")
        node_ids = set(ids)
        for edge in self.edges:
            if edge.upstream not in node_ids or edge.downstream not in node_ids:
                raise ValueError(
                    f"DAG edge references unknown node: {edge.upstream!r}->{edge.downstream!r}"
                )
        for node in self.nodes:
            for dependency in node.depends_on:
                if dependency not in node_ids:
                    raise ValueError(
                        f"node {node.node_id!r} depends on unknown node {dependency!r}"
                    )
            if node.retry_edge is not None:
                for endpoint in node.retry_edge:
                    if endpoint not in node_ids:
                        raise ValueError(
                            f"node {node.node_id!r} retry_edge references unknown node {endpoint!r}"
                        )
        cycle = self.find_cycle()
        if cycle is not None:
            raise ValueError(f"DAG dependency cycle: {' -> '.join(cycle)}")

    @property
    def node_ids(self) -> frozenset[str]:
        return frozenset(node.node_id for node in self.nodes)

    @property
    def effective_edges(self) -> tuple[DAGEdge, ...]:
        seen: set[tuple[str, str]] = set()
        result: list[DAGEdge] = []
        for edge in (*self.edges, *(DAGEdge(dep, node.node_id) for node in self.nodes for dep in node.depends_on), *(DAGEdge(*node.retry_edge) for node in self.nodes if node.retry_edge is not None)):
            key = (edge.upstream, edge.downstream)
            if key not in seen:
                seen.add(key)
                result.append(edge)
        return tuple(result)

    def find_cycle(self) -> tuple[str, ...] | None:
        """Return the first deterministic cycle, or ``None`` for an acyclic DAG."""
        adjacency: dict[str, list[str]] = {node_id: [] for node_id in self.node_ids}
        for edge in self.effective_edges:
            adjacency[edge.upstream].append(edge.downstream)
        state = {node_id: 0 for node_id in self.node_ids}
        path: list[str] = []

        def visit(node_id: str) -> tuple[str, ...] | None:
            state[node_id] = 1
            path.append(node_id)
            for downstream in sorted(adjacency[node_id]):
                if state[downstream] == 1:
                    start = path.index(downstream)
                    return tuple(path[start:] + [downstream])
                if state[downstream] == 0:
                    cycle = visit(downstream)
                    if cycle:
                        return cycle
            path.pop()
            state[node_id] = 2
            return None

        for node_id in sorted(self.node_ids):
            if state[node_id] == 0:
                cycle = visit(node_id)
                if cycle:
                    return cycle
        return None

    def node(self, node_id: str) -> DAGNode:
        for node in self.nodes:
            if node.node_id == node_id:
                return node
        raise KeyError(f"unknown DAG node: {node_id}")

    def with_node(self, replacement: DAGNode) -> "DAGIR":
        """Return a copy with one existing node replaced."""
        if replacement.node_id not in self.node_ids:
            raise KeyError(f"unknown DAG node: {replacement.node_id}")
        nodes = tuple(
            replacement if node.node_id == replacement.node_id else node for node in self.nodes
        )
        return DAGIR(nodes=nodes, edges=self.edges)

    @classmethod
    def from_mapping(cls, payload: Mapping[str, Any]) -> "DAGIR":
        nodes = tuple(DAGNode.from_mapping(item) for item in payload.get("nodes", ()))
        edges = tuple(DAGEdge(str(item["upstream"]), str(item["downstream"])) for item in payload.get("edges", ()))
        return cls(nodes=nodes, edges=edges)


__all__ = ["ADJUSTABLE_KEYS", "DAGEdge", "DAGNode", "DAGIR"]
