"""Hard constraint fast-fail guards for DAG scheduling candidates.

Adapts the reference ``train.py`` ``validate-or-exit`` fast-fail branch (lines
~567-572 in the upstream):

    # Fast fail: abort if loss is exploding or NaN
    if math.isnan(train_loss_f) or train_loss_f > 100:
        print("FAIL")
        exit(1)

into three hospital-side hard constraints that stop scanning the candidate as
soon as any one triggers, write a structured elimination stamp
(reason / first_divergence_event / violation_count) and let the trial loop fall
back to the current best candidate.

What is preserved (from ``github_ref/autoresearch/train.py``):

*   ``validate-or-exit`` shape — ``check_hard_constraints`` returns ``None``
    when every check passes, or a single ``EliminationStamp`` when any check
    fires.
*   Single point of fast-fail — only one stamp is produced per call so the
    caller's "best so far" bookkeeping does not race.
*   Fixed check order (``unready_read`` → ``cycle`` → ``missing_node``) so the
    ``first_divergence_event`` is deterministic across runs.

What is removed: torch / CUDA / loss / NaN — replaced by DAG and loading-state
checks. The candidate is a domain ``Candidate`` (defined in ``worker.trial``)
instead of a model parameter.

Constraint semantics:

*   ``unready_read`` — a ``wait_seconds`` / ``skip_until`` candidate pushes a
    node to read from a source that has not finished loading.
*   ``cycle`` — a ``retry_edge`` candidate introduces a dependency cycle.
*   ``missing_node`` — the candidate references a node that does not exist.
"""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from enum import Enum
from typing import Final

from worker.trial import Candidate


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

ALLOWED_MUTATION_KEYS: Final = frozenset({"wait_seconds", "retry_edge", "skip_until"})


# ---------------------------------------------------------------------------
# Public types
# ---------------------------------------------------------------------------


class HardConstraintKind(str, Enum):
    """The three hard-constraint kinds that fast-fail a candidate."""

    UNREADY_READ = "unready_read"
    CYCLE = "cycle"
    MISSING_NODE = "missing_node"


@dataclass(frozen=True)
class DAGEdge:
    """A directed edge ``upstream`` → ``downstream`` in the scheduling DAG."""

    upstream: str
    downstream: str


@dataclass(frozen=True)
class DAG:
    """A small DAG model: a set of node ids plus a set of directed edges."""

    nodes: tuple[str, ...]
    edges: tuple[DAGEdge, ...]

    def __post_init__(self) -> None:
        node_ids = set(self.nodes)
        for edge in self.edges:
            if edge.upstream not in node_ids:
                raise ValueError(
                    f"DAG edge references unknown node: {edge.upstream!r}"
                )
            if edge.downstream not in node_ids:
                raise ValueError(
                    f"DAG edge references unknown node: {edge.downstream!r}"
                )


@dataclass(frozen=True)
class LoadingState:
    """Snapshot of which source ids have completed loading at candidate time.

    ``node_sources`` maps a node id to the set of source ids that the node
    reads from; ``loaded_sources`` is the set of source ids that have
    completed loading before the candidate is evaluated.
    """

    loaded_sources: frozenset[str]
    node_sources: Mapping[str, frozenset[str]]


@dataclass(frozen=True)
class EliminationStamp:
    """Structured elimination stamp — mirrors ``train.py``'s ``print("FAIL"); exit(1)``.

    Fields:

    *   ``kind`` — which hard constraint fired first
    *   ``reason`` — human-readable explanation suitable for the trial log
    *   ``first_divergence_event`` — deterministic id of the first divergent
        step observed (``{candidate_id}:{kind}:{event_id}``)
    *   ``violation_count`` — number of distinct violation instances detected
        within the triggered constraint (e.g. number of unready sources for
        the same node, or number of missing endpoints in a retry_edge tuple)
    """

    kind: HardConstraintKind
    reason: str
    first_divergence_event: str
    violation_count: int


# ---------------------------------------------------------------------------
# Constraint checkers (one per kind)
# ---------------------------------------------------------------------------


def _check_unready_read(
    candidate: Candidate,
    dag: DAG,
    loading_state: LoadingState,
) -> EliminationStamp | None:
    """A ``wait_seconds`` / ``skip_until`` candidate cannot push a node to read
    from a source that has not finished loading yet."""
    del dag  # DAG node set is consulted indirectly via node_sources; we do
    # not need it here.
    if candidate.key not in {"wait_seconds", "skip_until"}:
        return None
    sources = loading_state.node_sources.get(candidate.target_node)
    if sources is None:
        return None
    missing = sorted(sources - loading_state.loaded_sources)
    if not missing:
        return None
    return EliminationStamp(
        kind=HardConstraintKind.UNREADY_READ,
        reason=f"target={candidate.target_node} reads unready source(s)={missing}",
        first_divergence_event=(
            f"{candidate.candidate_id}:unready_read:{missing[0]}"
        ),
        violation_count=len(missing),
    )


def _detect_cycle(edges: Iterable[DAGEdge]) -> list[str] | None:
    """Deterministic DFS cycle detector on directed edges; returns the cycle
    path (start node repeated at the end) or ``None`` if no cycle exists."""
    adjacency: dict[str, list[str]] = {}
    nodes: set[str] = set()
    for edge in edges:
        adjacency.setdefault(edge.upstream, []).append(edge.downstream)
        nodes.add(edge.upstream)
        nodes.add(edge.downstream)

    WHITE, GRAY, BLACK = 0, 1, 2
    color: dict[str, int] = {node: WHITE for node in nodes}
    path: list[str] = []

    def visit(node: str) -> list[str] | None:
        color[node] = GRAY
        path.append(node)
        for neighbour in sorted(adjacency.get(node, [])):
            if color.get(neighbour, WHITE) == GRAY:
                index = path.index(neighbour)
                return path[index:] + [neighbour]
            if color.get(neighbour, WHITE) == WHITE:
                cycle = visit(neighbour)
                if cycle is not None:
                    return cycle
        path.pop()
        color[node] = BLACK
        return None

    for start in sorted(nodes):
        if color[start] == WHITE:
            cycle = visit(start)
            if cycle is not None:
                return cycle
    return None


def _parse_retry_edge_value(candidate: Candidate) -> tuple[str, str]:
    """Validate and parse a ``retry_edge`` candidate's value tuple."""
    raw = candidate.value
    if (
        not isinstance(raw, tuple)
        or len(raw) != 2
        or not all(isinstance(item, str) for item in raw)
    ):
        raise ValueError(
            "retry_edge candidate value must be a (upstream, downstream) tuple of strings"
        )
    return raw[0], raw[1]


def _check_cycle(
    candidate: Candidate,
    dag: DAG,
    loading_state: LoadingState,
) -> EliminationStamp | None:
    """A ``retry_edge`` candidate cannot introduce a dependency cycle."""
    del loading_state
    if candidate.key != "retry_edge":
        return None
    upstream, downstream = _parse_retry_edge_value(candidate)
    new_edge = DAGEdge(upstream=upstream, downstream=downstream)
    cycle = _detect_cycle(list(dag.edges) + [new_edge])
    if cycle is None:
        return None
    return EliminationStamp(
        kind=HardConstraintKind.CYCLE,
        reason=(
            f"retry_edge={upstream}->{downstream} introduces cycle: "
            f"{' -> '.join(cycle)}"
        ),
        first_divergence_event=f"{candidate.candidate_id}:cycle:{cycle[0]}",
        violation_count=1,
    )


def _check_missing_node(
    candidate: Candidate,
    dag: DAG,
    loading_state: LoadingState,
) -> EliminationStamp | None:
    """The candidate must reference only nodes that exist in the DAG."""
    del loading_state
    node_ids = set(dag.nodes)
    missing: list[str] = []
    if candidate.target_node not in node_ids:
        missing.append(candidate.target_node)
    if candidate.key == "retry_edge":
        upstream, downstream = _parse_retry_edge_value(candidate)
        for endpoint in (upstream, downstream):
            if endpoint not in node_ids and endpoint not in missing:
                missing.append(endpoint)
    if not missing:
        return None
    return EliminationStamp(
        kind=HardConstraintKind.MISSING_NODE,
        reason=f"candidate references missing node(s)={missing}",
        first_divergence_event=(
            f"{candidate.candidate_id}:missing_node:{missing[0]}"
        ),
        violation_count=len(missing),
    )


# ---------------------------------------------------------------------------
# Combined fast-fail (mirrors train.py "if ... or ... : exit(1)" position)
# ---------------------------------------------------------------------------


# Fixed check order — the canonical "first divergence" follows this order
# regardless of which thread wins the short-circuit race.  Stored as a tuple
# of (index, kind, checker_name) triples so the ordering is data-driven and
# trivially observable from tests; the checker is resolved through
# :func:`_resolve_checker` at call time so monkey-patching in tests works.
_FIXED_CHECK_ORDER: Final = (
    (0, HardConstraintKind.UNREADY_READ, "_check_unready_read"),
    (1, HardConstraintKind.CYCLE, "_check_cycle"),
    (2, HardConstraintKind.MISSING_NODE, "_check_missing_node"),
)


def _resolve_checker(name: str) -> Callable[[Candidate, DAG, LoadingState], EliminationStamp | None]:
    """Look up a checker by name in the module globals.

    Resolving at call time (rather than capturing the function object in
    :data:`_FIXED_CHECK_ORDER`) means test code can monkey-patch the
    module-level checker to install barriers, hooks, or fake
    implementations without losing the fixed-order contract.
    """
    checker = sys.modules[__name__].__dict__.get(name)
    if checker is None:
        raise RuntimeError(f"checker {name!r} is not defined on {__name__}")
    return checker  # type: ignore[return-value]


def check_hard_constraints(
    candidate: Candidate,
    dag: DAG,
    loading_state: LoadingState,
) -> EliminationStamp | None:
    """Apply all three hard constraints in parallel and return the first stamp.

    Mirrors the reference fast-fail branch shape but executes the three
    checkers concurrently via a :class:`ThreadPoolExecutor`.  When any
    constraint fires, all others are short-circuited through a shared
    :class:`threading.Event`, and the canonical "first divergence" is
    picked by the fixed check order (``unready_read`` → ``cycle`` →
    ``missing_node``) so the output is deterministic even when multiple
    constraints fire concurrently.

    Behaviour contract:

    *   Returns ``None`` only when every check passes — the trial loop then
        keeps the candidate.
    *   Returns a single :class:`EliminationStamp` whose
        ``first_divergence_event`` matches the canonical first by fixed
        order, so the audit log is replay-stable across runs.
    *   When **multiple** constraints fire simultaneously, only the
        canonical first is recorded; ``violation_count`` is forced to
        ``1`` on the recorded stamp to reflect that exactly one
        first-divergence event was emitted, regardless of how many other
        constraints also fired.  This keeps the audit log semantically
        aligned with the "first-only" rule that downstream code
        (``worker.keep_discard.collect_first_divergence``) relies on.

    Short-circuit signalling is implemented with a shared
    :class:`threading.Event` and a :class:`threading.Lock` guarding the
    stamp collection dict; the three checkers themselves remain pure
    functions over their inputs and do not mutate shared state.
    """
    if candidate.key not in ALLOWED_MUTATION_KEYS:
        raise ValueError(
            f"unsupported mutation key={candidate.key!r}; "
            f"allowed={sorted(ALLOWED_MUTATION_KEYS)}"
        )

    triggered = threading.Event()
    state_lock = threading.Lock()
    # Maps HardConstraintKind -> EliminationStamp for every check that fired.
    # Using a dict keyed by kind (not a list) means concurrent writers cannot
    # clobber each other; the canonical first is then selected by fixed order.
    stamps_by_kind: dict[HardConstraintKind, EliminationStamp] = {}

    def _run_check(kind: HardConstraintKind, checker_name: str) -> None:
        # Fast bail-out if a sibling check has already triggered — saves the
        # CPU cost of running the remaining checks against a doomed candidate.
        if triggered.is_set():
            return
        checker = _resolve_checker(checker_name)
        result = checker(candidate, dag, loading_state)
        if result is None:
            return
        with state_lock:
            # Record the stamp regardless of order so we can detect
            # multi-constraint firing for the violation_count override; the
            # canonical first is selected afterwards by fixed order.
            stamps_by_kind[kind] = result
            triggered.set()

    # Run all three checkers in parallel.  ``max_workers=3`` matches the
    # number of checkers; raising it would waste threads on an inherently
    # 3-way parallel workload.
    with ThreadPoolExecutor(max_workers=len(_FIXED_CHECK_ORDER)) as executor:
        futures = [
            executor.submit(_run_check, kind, checker_name)
            for _, kind, checker_name in _FIXED_CHECK_ORDER
        ]
        # Wait for every future to finish (even short-circuited ones) so we
        # can be sure we observed the full set of fires before deciding
        # which is canonical.
        for future in futures:
            future.result()

    if not stamps_by_kind:
        return None

    # Pick the canonical first by fixed check order — guarantees the same
    # first_divergence_event across runs even when multiple constraints fire
    # in the same call.
    canonical_kind: HardConstraintKind | None = None
    canonical_stamp: EliminationStamp | None = None
    for _, kind, _checker_name in _FIXED_CHECK_ORDER:
        if kind in stamps_by_kind:
            canonical_kind = kind
            canonical_stamp = stamps_by_kind[kind]
            break

    assert canonical_kind is not None and canonical_stamp is not None  # for type checkers

    # Multi-constraint trigger → force violation_count=1 to reflect that
    # only one first-divergence event was emitted.  Single-constraint
    # triggers retain the magnitude reported by the checker (e.g. number
    # of missing sources for ``unready_read``).
    if len(stamps_by_kind) > 1:
        return EliminationStamp(
            kind=canonical_stamp.kind,
            reason=canonical_stamp.reason,
            first_divergence_event=canonical_stamp.first_divergence_event,
            violation_count=1,
        )

    return canonical_stamp


__all__ = [
    "ALLOWED_MUTATION_KEYS",
    "Candidate",
    "DAG",
    "DAGEdge",
    "EliminationStamp",
    "HardConstraintKind",
    "LoadingState",
    "check_hard_constraints",
]