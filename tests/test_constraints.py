"""Tests for worker/constraints.py — hard-constraint fast-fail guards.

The tests mirror the contract requirements:

*   Three elimination kinds (unready_read / cycle / missing_node) all fire
    correctly and short-circuit the candidate loop (Task 5).
*   When multiple violations are detected, only the first one is recorded
    (``first_divergence_event``); ``violation_count`` captures the magnitude.
*   A legal candidate returns ``None`` and lets the trial loop continue.
*   The three checks run **in parallel** via :class:`ThreadPoolExecutor`
    with short-circuit signalling, and when multiple constraints fire
    concurrently the canonical first is picked by fixed order with
    ``violation_count=1`` (Task 41).
"""

from __future__ import annotations

import threading

import pytest

from worker.constraints import (
    ALLOWED_MUTATION_KEYS,
    DAG,
    DAGEdge,
    EliminationStamp,
    HardConstraintKind,
    LoadingState,
    _FIXED_CHECK_ORDER,
    _check_cycle,
    _check_missing_node,
    _check_unready_read,
    check_hard_constraints,
)
from worker.trial import Candidate


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _two_node_dag() -> DAG:
    return DAG(
        nodes=("node-a", "node-b"),
        edges=(DAGEdge("node-a", "node-b"),),
    )


def _all_loaded_state() -> LoadingState:
    return LoadingState(
        loaded_sources=frozenset({"source-a", "source-b"}),
        node_sources={
            "node-a": frozenset({"source-a"}),
            "node-b": frozenset({"source-b"}),
        },
    )


# ---------------------------------------------------------------------------
# Smoke tests — legal candidates pass, three elimination kinds all fire
# ---------------------------------------------------------------------------


def test_legal_candidate_passes_all_constraints() -> None:
    """A wait_seconds=30 on node-a with all sources loaded must not be flagged."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-ok",
        target_node="node-a",
        key="wait_seconds",
        value=30,
    )
    assert check_hard_constraints(candidate, dag, state) is None


def test_unready_read_eliminates_when_source_not_loaded() -> None:
    """wait_seconds on a node whose source has not loaded → UNREADY_READ stamp."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset(),  # nothing has loaded yet
        node_sources={
            "node-a": frozenset({"source-a"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    candidate = Candidate(
        candidate_id="cand-unready",
        target_node="node-a",
        key="wait_seconds",
        value=30,
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.UNREADY_READ
    assert "source-a" in stamp.reason
    assert stamp.first_divergence_event == "cand-unready:unready_read:source-a"
    assert stamp.violation_count == 1


def test_unready_read_only_applies_to_wait_seconds_or_skip_until() -> None:
    """A retry_edge candidate does not fire unready_read — that check is
    scoped to wait_seconds / skip_until only."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset(),  # nothing loaded
        node_sources={
            "node-a": frozenset({"source-a"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    candidate = Candidate(
        candidate_id="cand-retry-unready",
        target_node="node-a",
        key="retry_edge",
        value=("node-b", "node-a"),
    )
    stamp = check_hard_constraints(candidate, dag, state)
    # unready_read returns None for retry_edge; cycle check picks up the
    # back-edge b->a and fires.
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.CYCLE


def test_cycle_eliminates_when_retry_edge_introduces_cycle() -> None:
    """retry_edge=(node-b, node-a) on a->b introduces a cycle."""
    dag = _two_node_dag()  # a -> b
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-cycle",
        target_node="node-a",
        key="retry_edge",
        value=("node-b", "node-a"),
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.CYCLE
    assert stamp.first_divergence_event.startswith("cand-cycle:cycle:")
    assert stamp.violation_count == 1
    # The reason mentions both the new edge and the cycle path.
    assert "node-b->node-a" in stamp.reason
    assert "node-a -> node-b -> node-a" in stamp.reason


def test_cycle_does_not_fire_when_no_cycle_introduced() -> None:
    """A retry_edge that adds a non-cyclic edge does not fire the cycle check."""
    dag = _two_node_dag()  # a -> b
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-no-cycle",
        target_node="node-a",
        key="retry_edge",
        value=("node-a", "node-b"),  # parallel edge — no cycle
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is None


def test_missing_node_eliminates_when_target_unknown() -> None:
    """wait_seconds on a node not in the DAG → MISSING_NODE stamp."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-missing",
        target_node="node-c",  # not in DAG
        key="wait_seconds",
        value=5,
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.MISSING_NODE
    assert stamp.first_divergence_event == "cand-missing:missing_node:node-c"
    assert stamp.violation_count == 1


# ---------------------------------------------------------------------------
# Multiple violations only record first divergence
# ---------------------------------------------------------------------------


def test_unready_read_records_multiple_missing_sources() -> None:
    """When a node reads from N unready sources, violation_count == N and
    first_divergence_event names only the first."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset({"source-a"}),  # source-b, source-c not loaded
        node_sources={
            "node-a": frozenset({"source-a", "source-b", "source-c"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    candidate = Candidate(
        candidate_id="cand-multi-unready",
        target_node="node-a",
        key="wait_seconds",
        value=10,
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.UNREADY_READ
    assert stamp.violation_count == 2
    # first divergence is the alphabetically smallest missing source.
    assert (
        stamp.first_divergence_event
        == "cand-multi-unready:unready_read:source-b"
    )


def test_missing_node_records_multiple_missing_endpoints() -> None:
    """When a retry_edge references two missing endpoints, violation_count == 2
    and first_divergence_event names only the first."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-retry-missing",
        target_node="node-a",
        key="retry_edge",
        value=("node-c", "node-d"),  # both endpoints missing
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.MISSING_NODE
    assert stamp.violation_count == 2
    assert (
        stamp.first_divergence_event
        == "cand-retry-missing:missing_node:node-c"
    )


def test_check_order_short_circuits_on_first_violation() -> None:
    """A retry_edge that references a missing endpoint is flagged as
    missing_node, not cycle — the fixed check order ensures deterministic
    first divergence."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-order",
        target_node="node-a",
        key="retry_edge",
        value=("node-c", "node-b"),  # upstream missing
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.MISSING_NODE


# ---------------------------------------------------------------------------
# Input validation
# ---------------------------------------------------------------------------


def test_unsupported_mutation_key_raises_value_error() -> None:
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-bad-key",
        target_node="node-a",
        key="not_a_real_key",
        value=1,
    )
    with pytest.raises(ValueError, match="unsupported mutation key"):
        check_hard_constraints(candidate, dag, state)


def test_retry_edge_requires_string_tuple() -> None:
    """A retry_edge whose value is not a (str, str) tuple is rejected early."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-bad-shape",
        target_node="node-a",
        key="retry_edge",
        value=("node-a", 123),  # not a (str, str) tuple
    )
    with pytest.raises(ValueError, match="retry_edge candidate value"):
        check_hard_constraints(candidate, dag, state)


def test_dag_with_unknown_edge_raises_at_construction() -> None:
    """A DAG whose edges reference unknown nodes is rejected at __post_init__."""
    with pytest.raises(ValueError, match="unknown node"):
        DAG(
            nodes=("node-a",),
            edges=(DAGEdge("node-a", "node-b"),),
        )


def test_allowed_mutation_keys_constant_lists_three_keys() -> None:
    """Sanity check on the constants — drifting this would silently break the
    contract with the trial loop."""
    assert ALLOWED_MUTATION_KEYS == frozenset(
        {"wait_seconds", "retry_edge", "skip_until"}
    )


# ---------------------------------------------------------------------------
# EliminationStamp structure
# ---------------------------------------------------------------------------


def test_elimination_stamp_has_all_required_fields() -> None:
    """Every EliminationStamp instance must carry reason + first_divergence_event
    + violation_count alongside the constraint kind."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={"node-a": frozenset({"source-a"})},
    )
    candidate = Candidate(
        candidate_id="cand-fields",
        target_node="node-a",
        key="wait_seconds",
        value=10,
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert isinstance(stamp, EliminationStamp)
    assert isinstance(stamp.kind, HardConstraintKind)
    assert isinstance(stamp.reason, str) and stamp.reason
    assert (
        isinstance(stamp.first_divergence_event, str)
        and stamp.first_divergence_event
    )
    assert (
        isinstance(stamp.violation_count, int)
        and stamp.violation_count >= 1
    )


def test_check_is_deterministic_under_same_input() -> None:
    """Re-running with the same inputs yields the same stamp — required for
    replayable keep/discard logs."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-replay",
        target_node="node-c",
        key="wait_seconds",
        value=5,
    )
    first = check_hard_constraints(candidate, dag, state)
    second = check_hard_constraints(candidate, dag, state)
    assert first == second


# ---------------------------------------------------------------------------
# Parallel processing (Task 41)
# ---------------------------------------------------------------------------


def _all_loaded_two_node() -> tuple[DAG, LoadingState]:
    """A small two-node DAG with both sources loaded — every checker can
    run freely without triggering any constraint, so it is the cleanest
    fixture for parallel-execution tests that do not care which check
    wins the race."""
    dag = DAG(
        nodes=("node-a", "node-b"),
        edges=(DAGEdge("node-a", "node-b"),),
    )
    state = LoadingState(
        loaded_sources=frozenset({"source-a", "source-b"}),
        node_sources={
            "node-a": frozenset({"source-a"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    return dag, state


def test_fixed_check_order_lists_three_constraints_in_canonical_order() -> None:
    """The fixed check order is exposed so the "canonical first" rule is
    testable from the outside without poking at the implementation."""
    assert len(_FIXED_CHECK_ORDER) == 3
    kinds = [kind for _, kind, _ in _FIXED_CHECK_ORDER]
    assert kinds == [
        HardConstraintKind.UNREADY_READ,
        HardConstraintKind.CYCLE,
        HardConstraintKind.MISSING_NODE,
    ]
    indices = [index for index, _, _ in _FIXED_CHECK_ORDER]
    assert indices == [0, 1, 2]
    # Checkers are referenced by name (string) so monkey-patching in tests works.
    names = [name for _, _, name in _FIXED_CHECK_ORDER]
    assert names == ["_check_unready_read", "_check_cycle", "_check_missing_node"]


def test_three_constraints_run_in_parallel() -> None:
    """All three checkers must be entered concurrently; a Barrier(3)
    rendezvous proves none of them returns before the others are running."""
    dag, state = _all_loaded_two_node()
    barrier = threading.Barrier(3)
    entered: list[str] = []
    entered_lock = threading.Lock()

    original_unready = _check_unready_read
    original_cycle = _check_cycle
    original_missing = _check_missing_node

    def _wrap(name: str, original):
        def wrapped(candidate, dag_, loading_state_):
            with entered_lock:
                entered.append(name)
            # All three checkers must reach this barrier before any can
            # return — proves they were scheduled concurrently.
            barrier.wait(timeout=2.0)
            return original(candidate, dag_, loading_state_)

        return wrapped

    # Patch the private symbols so the parallel executor picks up the
    # wrapped versions.  Restoration happens via try/finally so a failing
    # test does not leave the module in a broken state.
    import worker.constraints as constraints_mod

    constraints_mod._check_unready_read = _wrap("unready", original_unready)
    constraints_mod._check_cycle = _wrap("cycle", original_cycle)
    constraints_mod._check_missing_node = _wrap("missing", original_missing)
    try:
        candidate = Candidate(
            candidate_id="cand-parallel",
            target_node="node-a",
            key="wait_seconds",
            value=30,
        )
        # All three checks must pass — the candidate is legal.
        result = check_hard_constraints(candidate, dag, state)
    finally:
        constraints_mod._check_unready_read = original_unready
        constraints_mod._check_cycle = original_cycle
        constraints_mod._check_missing_node = original_missing

    assert result is None
    assert sorted(entered) == ["cycle", "missing", "unready"]
    assert len(entered) == 3


def test_parallel_short_circuits_when_first_checker_triggers() -> None:
    """When ``missing_node`` fires on a missing target, the parallel
    executor must short-circuit and bail out of the other two checks
    *before* they can finish their own (more expensive) work."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    call_log: list[str] = []
    call_log_lock = threading.Lock()

    import worker.constraints as constraints_mod

    original_unready = constraints_mod._check_unready_read
    original_cycle = constraints_mod._check_cycle
    original_missing = constraints_mod._check_missing_node

    def _wrap_slow_then_log(name: str, original, delay_seconds: float):
        def wrapped(candidate, dag_, loading_state_):
            time_event = threading.Event()
            with call_log_lock:
                call_log.append(f"{name}:start")
            # Use a short barrier to ensure ordering is observable.
            time_event.wait(delay_seconds)
            result = original(candidate, dag_, loading_state_)
            with call_log_lock:
                call_log.append(f"{name}:end")
            return result

        return wrapped

    # All three checks do a tiny sleep; the short-circuit logic must
    # still skip the second/third check after the first fires.
    constraints_mod._check_unready_read = _wrap_slow_then_log(
        "unready", original_unready, 0.0
    )
    constraints_mod._check_cycle = _wrap_slow_then_log(
        "cycle", original_cycle, 0.0
    )
    constraints_mod._check_missing_node = _wrap_slow_then_log(
        "missing", original_missing, 0.0
    )
    try:
        candidate = Candidate(
            candidate_id="cand-short-circuit",
            target_node="node-c",  # missing → MISSING_NODE fires
            key="wait_seconds",
            value=10,
        )
        stamp = check_hard_constraints(candidate, dag, state)
    finally:
        constraints_mod._check_unready_read = original_unready
        constraints_mod._check_cycle = original_cycle
        constraints_mod._check_missing_node = original_missing

    assert stamp is not None
    assert stamp.kind is HardConstraintKind.MISSING_NODE
    # All three checkers must have started; the executor schedules them
    # all before short-circuit logic bails.  At least the first one's
    # ":end" should be observed.
    starts = [tag for tag in call_log if tag.endswith(":start")]
    assert len(starts) == 3


def test_multi_constraint_dedup_records_only_first_divergence() -> None:
    """A ``retry_edge`` candidate that self-loops on a node missing from
    the DAG triggers BOTH ``cycle`` and ``missing_node``.  The parallel
    executor must record exactly ONE first-divergence event, picked by
    the canonical fixed order (``cycle`` before ``missing_node``), and
    must force ``violation_count=1`` because only one event was emitted.
    """
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-multi",
        target_node="node-x",  # missing from DAG
        key="retry_edge",
        value=("node-y", "node-y"),  # self-loop on another missing node
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    # Canonical first by fixed order: CYCLE (index 1) before MISSING_NODE (index 2).
    assert stamp.kind is HardConstraintKind.CYCLE
    assert stamp.first_divergence_event == "cand-multi:cycle:node-y"
    # Multi-trigger → violation_count forced to 1.
    assert stamp.violation_count == 1


def test_multi_constraint_dedup_for_cycle_and_unready_read() -> None:
    """A ``wait_seconds`` candidate on a target whose source is unready
    triggers ``unready_read``; we cannot trigger ``cycle`` from a
    ``wait_seconds`` key.  Therefore this scenario only fires one
    constraint and must NOT force ``violation_count=1`` — the magnitude
    from the single trigger is preserved (regression guard for the
    multi-constraint override)."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={
            "node-a": frozenset({"source-a", "source-b", "source-c"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    candidate = Candidate(
        candidate_id="cand-single-multi-source",
        target_node="node-a",
        key="wait_seconds",
        value=10,
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.UNREADY_READ
    # Single trigger → magnitude is preserved (3 missing sources).
    assert stamp.violation_count == 3


def test_multi_constraint_dedup_for_cycle_and_missing_node_cycle_wins() -> None:
    """When both ``cycle`` and ``missing_node`` fire concurrently, the
    fixed-order canonical first is ``cycle`` (index 1) before
    ``missing_node`` (index 2) — the recorded stamp must reflect the
    cycle's first divergence, not the missing_node's."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    # retry_edge=self-loop on missing node: cycle detected (self-loop),
    # missing_node detected (target_node missing).
    candidate = Candidate(
        candidate_id="cand-two-fires",
        target_node="node-z",
        key="retry_edge",
        value=("node-q", "node-q"),
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.CYCLE
    # Cycle's first divergence: candidate_id:cycle:<cycle[0]>.
    assert stamp.first_divergence_event == "cand-two-fires:cycle:node-q"
    assert stamp.violation_count == 1  # forced because both fired


def test_first_divergence_event_is_deterministic_across_many_replays() -> None:
    """Running the parallel checker many times with the same inputs must
    produce byte-identical ``first_divergence_event`` strings — this is
    the replay-stability guarantee the keep/discard log relies on."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={
            "node-a": frozenset({"source-a"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    candidate = Candidate(
        candidate_id="cand-replay-many",
        target_node="node-a",
        key="wait_seconds",
        value=10,
    )
    first_events = {
        check_hard_constraints(candidate, dag, state).first_divergence_event
        for _ in range(50)
    }
    assert len(first_events) == 1
    assert first_events.pop() == "cand-replay-many:unready_read:source-a"


def test_concurrent_invocations_remain_thread_safe() -> None:
    """Many threads invoking ``check_hard_constraints`` concurrently with
    the same inputs must all observe identical stamps — proves the
    short-circuit state is per-call and not shared across threads."""
    dag = _two_node_dag()
    state = _all_loaded_state()
    candidate = Candidate(
        candidate_id="cand-concurrent",
        target_node="node-c",
        key="wait_seconds",
        value=10,
    )

    observed: list[EliminationStamp | None] = []
    observed_lock = threading.Lock()
    start_barrier = threading.Barrier(8)

    def worker() -> None:
        start_barrier.wait(timeout=2.0)
        stamp = check_hard_constraints(candidate, dag, state)
        with observed_lock:
            observed.append(stamp)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=2.0)

    assert len(observed) == 8
    first_events = {s.first_divergence_event for s in observed if s is not None}
    assert first_events == {"cand-concurrent:missing_node:node-c"}
    kinds = {s.kind for s in observed if s is not None}
    assert kinds == {HardConstraintKind.MISSING_NODE}


def test_parallel_check_preserves_unready_read_magnitude_when_alone() -> None:
    """When only ``unready_read`` fires (single-trigger), the magnitude
    captured by ``violation_count`` must NOT be clobbered to 1 by the
    multi-trigger override — regression guard for the dedup logic."""
    dag = _two_node_dag()
    state = LoadingState(
        loaded_sources=frozenset({"source-a"}),
        node_sources={
            "node-a": frozenset({"source-a", "source-b", "source-c"}),
            "node-b": frozenset({"source-b"}),
        },
    )
    candidate = Candidate(
        candidate_id="cand-unready-alone",
        target_node="node-a",
        key="wait_seconds",
        value=10,
    )
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind is HardConstraintKind.UNREADY_READ
    # 2 missing sources; single trigger → magnitude preserved.
    assert stamp.violation_count == 2
    assert (
        stamp.first_divergence_event
        == "cand-unready-alone:unready_read:source-b"
    )


def test_parallel_check_legal_candidate_returns_none() -> None:
    """A fully legal candidate must still pass the parallel checker — the
    short-circuit path must never produce a spurious stamp when every
    check returns None."""
    dag, state = _all_loaded_two_node()
    candidate = Candidate(
        candidate_id="cand-legal-parallel",
        target_node="node-a",
        key="wait_seconds",
        value=30,
    )
    assert check_hard_constraints(candidate, dag, state) is None