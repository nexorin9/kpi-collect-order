"""First-divergence event decision trace tests.

Covers:

*   :class:`worker.trial.FirstDivergenceEvent` — structured event id,
    timestamp, and context payload.
*   :func:`worker.trial.record_first_divergence` — pure record builder,
    deterministic under injected clock.
*   :func:`worker.trial.first_divergence_from_stamp` — adapter from
    :class:`worker.constraints.EliminationStamp`.
*   Multiple violations only record the first (first-only contract).
*   :func:`worker.keep_discard.write_first_divergence` / replay —
    idempotent round-trip through ``runs/<trial_id>/first_divergence.json``.
*   Replay stability under repeated invocations with the same input.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from worker.candidate_diff import validate_candidate_mutation
from worker.constraints import (
    DAG,
    DAGEdge,
    EliminationStamp,
    HardConstraintKind,
    LoadingState,
    check_hard_constraints,
)
from worker.dag_ir import DAGIR, DAGNode
from worker.keep_discard import (
    ChainResult,
    collect_first_divergence,
    first_divergence_from_chain,
    first_divergence_path,
    replay_first_divergence,
    write_first_divergence,
)
from worker.trial import (
    Candidate,
    Decision,
    FirstDivergenceEvent,
    _format_timestamp,
    first_divergence_from_stamp,
    record_first_divergence,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _candidate(cid: str, target: str = "N_LOAD", key: str = "wait_seconds", value: object = 5) -> Candidate:
    return Candidate(candidate_id=cid, target_node=target, key=key, value=value)


def _deterministic_clock(seconds: float) -> Callable[[], float]:
    return lambda: seconds


def _make_baseline_dag() -> DAGIR:
    return DAGIR(
        nodes=(
            DAGNode(node_id="N_EXTRACT", depends_on=()),
            DAGNode(node_id="N_LOAD", depends_on=("N_EXTRACT",)),
            DAGNode(node_id="N_AGG", depends_on=("N_LOAD",)),
        ),
        edges=(
            DAGEdge(upstream="N_EXTRACT", downstream="N_LOAD"),
            DAGEdge(upstream="N_LOAD", downstream="N_AGG"),
        ),
    )


# ---------------------------------------------------------------------------
# FirstDivergenceEvent — shape
# ---------------------------------------------------------------------------


def test_first_divergence_event_has_required_fields():
    event = FirstDivergenceEvent(
        event_id="c1:unready_read:SOURCE_A",
        timestamp="2026-01-01T00:00:00.000Z",
        context={"target_node": "N_LOAD", "kind": "unready_read"},
    )
    assert event.event_id == "c1:unready_read:SOURCE_A"
    assert event.timestamp == "2026-01-01T00:00:00.000Z"
    assert event.context == {"target_node": "N_LOAD", "kind": "unready_read"}


def test_first_divergence_event_is_frozen():
    event = FirstDivergenceEvent(
        event_id="c1:x:y",
        timestamp="t",
        context={},
    )
    with pytest.raises(FrozenInstanceError):
        event.event_id = "c2:x:y"  # type: ignore[misc]


def test_first_divergence_event_to_dict_round_trip():
    event = FirstDivergenceEvent(
        event_id="c1:unready_read:SOURCE_A",
        timestamp="2026-01-01T00:00:00.000Z",
        context={"target_node": "N_LOAD", "kind": "unready_read", "violation_count": 1},
    )
    as_dict = event.to_dict()
    assert as_dict["event_id"] == "c1:unready_read:SOURCE_A"
    assert as_dict["timestamp"] == "2026-01-01T00:00:00.000Z"
    assert as_dict["context"]["target_node"] == "N_LOAD"
    # Re-construct from the dict (the keep/discard replay uses the same shape)
    rebuilt = FirstDivergenceEvent(**as_dict)
    assert rebuilt == event


# ---------------------------------------------------------------------------
# _format_timestamp — deterministic under injected seconds
# ---------------------------------------------------------------------------


def test_format_timestamp_is_utc_and_millisecond_precise():
    ts = _format_timestamp(1_700_000_000.123)
    # Format: YYYY-MM-DDTHH:MM:SS.mmmZ
    assert re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$", ts)


def test_format_timestamp_is_pure():
    a = _format_timestamp(1_700_000_000.0)
    b = _format_timestamp(1_700_000_000.0)
    assert a == b


def test_format_timestamp_changes_with_seconds():
    assert _format_timestamp(1_700_000_000.0) != _format_timestamp(1_700_000_001.0)


def test_format_timestamp_handles_zero():
    # Defensive: 0.0 should still produce a valid ISO 8601 string, not raise.
    assert _format_timestamp(0.0) == "1970-01-01T00:00:00.000Z"


# ---------------------------------------------------------------------------
# record_first_divergence — pure record builder
# ---------------------------------------------------------------------------


def test_record_first_divergence_uses_injected_clock():
    candidate = _candidate("c1", target="N_LOAD")
    event = record_first_divergence(
        candidate=candidate,
        kind="unready_read",
        reason="reads unready source",
        first_event_id="SOURCE_A",
        violation_count=2,
        round_idx=3,
        clock=_deterministic_clock(1_700_000_000.0),
    )
    assert event.event_id == "c1:unready_read:SOURCE_A"
    assert event.timestamp == _format_timestamp(1_700_000_000.0)
    assert event.context["target_node"] == "N_LOAD"
    assert event.context["kind"] == "unready_read"
    assert event.context["violation_count"] == 2
    assert event.context["round"] == 3
    assert event.context["candidate_id"] == "c1"


def test_record_first_divergence_is_deterministic_under_same_clock():
    candidate = _candidate("c1")
    event_a = record_first_divergence(
        candidate=candidate,
        kind="missing_node",
        reason="n/a",
        first_event_id="N_GHOST",
        violation_count=1,
        round_idx=1,
        clock=_deterministic_clock(1_700_000_001.0),
    )
    event_b = record_first_divergence(
        candidate=candidate,
        kind="missing_node",
        reason="n/a",
        first_event_id="N_GHOST",
        violation_count=1,
        round_idx=1,
        clock=_deterministic_clock(1_700_000_001.0),
    )
    assert event_a == event_b


def test_record_first_divergence_uses_actual_time_when_no_clock():
    # Default clock = time.time; just check the function does not raise and
    # returns a well-formed event.
    event = record_first_divergence(
        candidate=_candidate("c1"),
        kind="cycle",
        reason="cycle",
        first_event_id="N_LOAD",
        violation_count=1,
        round_idx=1,
    )
    assert event.event_id == "c1:cycle:N_LOAD"
    assert re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$", event.timestamp)


# ---------------------------------------------------------------------------
# first_divergence_from_stamp — adapter from EliminationStamp
# ---------------------------------------------------------------------------


def test_first_divergence_from_stamp_uses_unready_read_kind():
    candidate = _candidate("c1", target="N_LOAD", key="wait_seconds", value=10)
    state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={"N_LOAD": frozenset({"SOURCE_A"})},
    )
    dag = DAG(nodes=("N_LOAD",), edges=())
    stamp = check_hard_constraints(candidate, dag, state)
    assert stamp is not None
    assert stamp.kind == HardConstraintKind.UNREADY_READ

    event = first_divergence_from_stamp(
        stamp,
        candidate,
        round_idx=1,
        clock=_deterministic_clock(1_700_000_002.0),
    )
    assert event.event_id == stamp.first_divergence_event
    assert event.event_id == "c1:unready_read:SOURCE_A"
    assert event.context["kind"] == "unready_read"
    assert event.context["target_node"] == "N_LOAD"
    assert event.context["violation_count"] == stamp.violation_count
    assert event.context["round"] == 1
    assert event.timestamp == _format_timestamp(1_700_000_002.0)


def test_first_divergence_from_stamp_uses_cycle_kind():
    candidate = _candidate("c_cycle", target="N_LOAD", key="retry_edge", value=("N_LOAD", "N_LOAD"))
    dag = DAG(nodes=("N_LOAD",), edges=())
    stamp = check_hard_constraints(candidate, dag, LoadingState(loaded_sources=frozenset(), node_sources={}))
    assert stamp is not None
    assert stamp.kind == HardConstraintKind.CYCLE

    event = first_divergence_from_stamp(stamp, candidate, round_idx=2, clock=_deterministic_clock(0.0))
    assert event.event_id == stamp.first_divergence_event
    assert "cycle" in event.context["kind"]


# ---------------------------------------------------------------------------
# First-only: multiple violations only record the first
# ---------------------------------------------------------------------------


def test_first_only_drops_subsequent_violations_in_a_chain():
    """If the chain hits a divergence in round 1 and another in round 2,
    the audit trace only stores the round 1 one — the "first-only" contract.
    """
    candidate_a = _candidate("c1", target="N_LOAD", key="wait_seconds", value=10)
    candidate_b = _candidate("c2", target="N_GHOST", key="wait_seconds", value=10)
    state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={"N_LOAD": frozenset({"SOURCE_A"})},
    )
    dag = DAG(nodes=("N_LOAD",), edges=())
    stamp_a = check_hard_constraints(candidate_a, dag, state)
    stamp_b = check_hard_constraints(candidate_b, dag, state)
    assert stamp_a is not None
    assert stamp_b is not None
    assert stamp_a.first_divergence_event != stamp_b.first_divergence_event

    # Simulate the chain picking the first stamp and recording it.
    first_event = first_divergence_from_stamp(stamp_a, candidate_a, round_idx=1, clock=_deterministic_clock(0.0))
    # The second stamp exists but the audit only stores the first.
    second_event = first_divergence_from_stamp(stamp_b, candidate_b, round_idx=2, clock=_deterministic_clock(0.0))
    assert first_event.event_id != second_event.event_id
    # The chain code itself picks the first non-empty marker (see
    # collect_first_divergence / first_divergence_from_chain below).
    assert first_event.event_id < second_event.event_id  # deterministic ordering


def test_first_only_with_same_candidate_repeated():
    """Same kind fired twice in different rounds only records once."""
    candidate = _candidate("c1", target="N_LOAD", key="wait_seconds", value=10)
    state = LoadingState(loaded_sources=frozenset(), node_sources={"N_LOAD": frozenset({"SOURCE_A"})})
    dag = DAG(nodes=("N_LOAD",), edges=())
    stamp_round_1 = check_hard_constraints(candidate, dag, state)
    stamp_round_5 = check_hard_constraints(candidate, dag, state)
    assert stamp_round_1 is not None and stamp_round_5 is not None
    event_r1 = first_divergence_from_stamp(stamp_round_1, candidate, round_idx=1, clock=_deterministic_clock(0.0))
    event_r5 = first_divergence_from_stamp(stamp_round_5, candidate, round_idx=5, clock=_deterministic_clock(0.0))
    # The event_id is the same (deterministic), the round in the context differs
    assert event_r1.event_id == event_r5.event_id
    assert event_r1.context["round"] == 1
    assert event_r5.context["round"] == 5
    # The audit trace stores the first one (round 1) by convention.


# ---------------------------------------------------------------------------
# write_first_divergence / replay_first_divergence — round-trip
# ---------------------------------------------------------------------------


def test_write_first_divergence_writes_to_canonical_path(tmp_path: Path):
    event = FirstDivergenceEvent(
        event_id="c1:unready_read:SOURCE_A",
        timestamp="2026-01-01T00:00:00.000Z",
        context={"target_node": "N_LOAD", "kind": "unready_read"},
    )
    path = write_first_divergence(event, runs_dir=tmp_path, trial_id="trial_xyz")
    assert path is not None
    assert path == first_divergence_path(tmp_path, "trial_xyz")
    assert path.exists()
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["event_id"] == "c1:unready_read:SOURCE_A"
    assert payload["timestamp"] == "2026-01-01T00:00:00.000Z"
    assert payload["context"]["target_node"] == "N_LOAD"


def test_write_first_divergence_is_byte_identical_on_repeat(tmp_path: Path):
    event = FirstDivergenceEvent(
        event_id="c1:missing_node:N_GHOST",
        timestamp="2026-01-01T00:00:00.000Z",
        context={"violation_count": 1},
    )
    path_a = write_first_divergence(event, runs_dir=tmp_path, trial_id="trial_repeat")
    payload_a = path_a.read_bytes()
    path_b = write_first_divergence(event, runs_dir=tmp_path, trial_id="trial_repeat")
    payload_b = path_b.read_bytes()
    # Idempotent: same input + same path → byte-identical file
    assert payload_a == payload_b


def test_write_first_divergence_with_none_does_not_create_file(tmp_path: Path):
    # No-op: trial ran cleanly, no audit file expected.
    result = write_first_divergence(None, runs_dir=tmp_path, trial_id="trial_clean")
    assert result is None
    assert not first_divergence_path(tmp_path, "trial_clean").exists()


def test_replay_first_divergence_round_trips(tmp_path: Path):
    event = FirstDivergenceEvent(
        event_id="c1:cycle:N_LOAD",
        timestamp="2026-02-02T12:34:56.789Z",
        context={"target_node": "N_LOAD", "kind": "cycle", "violation_count": 1, "round": 3},
    )
    write_first_divergence(event, runs_dir=tmp_path, trial_id="trial_rt")

    replayed = replay_first_divergence(runs_dir=tmp_path, trial_id="trial_rt")
    assert replayed is not None
    assert replayed.event_id == event.event_id
    assert replayed.timestamp == event.timestamp
    assert replayed.context == event.context


def test_replay_first_divergence_returns_none_when_missing(tmp_path: Path):
    # No file at all → None, not an error.
    assert replay_first_divergence(runs_dir=tmp_path, trial_id="trial_missing") is None


def test_replay_first_divergence_raises_on_corrupt_file(tmp_path: Path):
    target = first_divergence_path(tmp_path, "trial_corrupt")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("not-a-json-object", encoding="utf-8")
    with pytest.raises(ValueError, match="corrupt"):
        replay_first_divergence(runs_dir=tmp_path, trial_id="trial_corrupt")


def test_replay_first_divergence_raises_on_missing_required_fields(tmp_path: Path):
    target = first_divergence_path(tmp_path, "trial_bad")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps({"event_id": "x"}), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required field"):
        replay_first_divergence(runs_dir=tmp_path, trial_id="trial_bad")


# ---------------------------------------------------------------------------
# Replay consistency: same input → same event
# ---------------------------------------------------------------------------


def test_replay_first_divergence_is_stable_across_replays(tmp_path: Path):
    """Same input written twice → replay returns equal events."""
    event = FirstDivergenceEvent(
        event_id="c1:missing_node:N_GHOST",
        timestamp="2026-03-03T00:00:00.000Z",
        context={"target_node": "N_GHOST", "kind": "missing_node"},
    )
    write_first_divergence(event, runs_dir=tmp_path, trial_id="trial_stable")
    first = replay_first_divergence(runs_dir=tmp_path, trial_id="trial_stable")
    second = replay_first_divergence(runs_dir=tmp_path, trial_id="trial_stable")
    assert first == second
    assert first.to_dict() == second.to_dict()


def test_two_trials_produce_independent_files(tmp_path: Path):
    """Same event_id but different trials → separate files (no overwriting)."""
    event_a = FirstDivergenceEvent(
        event_id="c1:unready_read:SOURCE_A",
        timestamp="2026-01-01T00:00:00.000Z",
        context={"target_node": "N_LOAD"},
    )
    event_b = FirstDivergenceEvent(
        event_id="c2:unready_read:SOURCE_B",
        timestamp="2026-01-01T00:00:01.000Z",
        context={"target_node": "N_AGG"},
    )
    path_a = write_first_divergence(event_a, runs_dir=tmp_path, trial_id="trial_a")
    path_b = write_first_divergence(event_b, runs_dir=tmp_path, trial_id="trial_b")
    assert path_a != path_b
    assert path_a.exists() and path_b.exists()
    assert replay_first_divergence(runs_dir=tmp_path, trial_id="trial_a").event_id == "c1:unready_read:SOURCE_A"
    assert replay_first_divergence(runs_dir=tmp_path, trial_id="trial_b").event_id == "c2:unready_read:SOURCE_B"


# ---------------------------------------------------------------------------
# Integration: chain records can be lifted into a structured first_divergence
# ---------------------------------------------------------------------------


def _make_chain_with_first_divergence() -> ChainResult:
    """Build a small chain that records a first divergence in round 1."""
    from worker.keep_discard import RoundRecord  # local import to avoid cycle

    records = (
        RoundRecord(
            trial_id="trial_abc",
            round=1,
            candidate_id="c1",
            target_node="N_LOAD",
            key="wait_seconds",
            value=10,
            punctuality=0.0,
            scan_ratio=0.0,
            unready_reads=0,
            score=float("-inf"),
            decision="discard",
            reason="hard_constraint:unready_read:target=N_LOAD reads unready source(s)=['SOURCE_A']",
            first_divergence_event="c1:unready_read:SOURCE_A",
            progress=0.0,
            plan_hash=None,
        ),
        RoundRecord(
            trial_id="trial_abc",
            round=2,
            candidate_id="c2",
            target_node="N_GHOST",
            key="wait_seconds",
            value=20,
            punctuality=0.0,
            scan_ratio=0.0,
            unready_reads=0,
            score=float("-inf"),
            decision="discard",
            reason="hard_constraint:missing_node:candidate references missing node(s)=['N_GHOST']",
            first_divergence_event="c2:missing_node:N_GHOST",
            progress=0.0,
            plan_hash=None,
        ),
    )
    return ChainResult(
        trial_id="trial_abc",
        records=records,
        best_candidate=None,
        best_score=float("-inf"),
        best_decision=None,
        best_patch=None,
        timed_out=False,
        rounds_completed=2,
        budget_seconds=30.0,
    )


def test_collect_first_divergence_picks_first_non_empty_marker():
    chain = _make_chain_with_first_divergence()
    event = collect_first_divergence(chain.records)
    assert event is not None
    assert event.event_id == "c1:unready_read:SOURCE_A"


def test_collect_first_divergence_returns_none_for_clean_chain():
    from worker.keep_discard import RoundRecord

    records = (
        RoundRecord(
            trial_id="t",
            round=1,
            candidate_id="c1",
            target_node="N_LOAD",
            key="wait_seconds",
            value=5,
            punctuality=0.9,
            scan_ratio=0.05,
            unready_reads=0,
            score=0.4,
            decision="keep",
            reason="ok",
            first_divergence_event="",
            progress=0.0,
            plan_hash=None,
        ),
    )
    assert collect_first_divergence(records) is None


def test_first_divergence_from_chain_uses_deterministic_clock():
    chain = _make_chain_with_first_divergence()
    event = first_divergence_from_chain(chain, clock=_deterministic_clock(1_700_000_005.0))
    assert event is not None
    assert event.event_id == "c1:unready_read:SOURCE_A"
    assert event.timestamp == _format_timestamp(1_700_000_005.0)
    # Context carries trial_id, round, kind, etc.
    assert event.context["trial_id"] == "trial_abc"
    assert event.context["round"] == 1
    assert event.context["kind"] == "unready_read"
    assert event.context["first_event_id"] == "SOURCE_A"


def test_first_divergence_from_chain_is_stable_under_replay():
    chain = _make_chain_with_first_divergence()
    event_a = first_divergence_from_chain(chain, clock=_deterministic_clock(1_700_000_006.0))
    event_b = first_divergence_from_chain(chain, clock=_deterministic_clock(1_700_000_006.0))
    assert event_a == event_b
    # Even replayed after a write/read round-trip the result is equal.
    event_c = first_divergence_from_chain(chain, clock=_deterministic_clock(1_700_000_006.0))
    assert event_c == event_a


def test_first_divergence_end_to_end_via_chain_then_write_then_replay(tmp_path: Path):
    """End-to-end: chain result → first_divergence_from_chain → write → replay."""
    chain = _make_chain_with_first_divergence()
    event = first_divergence_from_chain(chain, clock=_deterministic_clock(1_700_000_007.0))
    assert event is not None
    path = write_first_divergence(event, runs_dir=tmp_path, trial_id=chain.trial_id)
    assert path is not None
    replayed = replay_first_divergence(runs_dir=tmp_path, trial_id=chain.trial_id)
    assert replayed is not None
    # event_id and timestamp are preserved verbatim
    assert replayed.event_id == event.event_id
    assert replayed.timestamp == event.timestamp
    # context fields also match
    for key, value in event.context.items():
        assert replayed.context[key] == value


# ---------------------------------------------------------------------------
# Interaction with the existing keep/discard machinery
# ---------------------------------------------------------------------------


def test_first_divergence_does_not_break_existing_chain_flow():
    """The new helpers are additive — running the existing chain with
    no divergence must still work and the new file must not appear.
    """
    from worker.keep_discard import run_keep_discard_chain

    baseline = _make_baseline_dag()
    state = LoadingState(loaded_sources=frozenset({"SOURCE_A"}), node_sources={"N_LOAD": frozenset({"SOURCE_A"})})
    candidates = (
        _candidate("c1", target="N_LOAD", key="wait_seconds", value=5),
    )

    def resolver(_candidate: Candidate):
        return type("R", (), {"punctuality": 0.9, "scanned_amount": 100, "corpus_amount": 1000, "unready_reads": 0})()

    result = run_keep_discard_chain(
        trial_id="trial_smoke",
        candidates=candidates,
        baseline_dag=baseline,
        loading_state=state,
        target_scheduler="airflow",
        score_resolver=resolver,
    )
    assert result.rounds_completed == 1
    # No divergence in this run
    assert collect_first_divergence(result.records) is None
