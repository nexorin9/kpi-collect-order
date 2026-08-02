"""Tests for the T18 progress monotonicity + current-best fallback enhancements
of ``worker.trial.run_trial``.

The contract pinned here:

*   ``get_progress`` is monotonic, clamped to ``[0, 1]`` and rejects invalid
    inputs.
*   ``run_trial`` keeps the best ``Decision`` seen so far and exposes it on
    the returned ``TrialResult`` — even when the budget runs out before all
    candidates have been visited.
*   The clock is injectable: a 30-second budget, premature completion and
    timeout fallback all replay deterministically under unit tests.
*   When a ``logger`` is supplied, the loop emits structured JSON Lines
    events for ``trial_started``, ``round_completed``,
    ``budget_exhausted`` / ``trial_completed`` and ``fast_fail``.  When no
    logger is supplied the loop is silent (backward compatible).
*   A regressing injected clock (returning a smaller value than the previous
    tick) no longer raises — it is recorded as a ``progress_regression``
    warning and the timeline stays monotonic in the log.
"""

from __future__ import annotations

import io
import json

import pytest

from worker.logging_setup import stream_logger
from worker.trial import (
    Candidate,
    Decision,
    TIME_BUDGET,
    TrialResult,
    get_progress,
    run_trial,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_clock(values: list[float]):
    """Return a monotonic-clock stub that returns the next value on each call."""
    iterator = iter(values)

    def clock() -> float:
        try:
            return next(iterator)
        except StopIteration:
            return values[-1] if values else 0.0

    return clock


def _candidates(ids: list[str]) -> list[Candidate]:
    return [
        Candidate(candidate_id=cid, target_node=f"node-{cid}", key="wait_seconds", value=index)
        for index, cid in enumerate(ids)
    ]


def _parse_events(buffer: io.StringIO) -> list[dict[str, object]]:
    """Parse the contents of an in-memory logger into JSON event dicts."""
    contents = buffer.getvalue()
    return [json.loads(line) for line in contents.splitlines() if line.strip()]


# ---------------------------------------------------------------------------
# get_progress — direct contract (already covered in test_trial.py; one extra
# case here so this file stands alone if read in isolation)
# ---------------------------------------------------------------------------


def test_get_progress_monotonic_increasing_input() -> None:
    """``get_progress`` is monotonic in ``elapsed_seconds`` for any fixed budget."""
    budget = 30.0
    previous = -1.0
    for elapsed in [0.0, 1.5, 7.5, 14.0, 29.5, 30.0, 45.0]:
        progress = get_progress(elapsed, budget)
        assert progress >= previous
        previous = progress
    assert get_progress(45.0, budget) == 1.0  # clamp


def test_get_progress_clamped_upper_bound() -> None:
    assert get_progress(30.0, 30.0) == 1.0
    assert get_progress(1_000.0, 30.0) == 1.0


# ---------------------------------------------------------------------------
# run_trial — best-decision fallback under a 30-second budget
# ---------------------------------------------------------------------------


def test_run_trial_budget_thirty_seconds_falls_back_to_best_score() -> None:
    """With a 30s budget exhausted, the loop must return the highest-scoring
    candidate seen so far — never a discard, never ``None`` if a ``keep``
    was observed."""
    candidates = _candidates(["a", "b", "c"])
    # one tick per candidate + one trailing tick for the post-loop progress log
    clock = _make_clock([0.0, 10.0, 20.0, 30.0, 30.0])

    def evaluate(candidate: Candidate) -> Decision:
        return Decision(
            candidate_id=candidate.candidate_id,
            score={"a": 0.2, "b": 1.0, "c": 0.5}[candidate.candidate_id],
            decision="keep",
        )

    result = run_trial(
        candidates,
        evaluate,
        time_budget_seconds=TIME_BUDGET,
        clock=clock,
        sleeper=None,
    )

    assert result.timed_out is True
    assert result.rounds_completed == 3
    assert result.best_candidate is not None
    assert result.best_candidate.candidate_id == "b"
    assert result.best_score == pytest.approx(1.0)
    assert result.best_decision is not None
    assert result.best_decision.candidate_id == "b"


def test_run_trial_early_completion_does_not_flag_timeout() -> None:
    """When the candidate stream is exhausted before the budget, the loop
    must return without flagging ``timed_out`` — a stable 30s fallback
    under unit-test clocks."""
    candidates = _candidates(["only"])
    clock = _make_clock([0.0, 1.0, 1.0])  # 1s elapsed, budget = 30s

    result = run_trial(
        candidates,
        lambda candidate: Decision(candidate.candidate_id, 0.8, "keep"),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
    )

    assert result.timed_out is False
    assert result.rounds_completed == 1
    assert result.best_candidate is not None


def test_run_trial_progress_is_monotonic_in_progress_log() -> None:
    """Even if the injected clock returns the same value twice, the
    ``progress_log`` returned on the ``TrialResult`` never regresses —
    this is the replayable timeline auditors rely on."""
    candidates = _candidates(["a", "b", "c", "d"])
    clock = _make_clock([0.0, 5.0, 5.0, 10.0, 15.0, 15.0])

    result = run_trial(
        candidates,
        lambda candidate: Decision(candidate.candidate_id, 0.5, "keep"),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
    )

    for previous, current in zip(result.progress_log, result.progress_log[1:]):
        assert current >= previous
    assert max(result.progress_log) == pytest.approx(0.5)


# ---------------------------------------------------------------------------
# run_trial — structured logging integration (T18)
# ---------------------------------------------------------------------------


def test_run_trial_without_logger_is_silent() -> None:
    """Backward compatibility: ``run_trial`` without a logger must not raise
    and must still return the same ``TrialResult`` shape as before."""
    candidates = _candidates(["a", "b"])
    clock = _make_clock([0.0, 5.0, 10.0, 10.0])

    result = run_trial(
        candidates,
        lambda candidate: Decision(candidate.candidate_id, 0.5, "keep"),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
    )

    assert isinstance(result, TrialResult)
    assert result.rounds_completed == 2


def test_run_trial_emits_started_round_and_budget_exhausted_events() -> None:
    """With a logger attached, the loop emits a ``trial_started`` event,
    one ``round_completed`` per candidate and a ``budget_exhausted``
    summary when the wall clock runs out."""
    buffer = io.StringIO()
    logger = stream_logger(buffer)
    candidates = _candidates(["a", "b", "c"])
    clock = _make_clock([0.0, 10.0, 20.0, 30.0, 30.0])

    result = run_trial(
        candidates,
        lambda candidate: Decision(
            candidate_id=candidate.candidate_id,
            score=float(candidate.value),
            decision="keep",
        ),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
        trial_id="trial-log-test",
        logger=logger,
    )

    events = _parse_events(buffer)
    event_names = [event["event"] for event in events]
    assert event_names[0] == "trial_started"
    round_events = [e for e in events if e["event"] == "round_completed"]
    assert len(round_events) == 3
    assert events[-1]["event"] == "budget_exhausted"

    # Every event carries the unified JSON Lines contract.
    required = ("ts", "level", "trial_id", "round", "component", "event", "payload")
    for event in events:
        for field in required:
            assert field in event, f"{field} missing from {event!r}"
        assert event["component"] == "kco.worker.trial"
        assert event["trial_id"] == "trial-log-test"

    # Final summary carries the best score we actually observed.
    summary = events[-1]["payload"]
    assert summary["timed_out"] is True
    assert summary["best_candidate_id"] == "c"  # score=c.value=2 (highest)
    assert summary["best_score"] == pytest.approx(2.0)
    assert summary["rounds_completed"] == 3

    # The loop returned the same best for assertions in regular code paths.
    assert result.best_candidate is not None
    assert result.best_candidate.candidate_id == "c"


def test_run_trial_emits_trial_completed_when_stream_runs_out_before_budget() -> None:
    """Early completion (no more candidates) emits ``trial_completed`` —
    not ``budget_exhausted``."""
    buffer = io.StringIO()
    logger = stream_logger(buffer)
    candidates = _candidates(["only"])
    clock = _make_clock([0.0, 1.0, 1.0])

    run_trial(
        candidates,
        lambda candidate: Decision(candidate.candidate_id, 0.8, "keep"),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
        trial_id="trial-early",
        logger=logger,
    )

    events = _parse_events(buffer)
    assert events[-1]["event"] == "trial_completed"
    assert events[-1]["payload"]["timed_out"] is False


def test_run_trial_emits_fast_fail_event_on_reason_fast_fail() -> None:
    """When a candidate comes back with ``reason='fast_fail'`` the loop
    short-circuits and writes a ``fast_fail`` warning — the audit trail
    can then locate the offending candidate without reading the full
    keep/discard log."""
    buffer = io.StringIO()
    logger = stream_logger(buffer)
    candidates = _candidates(["a", "b", "c"])
    clock = _make_clock([0.0, 5.0, 10.0, 10.0, 10.0])

    def evaluate(candidate: Candidate) -> Decision:
        if candidate.candidate_id == "b":
            return Decision(candidate.candidate_id, 0.0, "discard", reason="fast_fail")
        return Decision(candidate.candidate_id, 0.5, "keep")

    result = run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
        trial_id="trial-fastfail",
        logger=logger,
    )

    events = _parse_events(buffer)
    fast_fail_events = [e for e in events if e["event"] == "fast_fail"]
    assert len(fast_fail_events) == 1
    assert fast_fail_events[0]["level"] == "WARNING"
    assert fast_fail_events[0]["payload"]["candidate_id"] == "b"
    assert fast_fail_events[0]["payload"]["rounds_completed"] == 2
    assert fast_fail_events[0]["payload"]["best_candidate_id"] == "a"

    # No further events after fast_fail short-circuit.
    assert events[-1]["event"] == "fast_fail"

    assert result.rounds_completed == 2
    assert result.timed_out is False


def test_run_trial_progress_regression_logs_warning_not_raise() -> None:
    """An injected clock that returns a smaller value than the previous tick
    is logged as ``progress_regression``; the loop continues and the
    ``progress_log`` returned to the caller stays monotonic."""
    buffer = io.StringIO()
    logger = stream_logger(buffer)
    candidates = _candidates(["a", "b", "c"])
    # tick 1 elapsed=5, tick 2 elapsed=4 (regress!), tick 3 elapsed=8
    clock = _make_clock([0.0, 5.0, 4.0, 8.0, 10.0])

    result = run_trial(
        candidates,
        lambda candidate: Decision(candidate.candidate_id, 0.5, "keep"),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
        trial_id="trial-regress",
        logger=logger,
    )

    # The returned progress log is still monotonic non-decreasing.
    for previous, current in zip(result.progress_log, result.progress_log[1:]):
        assert current >= previous, f"progress regressed: {previous} -> {current}"

    events = _parse_events(buffer)
    warnings = [e for e in events if e["event"] == "progress_regression"]
    assert len(warnings) == 1
    assert warnings[0]["level"] == "WARNING"
    assert warnings[0]["payload"]["clamped_progress"] < warnings[0]["payload"]["previous_progress"]


def test_run_trial_round_completed_payload_carries_best_snapshot() -> None:
    """Each ``round_completed`` payload includes the current ``best_score``
    and ``best_candidate_id`` so the audit trail records the running best
    without needing a second pass."""
    buffer = io.StringIO()
    logger = stream_logger(buffer)
    candidates = _candidates(["a", "b", "c"])
    clock = _make_clock([0.0, 5.0, 10.0, 15.0, 15.0])

    run_trial(
        candidates,
        lambda candidate: Decision(
            candidate_id=candidate.candidate_id,
            score={"a": 0.1, "b": 0.7, "c": 0.3}[candidate.candidate_id],
            decision="keep",
        ),
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
        trial_id="trial-snapshot",
        logger=logger,
    )

    events = _parse_events(buffer)
    round_events = [e for e in events if e["event"] == "round_completed"]

    # Round 1: best is "a" with 0.1.
    assert round_events[0]["payload"]["best_candidate_id"] == "a"
    assert round_events[0]["payload"]["best_score"] == pytest.approx(0.1)

    # Round 2: best upgrades to "b" with 0.7.
    assert round_events[1]["payload"]["best_candidate_id"] == "b"
    assert round_events[1]["payload"]["best_score"] == pytest.approx(0.7)

    # Round 3: best stays "b" because "c" scored lower.
    assert round_events[2]["payload"]["best_candidate_id"] == "b"
    assert round_events[2]["payload"]["best_score"] == pytest.approx(0.7)


def test_run_trial_emits_replayable_byte_identical_lines() -> None:
    """Two runs with the same clock + candidates + logger produce the same
    bytes on disk — replayability is part of the contract."""
    candidates = _candidates(["a", "b"])

    def evaluate(candidate: Candidate) -> Decision:
        return Decision(candidate.candidate_id, 0.5, "keep")

    first_buffer = io.StringIO()
    first_logger = stream_logger(first_buffer)
    first_clock = _make_clock([0.0, 5.0, 10.0, 10.0])
    run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
        clock=first_clock,
        sleeper=None,
        trial_id="trial-replay",
        logger=first_logger,
    )

    second_buffer = io.StringIO()
    second_logger = stream_logger(second_buffer)
    second_clock = _make_clock([0.0, 5.0, 10.0, 10.0])
    run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
        clock=second_clock,
        sleeper=None,
        trial_id="trial-replay",
        logger=second_logger,
    )

    assert first_buffer.getvalue() == second_buffer.getvalue()