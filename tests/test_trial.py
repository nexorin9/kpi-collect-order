from __future__ import annotations

from collections.abc import Iterable

import pytest

from worker.trial import (
    Candidate,
    Decision,
    TIME_BUDGET,
    TrialResult,
    get_progress,
    get_progress_multiplier,
    run_trial,
)


def _make_clock(seconds_sequence: list[float]):
    """Return a (clock, advances) pair; ``advances()`` ticks the clock forward."""
    iterator = iter(seconds_sequence)

    def clock() -> float:
        try:
            return next(iterator)
        except StopIteration:
            return seconds_sequence[-1] if seconds_sequence else 0.0

    return clock


def _candidates(ids: Iterable[str]) -> list[Candidate]:
    return [
        Candidate(candidate_id=cid, target_node=f"node-{cid}", key="wait_seconds", value=index)
        for index, cid in enumerate(ids)
    ]


# ---------------------------------------------------------------------------
# get_progress / get_progress_multiplier — direct contract checks
# ---------------------------------------------------------------------------


def test_get_progress_clamps_at_one() -> None:
    assert get_progress(0.0, 30.0) == 0.0
    assert get_progress(15.0, 30.0) == 0.5
    assert get_progress(30.0, 30.0) == 1.0
    assert get_progress(45.0, 30.0) == 1.0  # clamped


def test_get_progress_rejects_invalid_inputs() -> None:
    with pytest.raises(ValueError):
        get_progress(10.0, 0.0)
    with pytest.raises(ValueError):
        get_progress(-1.0, 30.0)


def test_get_progress_multiplier_matches_reference_shape() -> None:
    # Mirrors train.py get_lr_multiplier(progress) exactly.
    assert get_progress_multiplier(0.0) == 1.0  # WARMUP_RATIO == 0 → returns 1.0
    assert get_progress_multiplier(0.25) == 1.0  # steady-state (< 1.0 - 0.5)
    # 0.5 boundary: cooldown branch starts here.
    # cooldown = (1 - 0.74) / 0.5 = 0.52, result = 0.52 + 0.48 * 0.0 = 0.52
    assert get_progress_multiplier(0.74) == pytest.approx(0.52)
    # 0.95: cooldown = (1 - 0.95) / 0.5 = 0.1, result = 0.1 + 0.9 * 0.0 = 0.1
    assert get_progress_multiplier(0.95) == pytest.approx(0.1)


# ---------------------------------------------------------------------------
# run_trial — budget boundary, progress monotonicity, best-decision fallback
# ---------------------------------------------------------------------------


def test_run_trial_returns_best_decision_when_budget_runs_out() -> None:
    candidates = _candidates(["a", "b", "c"])
    # clock ticks once per iteration + once after the loop (final progress log)
    clock = _make_clock([0.0, 10.0, 20.0, 30.0, 30.0])

    def evaluate(candidate: Candidate) -> Decision:
        # Best score is "b" at 1.0; "c" at 0.5 should NOT override it.
        return Decision(
            candidate_id=candidate.candidate_id,
            score={"a": 0.2, "b": 1.0, "c": 0.5}[candidate.candidate_id],
            decision="keep",
        )

    result = run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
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


def test_run_trial_progress_is_monotonic_non_decreasing() -> None:
    # Even if the clock returns the same value twice, progress never regresses.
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
        assert current >= previous, f"progress regressed: {previous} -> {current}"
    assert max(result.progress_log) == pytest.approx(0.5)


def test_run_trial_completes_early_when_budget_not_exhausted() -> None:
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
    assert result.best_candidate.candidate_id == "only"


def test_run_trial_fast_fail_short_circuits_loop() -> None:
    """A discard with reason='fast_fail' ends the trial immediately, mirroring
    ``train.py``'s ``if math.isnan(loss) or loss > 100: exit(1)`` branch."""
    candidates = _candidates(["a", "b", "c", "d"])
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
    )

    assert result.rounds_completed == 2  # "a" then "b" → fast_fail exit
    assert result.best_candidate is not None
    assert result.best_candidate.candidate_id == "a"
    assert result.timed_out is False


def test_run_trial_falls_back_to_best_when_all_candidates_rejected() -> None:
    """If every candidate is rejected, the loop still returns a best of None
    and timed_out reflects the budget state."""
    candidates = _candidates(["a", "b"])
    clock = _make_clock([0.0, 10.0, 20.0, 30.0, 30.0])

    def evaluate(candidate: Candidate) -> Decision:
        return Decision(candidate.candidate_id, -1.0, "discard", reason="rejected")

    result = run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
        clock=clock,
        sleeper=None,
    )

    assert result.best_candidate is None
    assert result.best_score == float("-inf")
    assert result.timed_out is True
    assert result.rounds_completed == 2


def test_run_trial_validates_budget() -> None:
    with pytest.raises(ValueError):
        run_trial(
            _candidates(["a"]),
            lambda candidate: Decision(candidate.candidate_id, 0.0, "keep"),
            time_budget_seconds=0.0,
        )


def test_default_time_budget_is_thirty_seconds() -> None:
    # Spec.md MVP budget is 30 seconds; the constant must not drift silently.
    assert TIME_BUDGET == 30.0


def test_run_trial_is_replayable_with_same_input() -> None:
    """Re-running with the same clock + candidates yields the same best score."""
    candidates = _candidates(["a", "b", "c"])

    def evaluate(candidate: Candidate) -> Decision:
        return Decision(candidate.candidate_id, float(candidate.value), "keep")

    first_clock = _make_clock([0.0, 10.0, 20.0, 30.0, 30.0])
    second_clock = _make_clock([0.0, 10.0, 20.0, 30.0, 30.0])

    first = run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
        clock=first_clock,
        sleeper=None,
    )
    second = run_trial(
        candidates,
        evaluate,
        time_budget_seconds=30.0,
        clock=second_clock,
        sleeper=None,
    )

    assert first.best_score == second.best_score
    assert first.rounds_completed == second.rounds_completed
    assert first.timed_out == second.timed_out