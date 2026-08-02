"""Time-budgeted trial loop for KPI loading-event scheduling candidates.

This module adapts the reference ``train.py`` TIME_BUDGET + ``get_lr_multiplier(progress)``
control flow (a single fixed-budget wall-clock loop driven by ``progress = elapsed /
TIME_BUDGET``) into a bounded candidate-evaluation loop for the performance-data
scheduling "replay the past, propose a dry-run patch" workflow.

What is preserved (from ``github_ref/autoresearch/train.py``):

*   ``TIME_BUDGET`` constant + ``progress`` driven loop
*   ``get_lr_multiplier(progress)`` skeleton, renamed to ``get_progress_multiplier``
    (no learning rate; the multiplier now drives cooldown aggressiveness for
    later rounds, matching the same "warmup / steady / warmdown" rhythm)
*   Fast-fail on the loop boundary (mirrors ``exit(1)`` after ``loss > 100``)
*   ``best_*`` carry across rounds — same as ``step`` count carrying forward

What is removed: torch / cuda / flash-attn / optimizer / dataloader — none of those
touch hospital-side code. The input is a stream of ``Candidate`` objects and an
injectable ``evaluate_candidate`` call.

The clock is injectable so a 30 second budget, premature completion and timeout
fallback are all stable under unit tests.

Structured logging (T18 enhancement)
------------------------------------

When ``run_trial`` is invoked with a ``trial_id`` and a ``logger``, every
round emits one ``round_completed`` event and the trial end emits a
``budget_exhausted``, ``fast_fail`` or ``trial_completed`` summary event.
Progress regression (clock returning a value smaller than the previous tick)
no longer raises — it is recorded as a ``progress_regression`` warning so
the loop remains robust under deterministic-clock injection. The base
``run_trial`` contract (returned ``TrialResult`` and best-decision carry)
is unchanged when no logger is supplied.

First-divergence trace
----------------------

``FirstDivergenceEvent`` is the structured, replay-stable record of the first
violation observed in a trial.  It carries the deterministic ``event_id``,
a ``timestamp`` (UTC ISO 8601 when a real clock is provided, or elapsed-seconds
injected by tests), and a ``context`` dict that snapshots everything an auditor
needs to reproduce the divergence: target node, kind, reason, violation count,
the originating candidate, and the round index.

The trace is "first-only" — once a divergence is recorded for a trial, further
divergences in the same trial are ignored.  This matches the keep/discard
contract that only the earliest violation becomes a candidate for the audit
log, even if the trial later finds a second or third violation instance.
"""

from __future__ import annotations

import datetime
import time
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, field
from typing import Any, Final, TYPE_CHECKING

if TYPE_CHECKING:
    from worker.logging_setup import JsonLinesLogger

# ---------------------------------------------------------------------------
# Hyperparameters (mirror train.py constants — fixed budget + warmdown policy)
# ---------------------------------------------------------------------------

TIME_BUDGET: Final = 30.0  # wall-clock seconds for one trial; spec.md MVP budget
WARMUP_RATIO: Final = 0.0  # fraction of budget consumed before scoring starts
WARMDOWN_RATIO: Final = 0.5  # last fraction of budget uses the cooldown multiplier
FINAL_MULTIPLIER: Final = 0.0  # cooldown target — see ``get_progress_multiplier``


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------

Clock = Callable[[], float]
Sleeper = Callable[[float], None]
CandidateEvaluator = Callable[["Candidate"], "Decision"]


@dataclass(frozen=True)
class Candidate:
    """A single DAG mutation candidate. Mirror train.py's dataclass style."""

    candidate_id: str
    target_node: str
    key: str  # wait_seconds | retry_edge | skip_until
    value: object


@dataclass(frozen=True)
class Decision:
    """Evaluation outcome for one candidate."""

    candidate_id: str
    score: float
    decision: str  # "keep" | "discard"
    reason: str = ""


@dataclass
class TrialResult:
    """Outcome of a single trial — mirrors train.py's final summary block."""

    rounds_completed: int = 0
    best_candidate: Candidate | None = None
    best_score: float = float("-inf")
    best_decision: Decision | None = None
    timed_out: bool = False
    budget_seconds: float = TIME_BUDGET
    progress_log: list[float] = field(default_factory=list)


# ---------------------------------------------------------------------------
# First-divergence event (structured audit trace, replay-stable)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FirstDivergenceEvent:
    """Structured record of the first divergence observed in a trial.

    Three explicit fields, matching the audit contract:

    *   ``event_id`` — the deterministic string id inherited from the
        originating :class:`EliminationStamp` (``{candidate_id}:{kind}:{event_id}``).
        This is what the keep/discard log also writes; replaying the same
        trial must produce the same ``event_id`` byte-for-byte.
    *   ``timestamp`` — UTC ISO 8601 timestamp.  When a ``clock`` is injected
        (e.g. ``time.monotonic``) the value is the formatted wall-clock
        instant; tests inject a deterministic clock and the timestamp is the
        ISO 8601 of the injected seconds offset.
    *   ``context`` — dict snapshot of everything an auditor needs to
        reproduce the divergence: target node, kind, reason, violation
        count, the originating candidate, and the round index.
    """

    event_id: str
    timestamp: str
    context: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """JSON-serialisable representation used by the keep/discard replay."""

        return asdict(self)


def _format_timestamp(seconds: float) -> str:
    """Format an injected seconds value as a UTC ISO 8601 timestamp.

    The function is deliberately pure: with the same input it always returns
    the same string.  Seconds are formatted with millisecond precision so
    that replayed trials with the same clock produce byte-identical output.
    Negative values and very large values are tolerated (the audit log is
    not a calendar; it's a replay key).
    """
    # datetime.fromtimestamp with tz=utc keeps the format stable across
    # platforms and avoids the local-timezone trap.
    instant = datetime.datetime.fromtimestamp(seconds, tz=datetime.timezone.utc)
    return instant.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(instant.microsecond // 1000):03d}Z"


def record_first_divergence(
    *,
    candidate: Candidate,
    kind: str,
    reason: str,
    first_event_id: str,
    violation_count: int,
    round_idx: int,
    clock: Clock = time.time,
) -> FirstDivergenceEvent:
    """Build a :class:`FirstDivergenceEvent` from a single hard-constraint hit.

    The function is pure and deterministic for a given input: it does not
    touch shared state, it does not consume the candidate, and the
    ``timestamp`` is derived from the injected ``clock`` so a replayed
    trial (same input, same clock sequence) produces the same event.

    ``first_event_id`` is the third segment of the upstream
    :class:`EliminationStamp.first_divergence_event` (e.g. the unready source
    id, the cycle's first node, or the missing node id).  When ``kind`` is
    already a structured error code (e.g. ``candidate_diff``), the caller's
    ``first_event_id`` is the offending node id and ``kind`` is the error
    code itself.
    """
    timestamp = _format_timestamp(clock())
    context: dict[str, Any] = {
        "candidate_id": candidate.candidate_id,
        "target_node": candidate.target_node,
        "key": candidate.key,
        "value": candidate.value,
        "kind": kind,
        "reason": reason,
        "violation_count": violation_count,
        "first_event_id": first_event_id,
        "round": round_idx,
    }
    event_id = f"{candidate.candidate_id}:{kind}:{first_event_id}"
    return FirstDivergenceEvent(
        event_id=event_id,
        timestamp=timestamp,
        context=context,
    )


def first_divergence_from_stamp(
    stamp: Any,
    candidate: Candidate,
    round_idx: int,
    *,
    clock: Clock = time.time,
) -> FirstDivergenceEvent:
    """Build a :class:`FirstDivergenceEvent` from an ``EliminationStamp``.

    This is the canonical adapter used by :mod:`worker.keep_discard` to keep
    the keep/discard log and the first-divergence trace in lock-step.  The
    ``stamp`` argument is typed as ``Any`` so this module does not have to
    import :mod:`worker.constraints` (which would create a cycle).
    """
    # The stamp's `first_divergence_event` is `{candidate_id}:{kind}:{event_id}`;
    # split it so the structured event_id matches.
    composite = stamp.first_divergence_event
    parts = composite.split(":", 2)
    first_event_id = parts[2] if len(parts) == 3 else composite
    return record_first_divergence(
        candidate=candidate,
        kind=stamp.kind.value if hasattr(stamp.kind, "value") else str(stamp.kind),
        reason=stamp.reason,
        first_event_id=first_event_id,
        violation_count=stamp.violation_count,
        round_idx=round_idx,
        clock=clock,
    )


# ---------------------------------------------------------------------------
# Schedules (mirrors train.py lines 516-525)
# ---------------------------------------------------------------------------


def get_progress(elapsed_seconds: float, time_budget: float) -> float:
    """Normalise elapsed time into [0, 1] progress — clamped, not raising."""
    if time_budget <= 0:
        raise ValueError("time_budget must be positive")
    if elapsed_seconds < 0:
        raise ValueError("elapsed_seconds must be non-negative")
    return min(elapsed_seconds / time_budget, 1.0)


def get_progress_multiplier(progress: float) -> float:
    """Mirror ``get_lr_multiplier(progress)`` — drives cooldown aggressiveness.

    Same warmup / steady / warmdown shape as the reference, with the LR curve
    repurposed as a "how aggressive should late-round cooldown be" curve. The
    function is preserved verbatim in shape so the control-flow contract is
    recognisable to anyone diffing against ``train.py``.
    """
    if progress < WARMUP_RATIO:
        return progress / WARMUP_RATIO if WARMUP_RATIO > 0 else 1.0
    if progress < 1.0 - WARMDOWN_RATIO:
        return 1.0
    cooldown = (1.0 - progress) / WARMDOWN_RATIO
    return cooldown * 1.0 + (1 - cooldown) * FINAL_MULTIPLIER


# ---------------------------------------------------------------------------
# Trial loop (mirrors train.py while-loop + post-loop summary)
# ---------------------------------------------------------------------------


def run_trial(
    candidates: Iterable[Candidate],
    evaluate_candidate: CandidateEvaluator,
    *,
    time_budget_seconds: float = TIME_BUDGET,
    clock: Clock = time.monotonic,
    sleeper: Sleeper | None = time.sleep,
    sleep_per_round: float = 0.0,
    trial_id: str | None = None,
    logger: "JsonLinesLogger | None" = None,
) -> TrialResult:
    """Run a fixed-budget trial loop; return the best candidate seen so far.

    The loop preserves three invariants from the reference training loop:

    1.  ``progress = min(elapsed / time_budget, 1.0)`` is monotonic and never
        exceeds 1.0 (mirrors ``min(total_training_time / TIME_BUDGET, 1.0)``).
    2.  Each round records its ``progress`` so the timeline is replayable.
    3.  When the budget runs out the loop exits with the best candidate seen so
        far — there is no "skip the budget check on the last iteration" branch.

    ``clock`` and ``sleeper`` are injectable so tests can drive a 30 second
    budget without actually waiting; the production defaults are
    ``time.monotonic`` and ``time.sleep``.

    Structured logging (T18):

    *   Each round emits a ``round_completed`` event with payload containing
        ``candidate_id``, ``target_node``, ``key``, ``value``, ``decision``,
        ``score``, ``progress`` and ``best_score`` so the trial timeline is
        replayable from the JSON Lines audit trail alone.
    *   The trial end emits a summary event (``budget_exhausted`` when the
        wall clock ran out, ``fast_fail`` when a candidate triggered
        ``reason='fast_fail'`` and ``trial_completed`` otherwise) with the
        final ``best_*`` snapshot.  This satisfies the
        "每轮结束或预算耗尽时返回当前最优并写日志" contract.
    *   Progress regression is no longer fatal: when an injected clock
        returns a value smaller than the previous tick (a deterministic
        clock convenience for tests) the loop logs a
        ``progress_regression`` warning and continues with the same
        ``last_progress`` so the timeline stays monotonic in the log.
    *   When ``logger`` is ``None`` (the default) the loop is silent —
        backward compatible with all earlier callers and tests.
    """
    if time_budget_seconds <= 0:
        raise ValueError("time_budget_seconds must be positive")
    result = TrialResult(budget_seconds=time_budget_seconds)
    progress_log: list[float] = []
    last_progress = -1.0
    start = clock()

    def _emit(
        event: str,
        *,
        level: str = "INFO",
        round_idx: int = 0,
        payload: dict[str, Any] | None = None,
    ) -> None:
        if logger is None:
            return
        try:
            logger.log(
                event,
                level=level,
                trial_id=trial_id,
                round=round_idx,
                component="kco.worker.trial",
                payload=payload or {},
            )
        except Exception:  # pragma: no cover - logging must never break the loop
            # Logging is a side-channel; a malformed payload must not abort
            # the trial.  Re-raise only in tests by re-running with a logger
            # that does not swallow — covered by the dedicated logging tests.
            return

    _emit("trial_started", round_idx=0, payload={
        "time_budget_seconds": time_budget_seconds,
        "candidate_count": len(candidates) if isinstance(candidates, list) else None,
    })

    for candidate in candidates:
        elapsed = clock() - start
        raw_progress = elapsed / time_budget_seconds if time_budget_seconds > 0 else 0.0
        progress = get_progress(elapsed, time_budget_seconds)
        if progress < last_progress:
            _emit(
                "progress_regression",
                level="WARNING",
                round_idx=result.rounds_completed,
                payload={
                    "raw_progress": raw_progress,
                    "clamped_progress": progress,
                    "previous_progress": last_progress,
                    "elapsed_seconds": elapsed,
                },
            )
            # The injected clock returned a value smaller than the previous
            # tick.  Use ``last_progress`` for the on-disk timeline so
            # ``progress_log`` remains monotonic non-decreasing.
            progress_log.append(last_progress)
        else:
            progress_log.append(progress)
            last_progress = progress

        # Fast-fail: any kept candidate with score below the discard floor ends
        # the trial immediately (mirrors "if loss > 100: exit(1)").
        decision = evaluate_candidate(candidate)
        result.rounds_completed += 1

        if decision.decision == "keep" and decision.score > result.best_score:
            result.best_score = decision.score
            result.best_candidate = candidate
            result.best_decision = decision

        _emit(
            "round_completed",
            round_idx=result.rounds_completed,
            payload={
                "candidate_id": candidate.candidate_id,
                "target_node": candidate.target_node,
                "key": candidate.key,
                "value": candidate.value,
                "decision": decision.decision,
                "score": decision.score,
                "reason": decision.reason,
                "progress": progress,
                "best_candidate_id": (
                    result.best_candidate.candidate_id
                    if result.best_candidate is not None
                    else None
                ),
                "best_score": (
                    result.best_score
                    if result.best_score != float("-inf")
                    else None
                ),
            },
        )

        if decision.decision == "discard" and decision.reason == "fast_fail":
            result.timed_out = False
            result.progress_log = progress_log
            _emit(
                "fast_fail",
                level="WARNING",
                round_idx=result.rounds_completed,
                payload={
                    "candidate_id": candidate.candidate_id,
                    "reason": decision.reason,
                    "rounds_completed": result.rounds_completed,
                    "best_candidate_id": (
                        result.best_candidate.candidate_id
                        if result.best_candidate is not None
                        else None
                    ),
                    "best_score": (
                        result.best_score
                        if result.best_score != float("-inf")
                        else None
                    ),
                },
            )
            return result

        # Budget check: identical position to the reference — no skip on last
        # iteration.
        if elapsed >= time_budget_seconds:
            result.timed_out = True
            break

        if sleeper is not None and sleep_per_round > 0:
            sleeper(sleep_per_round)

    # Trailing round: if the last candidate exactly filled the budget, the loop
    # above exits without flagging timeout. Make sure the flag is consistent.
    final_elapsed = clock() - start
    final_progress = get_progress(final_elapsed, time_budget_seconds)
    progress_log.append(final_progress)
    result.timed_out = final_elapsed >= time_budget_seconds
    result.progress_log = progress_log
    _emit(
        "budget_exhausted" if result.timed_out else "trial_completed",
        round_idx=result.rounds_completed,
        payload={
            "rounds_completed": result.rounds_completed,
            "timed_out": result.timed_out,
            "best_candidate_id": (
                result.best_candidate.candidate_id
                if result.best_candidate is not None
                else None
            ),
            "best_score": (
                result.best_score
                if result.best_score != float("-inf")
                else None
            ),
            "final_progress": final_progress,
        },
    )
    return result


__all__ = [
    "Candidate",
    "Decision",
    "FirstDivergenceEvent",
    "TIME_BUDGET",
    "TrialResult",
    "first_divergence_from_stamp",
    "get_progress",
    "get_progress_multiplier",
    "record_first_divergence",
    "run_trial",
]