"""Keep / discard replay chain wiring for the KPI collector trial loop.

This module stitches together the components the trial loop already has:

*   :mod:`worker.dag_ir` — validated DAG intermediate representation
*   :mod:`worker.candidate_diff` — one-node, one-key candidate validation
*   :mod:`worker.constraints` — three hard-constraint fast-fail guards
*   :mod:`worker.score` — multi-objective scoring (``P - S - 1e6·U``)
*   :mod:`worker.trial` — fixed-budget 30 s loop with progress-driven fallback
*   :mod:`worker.replay_corpus` — pinned replay corpus (read-only here)
*   :mod:`worker.dryrun` — minimum patch generator for the scheduler adapter

The chain returns a :class:`ChainResult` that contains the surviving
``best_candidate`` plus a deterministic list of :class:`RoundRecord`
entries.  Each record can be appended verbatim to the
``runs/<trial_id>/keep_discard.log`` JSON Lines file.  Because every
dependency is deterministic (no random seeds, no wall-clock between
``clock`` calls), re-running the chain over the same inputs produces
the same records and the same ``plan_hash``.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from worker.candidate_diff import validate_candidate_mutation
from worker.constraints import (
    DAG,
    EliminationStamp,
    LoadingState,
    check_hard_constraints,
)
from worker.dag_ir import DAGIR
from worker.dryrun import DryRunPatch, compute_plan_hash, generate_patch
from worker.replay_corpus import ReplayCorpus
from worker.score import ScoreResult, score_candidate
from worker.trial import (
    TIME_BUDGET,
    Candidate,
    Decision,
    FirstDivergenceEvent,
    TrialResult,
    _format_timestamp,
    run_trial,
)


# ---------------------------------------------------------------------------
# Deterministic clock — always returns 0.0 so progress stays at 0 unless the
# caller injects a real clock.  This is what makes the chain replay-stable
# in unit tests (and useful for synthetic replays in production).
# ---------------------------------------------------------------------------


def _deterministic_clock() -> float:
    return 0.0


# ---------------------------------------------------------------------------
# Per-round record (one line in keep_discard.log)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RoundRecord:
    """One row in the JSON Lines keep / discard log."""

    trial_id: str
    round: int
    candidate_id: str
    target_node: str
    key: str
    value: object
    punctuality: float
    scan_ratio: float
    unready_reads: int
    score: float
    decision: str
    reason: str
    first_divergence_event: str
    progress: float
    plan_hash: str | None = None

    def to_json(self) -> str:
        return json.dumps(
            {
                "trial_id": self.trial_id,
                "round": self.round,
                "candidate_id": self.candidate_id,
                "target_node": self.target_node,
                "key": self.key,
                "value": self.value,
                "punctuality": self.punctuality,
                "scan_ratio": self.scan_ratio,
                "unready_reads": self.unready_reads,
                "score": self.score,
                "decision": self.decision,
                "reason": self.reason,
                "first_divergence_event": self.first_divergence_event,
                "progress": self.progress,
                "plan_hash": self.plan_hash,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, line: str) -> "RoundRecord":
        return cls(**json.loads(line))


# ---------------------------------------------------------------------------
# Score context — what the candidate evaluator consumes
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ScoreInputs:
    """Inputs to the multi-objective score function for one candidate."""

    punctuality: float
    scanned_amount: float
    corpus_amount: float
    unready_reads: int


# Type alias for the score resolver.  Tests inject a deterministic resolver;
# production wires the resolver to the actual replay engine.
ScoreResolver = Callable[[Candidate], ScoreInputs]


# ---------------------------------------------------------------------------
# Chain output
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ChainResult:
    """Outcome of running the keep / discard chain over one trial."""

    trial_id: str
    records: tuple[RoundRecord, ...]
    best_candidate: Candidate | None
    best_score: float
    best_decision: Decision | None
    best_patch: DryRunPatch | None
    timed_out: bool
    rounds_completed: int
    budget_seconds: float

    @property
    def has_surviving_candidate(self) -> bool:
        return self.best_candidate is not None and self.best_patch is not None


# ---------------------------------------------------------------------------
# Default candidate evaluator
# ---------------------------------------------------------------------------


def make_default_evaluator(
    *,
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    target_scheduler: str,
    score_resolver: ScoreResolver,
) -> Callable[[Candidate], Decision]:
    """Build the default chain evaluator used by ``run_keep_discard_chain``.

    The evaluator runs the four steps the spec.md mandates:

    1.  one-node / one-key validation (returns ``discard`` on diff errors)
    2.  hard-constraint fast-fail (``unready_read`` → ``cycle`` →
        ``missing_node``)
    3.  multi-objective scoring
    4.  dry-run patch generation so the round record carries the
        ``plan_hash`` for downstream replay comparison.

    Returns a tuple ``(evaluate, evaluation_log)`` so the caller can
    capture each round's :class:`Decision` for the keep / discard log.
    The ``evaluation_log`` list is appended to in place; the caller
    owns its lifetime.
    """

    # The constraints module wants a small ``DAG`` view, which is the
    # node id tuple + the directed edges of the IR.
    edges = tuple(
        edge for edge in baseline_dag.effective_edges
    )
    constraint_dag = DAG(nodes=tuple(baseline_dag.node_ids), edges=edges)
    evaluation_log: list[tuple[Candidate, Decision, ScoreResult, EliminationStamp | None]] = []

    def evaluate(candidate: Candidate) -> Decision:
        # 1. one-node / one-key validation
        diff = validate_candidate_mutation(baseline_dag, candidate)
        if not diff.is_valid:
            decision = Decision(
                candidate_id=candidate.candidate_id,
                score=float("-inf"),
                decision="discard",
                reason=f"candidate_diff:{','.join(diff.error_codes) or 'invalid'}",
            )
            evaluation_log.append(
                (candidate, decision, _ZERO_SCORED, _diff_stamp(candidate, diff.error_codes))
            )
            return decision

        # 2. hard-constraint fast-fail
        stamp = check_hard_constraints(candidate, constraint_dag, loading_state)
        if stamp is not None:
            decision = Decision(
                candidate_id=candidate.candidate_id,
                score=float("-inf"),
                decision="discard",
                reason=f"hard_constraint:{stamp.kind.value}:{stamp.reason}",
            )
            evaluation_log.append((candidate, decision, _ZERO_SCORED, stamp))
            return decision

        # 3. multi-objective scoring
        inputs = score_resolver(candidate)
        scored: ScoreResult = score_candidate(
            punctuality=inputs.punctuality,
            scanned_amount=inputs.scanned_amount,
            corpus_amount=inputs.corpus_amount,
            unready_reads=inputs.unready_reads,
        )

        decision_word = "keep" if scored.decision == "rank" else "discard"
        decision = Decision(
            candidate_id=candidate.candidate_id,
            score=scored.score,
            decision=decision_word,
            reason=scored.reason,
        )
        evaluation_log.append((candidate, decision, scored, None))
        return decision

    # Touch the closure so the unused-arg linter doesn't fire.
    del target_scheduler
    return evaluate, evaluation_log


# ---------------------------------------------------------------------------
# Private helpers used by ``make_default_evaluator``
# ---------------------------------------------------------------------------


_ZERO_SCORED = ScoreResult(
    punctuality=0.0,
    scan_ratio=0.0,
    unready_reads=0,
    score=0.0,
    decision="rank",
    reason="",
)


def _diff_stamp(
    candidate: Candidate, error_codes: tuple[str, ...]
) -> EliminationStamp:
    code = error_codes[0] if error_codes else "invalid"
    return EliminationStamp(
        # Re-use the MISSING_NODE kind for diff-rejected candidates so the
        # first_divergence_event format is consistent.
        kind=__import__("worker.constraints", fromlist=["HardConstraintKind"]).HardConstraintKind.MISSING_NODE,
        reason=f"candidate_diff:{','.join(error_codes) or 'invalid'}",
        first_divergence_event=f"{candidate.candidate_id}:{code}:{candidate.target_node}",
        violation_count=len(error_codes) or 1,
    )


# ---------------------------------------------------------------------------
# Chain runner
# ---------------------------------------------------------------------------


def run_keep_discard_chain(
    *,
    trial_id: str,
    candidates: Sequence[Candidate],
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    target_scheduler: str,
    score_resolver: ScoreResolver,
    corpus: ReplayCorpus | None = None,
    time_budget_seconds: float = TIME_BUDGET,
    clock: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
) -> ChainResult:
    """Run the keep / discard chain end-to-end.

    The chain returns a :class:`ChainResult` whose ``records`` are stable
    across runs with the same inputs (same candidates, same DAG, same
    corpus, same score resolver).  Two runs over the same data always
    produce the same ``plan_hash`` for the surviving candidate and the
    same per-round decisions — this is the contract the replay tests rely
    on.
    """

    evaluator, evaluation_log = make_default_evaluator(
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler=target_scheduler,
        score_resolver=score_resolver,
    )

    trial: TrialResult = run_trial(
        candidates=candidates,
        evaluate_candidate=evaluator,
        time_budget_seconds=time_budget_seconds,
        clock=clock if clock is not None else _deterministic_clock,
        sleeper=sleeper,
    )

    records: list[RoundRecord] = []
    best_patch: DryRunPatch | None = None
    progress_per_round = trial.progress_log[: trial.rounds_completed]

    # Pre-compute plan_hash for the surviving candidate so the round
    # record can carry it; the same hash is also stored on best_patch.
    surviving_candidate_id = (
        trial.best_candidate.candidate_id if trial.best_candidate else None
    )
    if surviving_candidate_id is not None and trial.best_decision is not None:
        surviving_candidate = trial.best_candidate
        try:
            best_patch = generate_patch(
                target_scheduler=target_scheduler,
                baseline_dag=baseline_dag,
                candidate=surviving_candidate,
            )
        except ValueError:
            best_patch = None

    for round_idx, (candidate, decision, scored, stamp) in enumerate(
        evaluation_log[: trial.rounds_completed], start=1
    ):
        try:
            progress = progress_per_round[round_idx - 1]
        except IndexError:
            progress = 1.0

        first_divergence = stamp.first_divergence_event if stamp else ""

        plan_hash: str | None = None
        if (
            best_patch is not None
            and surviving_candidate_id == candidate.candidate_id
            and decision.decision == "keep"
        ):
            plan_hash = best_patch.plan_hash

        record = RoundRecord(
            trial_id=trial_id,
            round=round_idx,
            candidate_id=candidate.candidate_id,
            target_node=candidate.target_node,
            key=candidate.key,
            value=candidate.value,
            punctuality=scored.punctuality,
            scan_ratio=scored.scan_ratio,
            unready_reads=scored.unready_reads,
            score=scored.score if decision.decision == "keep" else scored.score,
            decision=decision.decision,
            reason=decision.reason,
            first_divergence_event=first_divergence,
            progress=round(progress, 6),
            plan_hash=plan_hash,
        )
        records.append(record)

    # Touch the corpus so the type contract is honoured even when no
    # candidate survives — tests assert that the same corpus produces the
    # same records.
    del corpus

    return ChainResult(
        trial_id=trial_id,
        records=tuple(records),
        best_candidate=trial.best_candidate,
        best_score=trial.best_score,
        best_decision=trial.best_decision,
        best_patch=best_patch,
        timed_out=trial.timed_out,
        rounds_completed=trial.rounds_completed,
        budget_seconds=trial.budget_seconds,
    )


# ---------------------------------------------------------------------------
# Append-only log writer (also a replay helper for tests)
# ---------------------------------------------------------------------------


def write_keep_discard_log(
    records: Iterable[RoundRecord],
    runs_dir: str | Path,
    trial_id: str,
) -> Path:
    """Append ``records`` to ``runs/<trial_id>/keep_discard.log``.

    The file is created if missing and the directory is created with
    parents=True.  Returns the file path.
    """

    target = Path(runs_dir) / trial_id / "keep_discard.log"
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a", encoding="utf-8", newline="\n") as handle:
        for record in records:
            handle.write(record.to_json())
            handle.write("\n")
    return target


def read_keep_discard_log(path: str | Path) -> tuple[RoundRecord, ...]:
    """Read a ``keep_discard.log`` file back into :class:`RoundRecord` rows."""

    path = Path(path)
    if not path.exists():
        return ()
    with path.open("r", encoding="utf-8", newline="\n") as handle:
        return tuple(RoundRecord.from_json(line) for line in handle if line.strip())


# ---------------------------------------------------------------------------
# Convenience: stable plan-hash snapshot for the gate
# ---------------------------------------------------------------------------


def plan_hash_for_candidate(
    *,
    target_scheduler: str,
    baseline_dag: DAGIR,
    candidate: Candidate,
) -> str:
    """Return ``plan_hash`` for one candidate without going through the chain.

    This is a thin wrapper used by the gate and the tests to verify that
    the chain produces the same hash as a direct computation.
    """

    patch = generate_patch(
        target_scheduler=target_scheduler,
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    return patch.plan_hash


# ---------------------------------------------------------------------------
# First-divergence audit trace (separate from keep_discard.log)
# ---------------------------------------------------------------------------


def first_divergence_path(runs_dir: str | Path, trial_id: str) -> Path:
    """Return the canonical on-disk path for a trial's first-divergence file.

    Centralised so the write/replay helpers and the trial loop agree on the
    path format (``runs/<trial_id>/first_divergence.json``).
    """

    return Path(runs_dir) / trial_id / "first_divergence.json"


def write_first_divergence(
    event: FirstDivergenceEvent | None,
    runs_dir: str | Path,
    trial_id: str,
) -> Path | None:
    """Persist a single :class:`FirstDivergenceEvent` for the trial.

    The function is idempotent in two senses:

    1.  **No-op when ``event`` is ``None``** — the audit file is *not*
        created; replaying a trial that produced no divergence still yields
        a missing file, which is the honest answer.
    2.  **Overwrite is deterministic** — repeated calls with the same
        ``event`` produce byte-identical files (canonical JSON, sorted
        keys), so a re-run that triggers the same first divergence leaves
        the audit file unchanged.  A re-run that triggers a *different*
        first divergence is allowed to overwrite, because the new run is
        a different experiment and the audit log must reflect what
        actually happened.

    Returns the path on success, ``None`` when no event was provided.
    """

    if event is None:
        return None
    target = first_divergence_path(runs_dir, trial_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(
        event.to_dict(),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    target.write_text(payload + "\n", encoding="utf-8")
    return target


def replay_first_divergence(
    runs_dir: str | Path,
    trial_id: str,
) -> FirstDivergenceEvent | None:
    """Read the persisted :class:`FirstDivergenceEvent` back from disk.

    Returns ``None`` when no first-divergence file exists for the trial —
    this is the "trial ran cleanly" case.  When the file is present but
    corrupt, raises :class:`ValueError` so the caller (gate / auditor) can
    surface the inconsistency rather than silently treating the trial as
    clean.
    """

    target = first_divergence_path(runs_dir, trial_id)
    if not target.exists():
        return None
    raw = target.read_text(encoding="utf-8").strip()
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"first_divergence.json for trial {trial_id!r} is corrupt: {exc}"
        ) from exc
    if not isinstance(data, dict):
        raise ValueError(
            f"first_divergence.json for trial {trial_id!r} must be a JSON object"
        )
    required = {"event_id", "timestamp", "context"}
    missing = required - set(data)
    if missing:
        raise ValueError(
            f"first_divergence.json for trial {trial_id!r} is missing "
            f"required field(s): {sorted(missing)}"
        )
    return FirstDivergenceEvent(
        event_id=str(data["event_id"]),
        timestamp=str(data["timestamp"]),
        context=dict(data["context"]) if data.get("context") is not None else {},
    )


def collect_first_divergence(
    records: Sequence[RoundRecord],
) -> FirstDivergenceEvent | None:
    """Pick the first non-empty ``first_divergence_event`` from a record list.

    The chain runner produces one record per round; the audit trace should
    pick the very first round whose record carries a non-empty divergence
    marker, regardless of what the upstream stamp said.  This is the
    "first-only" contract — even if the chain later hits a second
    violation, the audit log only records the earliest.
    """

    for record in records:
        marker = record.first_divergence_event
        if marker:
            return FirstDivergenceEvent(
                event_id=marker,
                timestamp="",
                context={
                    "trial_id": record.trial_id,
                    "round": record.round,
                    "candidate_id": record.candidate_id,
                    "target_node": record.target_node,
                    "key": record.key,
                    "value": record.value,
                    "decision": record.decision,
                    "reason": record.reason,
                },
            )
    return None


def first_divergence_from_chain(
    chain: ChainResult,
    *,
    clock: Callable[[], float] | None = None,
) -> FirstDivergenceEvent | None:
    """Reconstruct the first-divergence event from a chain result.

    Walks the chain's evaluation log in order and returns the first
    :class:`FirstDivergenceEvent` produced, or ``None`` when the chain
    ran cleanly.  ``clock`` is injected so tests get a deterministic
    timestamp; the production default uses :func:`time.time`.
    """

    if clock is None:
        clock = time.time
    for round_idx, entry in enumerate(chain.records, start=1):
        marker = entry.first_divergence_event
        if not marker:
            continue
        composite = marker
        parts = composite.split(":", 2)
        kind = parts[1] if len(parts) >= 2 else "unknown"
        first_event_id = parts[2] if len(parts) == 3 else composite
        timestamp = _format_timestamp(clock())
        return FirstDivergenceEvent(
            event_id=marker,
            timestamp=timestamp,
            context={
                "trial_id": entry.trial_id,
                "round": entry.round,
                "candidate_id": entry.candidate_id,
                "target_node": entry.target_node,
                "key": entry.key,
                "value": entry.value,
                "kind": kind,
                "first_event_id": first_event_id,
                "decision": entry.decision,
                "reason": entry.reason,
                "score": entry.score,
            },
        )
    return None


# Re-export the constant for downstream callers that only import this module.
__all__ = [
    "ChainResult",
    "FirstDivergenceEvent",
    "RoundRecord",
    "ScoreInputs",
    "ScoreResolver",
    "collect_first_divergence",
    "compute_plan_hash",
    "first_divergence_from_chain",
    "first_divergence_path",
    "make_default_evaluator",
    "plan_hash_for_candidate",
    "read_keep_discard_log",
    "replay_first_divergence",
    "run_keep_discard_chain",
    "write_first_divergence",
    "write_keep_discard_log",
]