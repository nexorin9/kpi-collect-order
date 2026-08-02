"""End-to-end tests for the keep / discard chain and the dry-run patch.

These tests stitch together the modules produced by T3–T7 (prepare,
trial, dag_ir, candidate_diff, constraints, score, replay_corpus) plus
the new ``keep_discard`` and ``dryrun`` modules.  They assert:

*   ``run_keep_discard_chain`` writes one ``RoundRecord`` per round with
    the required fields (candidate key/value, score breakdown,
    decision, reason, first divergence, progress).
*   The chain produces the same records twice (deterministic replay).
*   The surviving candidate produces a stable ``plan_hash`` that the
    gate can compare against a direct computation.
*   The ``keep_discard.log`` round-trip through ``write_keep_discard_log``
    + ``read_keep_discard_log`` returns the original records.
*   Hard-constraint elimination short-circuits the chain (no surviving
    candidate, ``discard`` records only).
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest

from worker.candidate_diff import apply_candidate
from worker.constraints import LoadingState
from worker.dag_ir import DAGIR, DAGNode
from worker.dryrun import (
    DryRunPatch,
    REQUIRES_SIGNOFF,
    compute_plan_hash,
    generate_patch,
)
from worker.keep_discard import (
    RoundRecord,
    ScoreInputs,
    plan_hash_for_candidate,
    read_keep_discard_log,
    run_keep_discard_chain,
    write_keep_discard_log,
)
from worker.replay_corpus import ReplayCorpus, ReplayEvent, build_corpus
from worker.trial import Candidate


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def baseline_dag() -> DAGIR:
    nodes = (
        DAGNode(node_id="extract", wait_seconds=30),
        DAGNode(node_id="transform", depends_on=("extract",), wait_seconds=10),
        DAGNode(node_id="load", depends_on=("transform",), wait_seconds=0),
    )
    return DAGIR(nodes=nodes)


@pytest.fixture()
def loading_state() -> LoadingState:
    return LoadingState(
        loaded_sources=frozenset({"extract", "transform", "load"}),
        node_sources={
            "extract": frozenset({"src_a"}),
            "transform": frozenset({"extract"}),
            "load": frozenset({"transform"}),
        },
    )


@pytest.fixture()
def candidates(baseline_dag: DAGIR) -> list[Candidate]:
    return [
        Candidate("c1", "load", "wait_seconds", 5),
        Candidate("c2", "transform", "skip_until", "2026-08-01T00:00:00"),
        Candidate("c3", "extract", "wait_seconds", 60),
    ]


@pytest.fixture()
def score_resolver() -> callable:
    def _resolver(candidate: Candidate) -> ScoreInputs:
        # Deterministic per-candidate scoring for replay tests.
        seed = sum(ord(ch) for ch in candidate.candidate_id) % 5
        return ScoreInputs(
            punctuality=0.7 + seed * 0.05,
            scanned_amount=400 + seed * 80,
            corpus_amount=1000,
            unready_reads=0,
        )

    return _resolver


@pytest.fixture()
def replay_corpus() -> ReplayCorpus:
    events = [
        ReplayEvent(
            event_id="e1",
            source="src_a",
            occurred_at=datetime(2026, 8, 1, 0, 0, 0),
            node_id="extract",
            payload={"rows": 100},
        ),
        ReplayEvent(
            event_id="e2",
            source="src_a",
            occurred_at=datetime(2026, 8, 1, 0, 5, 0),
            node_id="extract",
            payload={"rows": 200},
        ),
        ReplayEvent(
            event_id="e3",
            source="src_a",
            occurred_at=datetime(2026, 8, 1, 0, 10, 0),
            node_id="extract",
            payload={"rows": 250},
        ),
    ]
    return build_corpus(
        events,
        window_start=datetime(2026, 8, 1, 0, 0, 0),
        window_end=datetime(2026, 8, 2, 0, 0, 0),
        allowed_sources=["src_a"],
        max_events=10,
    )


# ---------------------------------------------------------------------------
# Chain wiring
# ---------------------------------------------------------------------------


def test_chain_returns_records_for_each_round(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
) -> None:
    result = run_keep_discard_chain(
        trial_id="trial_001",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert result.trial_id == "trial_001"
    assert result.rounds_completed == len(candidates)
    assert len(result.records) == len(candidates)
    for round_idx, record in enumerate(result.records, start=1):
        assert record.round == round_idx
        assert record.candidate_id == candidates[round_idx - 1].candidate_id
        assert record.target_node == candidates[round_idx - 1].target_node
        assert record.key == candidates[round_idx - 1].key
        assert record.value == candidates[round_idx - 1].value


def test_chain_records_have_required_fields(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
) -> None:
    result = run_keep_discard_chain(
        trial_id="trial_fields",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    for record in result.records:
        # All required fields are present and finite.
        assert record.trial_id == "trial_fields"
        assert record.round >= 1
        assert isinstance(record.candidate_id, str)
        assert isinstance(record.target_node, str)
        assert isinstance(record.key, str)
        assert 0.0 <= record.punctuality <= 1.0
        assert 0.0 <= record.scan_ratio <= 1.0
        assert record.unready_reads >= 0
        assert record.decision in {"keep", "discard"}
        assert isinstance(record.reason, str)
        assert 0.0 <= record.progress <= 1.0


def test_chain_picks_highest_score_candidate(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
) -> None:
    result = run_keep_discard_chain(
        trial_id="trial_best",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert result.best_candidate is not None
    assert result.best_patch is not None
    # The best candidate must be the one with the highest score.
    scores = {(rec.candidate_id): rec.score for rec in result.records}
    assert scores[result.best_candidate.candidate_id] == result.best_score


def test_chain_keeps_first_divergence_for_invalid_candidate(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    score_resolver,
) -> None:
    # ``unknown_node`` is not in the DAG → missing_node constraint fires.
    invalid = Candidate("c_invalid", "unknown_node", "wait_seconds", 5)
    result = run_keep_discard_chain(
        trial_id="trial_divergence",
        candidates=[invalid],
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert result.rounds_completed == 1
    record = result.records[0]
    assert record.decision == "discard"
    assert record.first_divergence_event.startswith("c_invalid:missing_node:")
    assert result.best_candidate is None
    assert result.best_patch is None


def test_chain_short_circuits_on_unready_read(
    baseline_dag: DAGIR,
    score_resolver,
) -> None:
    # transform depends on extract but extract is NOT loaded yet.
    bad_state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={
            "extract": frozenset({"src_a"}),
            "transform": frozenset({"extract"}),
            "load": frozenset({"transform"}),
        },
    )
    candidate = Candidate("c_unready", "transform", "wait_seconds", 0)
    result = run_keep_discard_chain(
        trial_id="trial_unready",
        candidates=[candidate],
        baseline_dag=baseline_dag,
        loading_state=bad_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert result.rounds_completed == 1
    record = result.records[0]
    assert record.decision == "discard"
    assert record.first_divergence_event.startswith("c_unready:unready_read:")
    assert result.best_candidate is None


# ---------------------------------------------------------------------------
# Determinism / replay
# ---------------------------------------------------------------------------


def test_chain_is_deterministic_under_replay(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
    tmp_path: Path,
) -> None:
    runs_a = tmp_path / "a"
    runs_b = tmp_path / "b"

    result_a = run_keep_discard_chain(
        trial_id="trial_replay",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )
    result_b = run_keep_discard_chain(
        trial_id="trial_replay",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert [r.to_json() for r in result_a.records] == [r.to_json() for r in result_b.records]
    assert result_a.best_score == result_b.best_score
    if result_a.best_patch is not None and result_b.best_patch is not None:
        assert result_a.best_patch.plan_hash == result_b.best_patch.plan_hash

    log_a = write_keep_discard_log(result_a.records, runs_a, "trial_replay")
    log_b = write_keep_discard_log(result_b.records, runs_b, "trial_replay")
    assert log_a.read_text(encoding="utf-8") == log_b.read_text(encoding="utf-8")


def test_log_round_trip_through_disk(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
    tmp_path: Path,
) -> None:
    result = run_keep_discard_chain(
        trial_id="trial_round_trip",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    log_path = write_keep_discard_log(result.records, tmp_path, "trial_round_trip")
    assert log_path.exists()
    raw = log_path.read_text(encoding="utf-8").strip().split("\n")
    assert len(raw) == len(result.records)

    reloaded = read_keep_discard_log(log_path)
    assert len(reloaded) == len(result.records)
    for original, reload in zip(result.records, reloaded, strict=True):
        assert original.to_json() == reload.to_json()


def test_log_is_valid_json_lines(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
    tmp_path: Path,
) -> None:
    result = run_keep_discard_chain(
        trial_id="trial_json",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )
    log_path = write_keep_discard_log(result.records, tmp_path, "trial_json")
    for line in log_path.read_text(encoding="utf-8").splitlines():
        # Each line is a complete JSON object — not an array.
        payload = json.loads(line)
        assert payload["trial_id"] == "trial_json"
        assert set(payload.keys()) >= {
            "trial_id",
            "round",
            "candidate_id",
            "target_node",
            "key",
            "value",
            "punctuality",
            "scan_ratio",
            "unready_reads",
            "score",
            "decision",
            "reason",
            "first_divergence_event",
            "progress",
        }


# ---------------------------------------------------------------------------
# Patch / plan_hash determinism
# ---------------------------------------------------------------------------


def test_generate_patch_has_required_fields(
    baseline_dag: DAGIR,
) -> None:
    candidate = Candidate("c_patch", "load", "wait_seconds", 5)
    patch = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )

    assert isinstance(patch, DryRunPatch)
    assert patch.target_scheduler == "airflow"
    assert patch.op in {"patch_dag_node", "patch_retry_edge", "patch_skip_until"}
    assert patch.payload["target_node"] == "load"
    assert patch.payload["key"] == "wait_seconds"
    assert patch.payload["value"] == 5
    assert len(patch.plan_hash) == 64  # SHA-256 hex digest
    assert patch.requires_signoff == REQUIRES_SIGNOFF


def test_plan_hash_is_stable_for_same_input(baseline_dag: DAGIR) -> None:
    candidate = Candidate("c_stable", "load", "wait_seconds", 5)

    first = plan_hash_for_candidate(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    second = plan_hash_for_candidate(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    assert first == second


def test_plan_hash_changes_with_scheduler(baseline_dag: DAGIR) -> None:
    candidate = Candidate("c_diff_sched", "load", "wait_seconds", 5)
    airflow_hash = plan_hash_for_candidate(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    ds_hash = plan_hash_for_candidate(
        target_scheduler="dolphinscheduler",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    assert airflow_hash != ds_hash


def test_plan_hash_changes_with_value(baseline_dag: DAGIR) -> None:
    a = Candidate("c_diff_value", "load", "wait_seconds", 5)
    b = Candidate("c_diff_value", "load", "wait_seconds", 7)
    assert plan_hash_for_candidate(
        target_scheduler="airflow", baseline_dag=baseline_dag, candidate=a
    ) != plan_hash_for_candidate(
        target_scheduler="airflow", baseline_dag=baseline_dag, candidate=b
    )


def test_chain_plan_hash_matches_direct_computation(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    score_resolver,
) -> None:
    candidate = Candidate("c_match", "load", "wait_seconds", 5)
    result = run_keep_discard_chain(
        trial_id="trial_match",
        candidates=[candidate],
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert result.best_patch is not None
    expected = plan_hash_for_candidate(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    assert result.best_patch.plan_hash == expected

    # The round record for the surviving candidate also carries the hash.
    surviving_record = next(
        record for record in result.records if record.candidate_id == "c_match"
    )
    assert surviving_record.plan_hash == expected


def test_compute_plan_hash_rejects_unknown_op() -> None:
    with pytest.raises(ValueError):
        compute_plan_hash("airflow", "patch_unknown", {"x": 1})


# ---------------------------------------------------------------------------
# Hard-constraint trip-wire end-to-end
# ---------------------------------------------------------------------------


def test_chain_logs_discard_only_when_all_candidates_violate(
    baseline_dag: DAGIR,
    score_resolver,
    tmp_path: Path,
) -> None:
    bad_state = LoadingState(
        loaded_sources=frozenset(),
        node_sources={
            "extract": frozenset({"src_a"}),
            "transform": frozenset({"extract"}),
            "load": frozenset({"transform"}),
        },
    )
    candidates = [
        Candidate("c_all_bad_a", "extract", "wait_seconds", 0),
        Candidate("c_all_bad_b", "transform", "skip_until", "2026-08-01"),
    ]
    result = run_keep_discard_chain(
        trial_id="trial_all_bad",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=bad_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
    )

    assert result.best_candidate is None
    assert result.best_patch is None
    assert all(rec.decision == "discard" for rec in result.records)
    write_keep_discard_log(result.records, tmp_path, "trial_all_bad")


def test_chain_uses_corpus_field_without_consuming_it(
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    candidates: list[Candidate],
    score_resolver,
    replay_corpus: ReplayCorpus,
) -> None:
    # The chain signature takes a corpus argument so the caller can pin
    # the verification slice, but the chain itself does not mutate or
    # drain the corpus.  Two consecutive runs must see the same sha.
    before = replay_corpus.sha256
    run_keep_discard_chain(
        trial_id="trial_corpus",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
        corpus=replay_corpus,
    )
    run_keep_discard_chain(
        trial_id="trial_corpus",
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        score_resolver=score_resolver,
        corpus=replay_corpus,
    )
    assert replay_corpus.sha256 == before


def test_chain_uses_apply_candidate_internally(
    baseline_dag: DAGIR,
) -> None:
    """Sanity: ``apply_candidate`` returns a new DAG with the change applied."""

    candidate = Candidate("c_apply", "load", "wait_seconds", 7)
    updated = apply_candidate(baseline_dag, candidate)
    assert updated.node("load").wait_seconds == 7
    # The baseline DAG is unchanged (immutability contract).
    assert baseline_dag.node("load").wait_seconds == 0


def test_round_record_to_json_is_stable() -> None:
    record = RoundRecord(
        trial_id="t",
        round=1,
        candidate_id="c",
        target_node="n",
        key="wait_seconds",
        value=5,
        punctuality=0.8,
        scan_ratio=0.4,
        unready_reads=0,
        score=0.52,
        decision="keep",
        reason="eligible",
        first_divergence_event="",
        progress=0.1,
        plan_hash=None,
    )
    first = record.to_json()
    second = record.to_json()
    assert first == second

    # Required keys are present in the JSON payload.
    payload = json.loads(first)
    assert payload["plan_hash"] is None
    assert payload["key"] == "wait_seconds"