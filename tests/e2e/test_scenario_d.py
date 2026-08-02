"""Scenario D — multi-scheduler adapter consistency.

Spec.md MVP story 4:
    Same replay corpus + DAG over Airflow and DolphinScheduler adapters
    must produce identical ``score`` and ``decision`` per round (the only
    allowed difference is the ``target_scheduler`` field and the patch's
    ``op``-specific payload).
"""

from __future__ import annotations

import json
from pathlib import Path

from worker.trial import TIME_BUDGET, Candidate

from tests.e2e._e2e_fixture import (
    build_loading_state,
    build_pinned_corpus,
    candidate_for_node,
    load_baseline_dag,
    load_loading_events,
    run_chain,
    scoring_resolver,
)


def test_scenario_d_multi_scheduler_consistency() -> None:
    manifest = json.loads(
        (Path(__file__).resolve().parents[1] / "replay" / "corpus.manifest.json").read_text(
            encoding="utf-8"
        )
    )
    baseline = load_baseline_dag()
    events = load_loading_events()
    corpus = build_pinned_corpus(events, manifest)
    loading_state = build_loading_state(corpus)

    candidates = tuple(
        candidate_for_node(
            candidate_id=f"d-{node.node_id}",
            target_node=node.node_id,
            wait_seconds=12.0,
        )
        for node in baseline.nodes
    )

    airflow_result = run_chain(
        trial_id="scenario-d-airflow",
        candidates=candidates,
        baseline_dag=baseline,
        loading_state=loading_state,
        target_scheduler="airflow",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )
    dolphinscheduler_result = run_chain(
        trial_id="scenario-d-dolphinscheduler",
        candidates=candidates,
        baseline_dag=baseline,
        loading_state=loading_state,
        target_scheduler="dolphinscheduler",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )

    assert airflow_result.has_surviving_candidate
    assert dolphinscheduler_result.has_surviving_candidate

    airflow_records = airflow_result.records
    dolphinscheduler_records = dolphinscheduler_result.records
    assert len(airflow_records) == len(dolphinscheduler_records), (
        "both adapters must evaluate the same number of candidates"
    )

    # Per-round score and decision parity — the adapter must not affect
    # the keep / discard decision in this deterministic setup.
    for a_record, d_record in zip(airflow_records, dolphinscheduler_records):
        assert a_record.candidate_id == d_record.candidate_id
        assert a_record.target_node == d_record.target_node
        assert a_record.key == d_record.key
        assert a_record.value == d_record.value
        assert a_record.score == d_record.score, (
            f"score drift on {a_record.candidate_id}: {a_record.score} vs {d_record.score}"
        )
        assert a_record.decision == d_record.decision, (
            f"decision drift on {a_record.candidate_id}: "
            f"{a_record.decision} vs {d_record.decision}"
        )
        assert a_record.reason == d_record.reason, (
            f"reason drift on {a_record.candidate_id}: "
            f"{a_record.reason!r} vs {d_record.reason!r}"
        )
        assert a_record.first_divergence_event == d_record.first_divergence_event

    # Best candidate parity.
    assert airflow_result.best_candidate == dolphinscheduler_result.best_candidate
    assert airflow_result.best_score == dolphinscheduler_result.best_score

    # Patch plan_hash parity is allowed only for the AIRFLOW vs DOLPHINSCHEDULER
    # field — payload structure must be identical otherwise.
    assert airflow_result.best_patch is not None
    assert dolphinscheduler_result.best_patch is not None
    assert (
        airflow_result.best_patch.target_scheduler
        == "airflow"
    )
    assert (
        dolphinscheduler_result.best_patch.target_scheduler
        == "dolphinscheduler"
    )
    assert airflow_result.best_patch.op == dolphinscheduler_result.best_patch.op
    assert airflow_result.best_patch.payload == dolphinscheduler_result.best_patch.payload
    assert airflow_result.best_patch.requires_signoff == dolphinscheduler_result.best_patch.requires_signoff

    # plan_hash MUST differ because target_scheduler is part of the hash seed.
    assert (
        airflow_result.best_patch.plan_hash
        != dolphinscheduler_result.best_patch.plan_hash
    ), "plan_hash is intentionally target-scheduler-aware so drift is detectable"


def test_scenario_d_unknown_scheduler_records_note_degradation() -> None:
    """A scheduler that the adapters don't yet implement must not break the chain.

    The unsupported-stub returns a degradation marker rather than aborting
    the keep/discard loop — the score and decision must still be recorded.
    """
    from worker.trial import Candidate

    manifest = json.loads(
        (Path(__file__).resolve().parents[1] / "replay" / "corpus.manifest.json").read_text(
            encoding="utf-8"
        )
    )
    baseline = load_baseline_dag()
    events = load_loading_events()
    corpus = build_pinned_corpus(events, manifest)
    loading_state = build_loading_state(corpus)

    cand = Candidate(
        candidate_id="d-unsupported",
        target_node="NODE_LOAD_NURSE_RECORD",
        key="wait_seconds",
        value=8.0,
    )
    result = run_chain(
        trial_id="scenario-d-tds",
        candidates=(cand,),
        baseline_dag=baseline,
        loading_state=loading_state,
        target_scheduler="tds",  # not implemented in the adapter registry
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )
    assert result.records, "chain must still record the candidate even for unsupported schedulers"
    assert result.has_surviving_candidate, "record must remain a keep"
    assert result.best_patch is not None
    assert result.best_patch.target_scheduler == "tds"
