"""Scenario C — double-sign gate (statistician + ops) refuses partial approval.

Spec.md MVP story 3:
    The statistician clicks "approve dry-run" but ops has not signed yet
    → promote returns 403.  Both signatures + a matching ``plan_hash``
    are required to reach the APPROVED state.  Drift between the dry-run
    ``plan_hash`` and the promote call must be detected.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from worker.gate import (
    GateError,
    GateRecord,
    GateState,
    attach_plan_hash,
    can_promote,
    promote,
    sign,
)
from worker.trial import TIME_BUDGET

from tests.e2e._e2e_fixture import (
    build_loading_state,
    build_pinned_corpus,
    candidate_for_node,
    load_baseline_dag,
    load_loading_events,
    run_chain,
    scoring_resolver,
)


@pytest.fixture()
def patch_and_record(monkeypatch) -> tuple[str, "GateRecord", object]:
    """Generate a real plan_hash + create a fresh GateRecord pinned to it."""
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
            candidate_id=f"c-{node.node_id}",
            target_node=node.node_id,
            wait_seconds=10.0,
        )
        for node in baseline.nodes
    )
    result = run_chain(
        trial_id="scenario-c",
        candidates=candidates,
        baseline_dag=baseline,
        loading_state=loading_state,
        target_scheduler="airflow",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )
    assert result.has_surviving_candidate, "scenario C requires a surviving candidate"
    plan_hash = result.best_patch.plan_hash  # type: ignore[union-attr]
    record = GateRecord(trial_id="scenario-c")
    attach_plan_hash(record, plan_hash)
    return plan_hash, record, result


def test_scenario_c_double_sign_gate(patch_and_record) -> None:
    plan_hash, record, _result = patch_and_record

    # 1) Without any signatures, promote is rejected.
    with pytest.raises(GateError, match="missing signoff"):
        promote(record, plan_hash)
    assert record.state == GateState.DRAFT
    assert not can_promote(record, plan_hash)

    # 2) Only statistician signed → still rejected (state advances once).
    sign(record, "statistician", signed_at_ms=1)
    with pytest.raises(GateError, match="missing signoff"):
        promote(record, plan_hash)
    assert record.state == GateState.STATISTICIAN_SIGNED

    # 3) Out-of-order or duplicate signatures are refused.
    with pytest.raises(GateError, match="duplicate statistician"):
        sign(record, "statistician", signed_at_ms=2)

    # 4) Ops signed → APPROVED, promote succeeds with matching plan_hash.
    sign(record, "ops", signed_at_ms=3)
    assert record.state == GateState.APPROVED
    assert can_promote(record, plan_hash)
    promote(record, plan_hash)  # must not raise

    # 5) plan_hash drift between dry-run approval and the eventual promote
    #    call is rejected (mirrors the 403 path in the Go gate).
    record_after = GateRecord(trial_id="scenario-c")
    attach_plan_hash(record_after, "tampered-plan-hash")
    sign(record_after, "statistician", signed_at_ms=4)
    sign(record_after, "ops", signed_at_ms=5)
    assert record_after.state == GateState.APPROVED
    assert not can_promote(record_after, plan_hash)
    with pytest.raises(GateError, match="plan_hash drift"):
        promote(record_after, plan_hash)


def test_scenario_c_op_signs_first_is_allowed(patch_and_record) -> None:
    """Either signing order is accepted as long as both roles sign before
    promote — matches the Go gate's symmetry."""
    _plan_hash, record, _result = patch_and_record
    sign(record, "ops", signed_at_ms=1)
    sign(record, "statistician", signed_at_ms=2)
    assert record.state == GateState.APPROVED
    signoff_count = sum(
        1 for entry in record.sign_records if entry.role in ("statistician", "ops")
    )
    assert signoff_count == 2
