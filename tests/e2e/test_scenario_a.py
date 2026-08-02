"""Scenario A — typical monthly-close replay.

Spec.md MVP story 1:
    A statistician uploads a 10-node DAG + 5 source tables + 3 monthly
    closing days; one node is marked late. The trial returns within ≤30s
    with a surviving candidate whose ``unready_reads == 0``.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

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


def test_scenario_a_typical_monthly_close(monkeypatch) -> None:
    manifest_path = __import__("pathlib").Path(__file__).resolve().parents[1] / "replay" / "corpus.manifest.json"
    manifest = __import__("json").loads(manifest_path.read_text(encoding="utf-8"))

    baseline = load_baseline_dag()
    events = load_loading_events()
    corpus = build_pinned_corpus(events, manifest)

    # Mark one node late; the rest are treated as loaded.
    late_node = "NODE_AGG_DEPT_KPI"
    loading_state = build_loading_state(corpus, late_node_ids=(late_node,))

    candidates = tuple(
        candidate_for_node(
            candidate_id=f"a-{node.node_id}",
            target_node=node.node_id,
            wait_seconds=5.0,
        )
        for node in baseline.nodes
        if node.node_id != late_node
    )

    started = time.monotonic()
    result = run_chain(
        trial_id="scenario-a",
        candidates=candidates,
        baseline_dag=baseline,
        loading_state=loading_state,
        target_scheduler="airflow",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )
    elapsed = time.monotonic() - started

    assert elapsed <= TIME_BUDGET + 1.0, (
        f"trial exceeded 30s budget (elapsed={elapsed:.3f}s)"
    )
    assert result.has_surviving_candidate, "scenario A must keep at least one candidate"
    assert result.best_patch is not None, "surviving candidate must yield a plan patch"
    assert result.rounds_completed == len(candidates), (
        "every candidate should be evaluated because the deterministic clock keeps progress = 0"
    )

    # unready_reads == 0 across the surviving chain (no unready_read eliminated the best candidate).
    assert result.best_decision is not None
    assert "hard_constraint" not in result.best_decision.reason, (
        f"surviving candidate was eliminated: {result.best_decision.reason}"
    )

    # Score must be positive in this deterministic setup (punctuality=0.9, scan small).
    assert result.best_score > 0.0, (
        f"surviving candidate must have positive score (got {result.best_score})"
    )

    # plan_hash is recorded on the surviving record and matches the patch.
    surviving = next(
        record for record in result.records
        if record.candidate_id == result.best_candidate.candidate_id  # type: ignore[union-attr]
    )
    assert surviving.plan_hash == result.best_patch.plan_hash
    assert surviving.decision == "keep"
    assert surviving.unready_reads == 0

    # first_divergence_event ↔ plan_hash consistency contract:
    #   keep     → first_divergence_event is empty; plan_hash set on surviving only
    #   discard  → first_divergence_event non-empty; plan_hash must be None/empty
    # This invariant guarantees the gate never leaks a plan_hash for a discarded
    # candidate and the auditor can read a single source of truth per record.
    for record in result.records:
        if record.decision == "keep":
            assert record.first_divergence_event == "", (
                f"keep record {record.candidate_id} must not carry first_divergence_event, "
                f"got {record.first_divergence_event!r}"
            )
        elif record.decision == "discard":
            assert record.first_divergence_event, (
                f"discard record {record.candidate_id} must record first_divergence_event"
            )
            assert record.plan_hash in (None, ""), (
                f"discard record {record.candidate_id} must not carry plan_hash, "
                f"got {record.plan_hash!r}"
            )

    # Surviving record has both: empty divergence marker AND a non-empty plan_hash
    # that round-trips with the published patch.
    assert surviving.first_divergence_event == ""
    assert surviving.plan_hash, "surviving record must carry a non-empty plan_hash"
    assert len(surviving.plan_hash) == 64, "plan_hash must be a 64-char SHA-256 hex"
