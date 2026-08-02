"""Scenario B — unready_read hard-constraint elimination and best fallback.

Spec.md MVP story 2:
    Candidate A reduces ``wait_seconds`` of a downstream node to 0 so it
    reads from a source that is not yet loaded. The chain stamps the
    elimination on round 4, then falls back to the best candidate kept
    before it (round 3).  The log is replay-stable.
"""

from __future__ import annotations

import json
from pathlib import Path

from worker.keep_discard import read_keep_discard_log, write_keep_discard_log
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


def test_scenario_b_unready_constraint_eliminates_and_falls_back(
    tmp_path: Path,
    monkeypatch,
) -> None:
    manifest = json.loads(
        (Path(__file__).resolve().parents[1] / "replay" / "corpus.manifest.json").read_text(
            encoding="utf-8"
        )
    )
    baseline = load_baseline_dag()
    events = load_loading_events()
    corpus = build_pinned_corpus(events, manifest)

    # Mark one source as unready so the node that depends on it is flagged.
    late_source = "SOURCE_LAB_RESULT"
    loading_state = build_loading_state(corpus, late_sources=(late_source,))

    # Target the loading node that directly reads from the late source — a
    # wait_seconds mutation that drops the wait still triggers unready_read
    # elimination because the source is missing from loaded_sources.
    late_node = "NODE_LOAD_LAB_RESULT"
    bad_candidate = Candidate(
        candidate_id="bad-zero-wait",
        target_node=late_node,
        key="wait_seconds",
        # Baseline wait_seconds=0.0 — pick a different value (60s) so the
        # diff check registers an actual one-field change.
        value=60.0,
    )

    # Three acceptable candidates before the bad one to lock in a "current best".
    safe_candidates = tuple(
        candidate_for_node(
            candidate_id=f"safe-{node.node_id}",
            target_node=node.node_id,
            wait_seconds=15.0,
        )
        for node in baseline.nodes
        if node.node_id != late_node
    )

    candidates = safe_candidates + (bad_candidate,)

    result = run_chain(
        trial_id="scenario-b",
        candidates=candidates,
        baseline_dag=baseline,
        loading_state=loading_state,
        target_scheduler="airflow",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )

    log_path = write_keep_discard_log(
        result.records, runs_dir=tmp_path, trial_id="scenario-b"
    )

    # 1) The bad candidate must be eliminated with an unready_read stamp.
    bad_record = next(
        record for record in result.records
        if record.candidate_id == bad_candidate.candidate_id
    )
    assert bad_record.decision == "discard", bad_record.reason
    assert bad_record.reason.startswith("hard_constraint:unready_read"), bad_record.reason
    assert bad_record.first_divergence_event.startswith("bad-zero-wait:unready_read"), (
        bad_record.first_divergence_event
    )

    # 2) The best surviving candidate must pre-date the bad one (per round order
    #    in the safe set), and the chain must NOT have replaced it with the bad one.
    assert result.has_surviving_candidate, "scenario B must still keep a current-best candidate"
    surviving = result.best_candidate  # type: ignore[assignment]
    assert surviving.candidate_id != bad_candidate.candidate_id
    assert surviving.candidate_id in {cand.candidate_id for cand in safe_candidates}

    # 3) Replay stability: reading the log back yields identical records.
    replayed = read_keep_discard_log(log_path)
    assert tuple(replayed) == result.records, (
        "keep / discard log must be replay-stable"
    )
    # Plan_hash of the safe fallback must equal the patch plan_hash.
    assert (
        bad_record.plan_hash is None
        or bad_record.plan_hash == ""
        or bad_record.decision == "discard"
    ), (
        "discarded candidates must never carry a plan_hash; the gate would otherwise leak it"
    )

    # 4) first_divergence_event ↔ plan_hash consistency contract:
    #    keep    → first_divergence_event empty; plan_hash set on surviving only
    #    discard → first_divergence_event non-empty; plan_hash must be None/empty
    # The bad candidate's first_divergence_event encodes the violating kind and
    # the offending source so the auditor can re-derive the rejection.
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

    # Bad record specifics: divergence marker format `<cid>:<kind>:<offender>` and
    # an empty plan_hash — together they signal "rejected at constraint gate".
    assert bad_record.first_divergence_event.startswith("bad-zero-wait:unready_read:"), (
        f"first_divergence_event format drift: {bad_record.first_divergence_event!r}"
    )
    assert bad_record.plan_hash in (None, ""), (
        f"discarded record must never carry plan_hash: {bad_record.plan_hash!r}"
    )

    # Surviving (safe) record has an empty divergence marker AND a non-empty
    # plan_hash that round-trips with the published patch.
    safe_surviving_record = next(
        record for record in result.records
        if record.candidate_id == result.best_candidate.candidate_id  # type: ignore[union-attr]
    )
    assert safe_surviving_record.first_divergence_event == ""
    assert safe_surviving_record.plan_hash, (
        "safe surviving record must carry a non-empty plan_hash"
    )
    assert safe_surviving_record.plan_hash == result.best_patch.plan_hash
    assert len(safe_surviving_record.plan_hash) == 64
