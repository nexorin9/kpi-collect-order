"""Scenario E — offline replay against the baseline.

Spec.md MVP story 5:
    Run the chain over ``tests/replay/loading_events.csv`` and verify the
    metrics stay within 5% of the manual baseline.  This test is what CI
    runs every time the seed or scoring function changes.
"""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any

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


def _load_baseline() -> dict[str, Any]:
    path = Path(__file__).resolve().parents[1] / "baselines" / "baseline.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _metrics(records: tuple) -> dict[str, float]:
    if not records:
        return {
            "candidates_evaluated": 0,
            "kept_candidates": 0,
            "discarded_candidates": 0,
            "punctuality_average": 0.0,
            "scanned_amount_average": 0.0,
            "score_average": 0.0,
            "max_unready_reads": 0,
        }
    kept = [r for r in records if r.decision == "keep"]
    scanned = [r.scan_ratio for r in kept] or [r.scan_ratio for r in records]
    punctuality = [r.punctuality for r in kept] or [r.punctuality for r in records]
    scores = [r.score for r in kept] or [r.score for r in records]
    return {
        "candidates_evaluated": len(records),
        "kept_candidates": sum(1 for r in records if r.decision == "keep"),
        "discarded_candidates": sum(1 for r in records if r.decision == "discard"),
        "punctuality_average": sum(punctuality) / len(punctuality),
        "scanned_amount_average": sum(scanned) / len(scanned),
        "score_average": sum(scores) / len(scores),
        "max_unready_reads": max((r.unready_reads for r in records), default=0),
    }


def _delta_pct(baseline_value: float, current_value: float) -> float:
    if math.isclose(baseline_value, 0.0):
        return 0.0 if math.isclose(current_value, 0.0) else 100.0
    return abs(current_value - baseline_value) / max(abs(baseline_value), 1e-9) * 100.0


def test_scenario_e_baseline_parity() -> None:
    baseline = _load_baseline()
    manifest = json.loads(
        (Path(__file__).resolve().parents[1] / "replay" / "corpus.manifest.json").read_text(
            encoding="utf-8"
        )
    )
    expect_candidates = baseline["candidates_evaluated"]
    tol = baseline["tolerance_pct"]

    dag = load_baseline_dag()
    events = load_loading_events()
    corpus = build_pinned_corpus(events, manifest)

    # Mirror the baseline run: load every node with no late sources and the
    # same score resolver defaults.
    loading_state = build_loading_state(corpus)
    candidates = tuple(
        candidate_for_node(
            candidate_id=f"e-{node.node_id}",
            target_node=node.node_id,
            wait_seconds=10.0,
        )
        for node in dag.nodes
    )
    assert len(candidates) == expect_candidates, (
        f"candidate count drift: {len(candidates)} vs baseline {expect_candidates}"
    )

    result = run_chain(
        trial_id="scenario-e",
        candidates=candidates,
        baseline_dag=dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )
    metrics = _metrics(result.records)
    assert metrics["candidates_evaluated"] == expect_candidates
    assert metrics["discarded_candidates"] == baseline["discarded_candidates"]
    assert metrics["max_unready_reads"] == baseline["max_unready_reads"]

    # Map test-side metric names onto baseline keys.
    metric_map = {
        "kept_candidates": metrics["kept_candidates"],
        "punctuality_average": metrics["punctuality_average"],
        "scan_ratio_average": metrics["scanned_amount_average"],
        "score_average": metrics["score_average"],
    }
    for key in baseline["metric_keys"]:
        delta = _delta_pct(baseline[key], metric_map[key])
        assert delta <= tol, (
            f"baseline drift on {key}: baseline={baseline[key]} current={metric_map[key]} "
            f"delta={delta:.2f}% (tolerance={tol}%)"
        )

    # Best plan_hash is deterministic — equality is required, not a tolerance.
    assert result.best_patch is not None
    assert result.best_patch.plan_hash == baseline["best_plan_hash"], (
        f"plan_hash drift: baseline={baseline['best_plan_hash']} "
        f"current={result.best_patch.plan_hash}"
    )

    # Replay determinism: rerunning the same scenario produces the same
    # plan_hash for the best candidate.
    replay = run_chain(
        trial_id="scenario-e",
        candidates=candidates,
        baseline_dag=dag,
        loading_state=loading_state,
        target_scheduler="airflow",
        corpus=corpus,
        score_resolver=scoring_resolver(corpus_amount=float(len(corpus.events))),
        time_budget_seconds=TIME_BUDGET,
    )
    assert replay.best_patch is not None
    assert result.best_patch.plan_hash == replay.best_patch.plan_hash, (
        "scenario E must be replay-deterministic on the same input"
    )

    # Log the observed run for future baseline comparisons.
    runs_dir = Path(__file__).resolve().parents[2] / "runs" / "scenario-e"
    runs_dir.mkdir(parents=True, exist_ok=True)
    (runs_dir / "metrics.json").write_text(
        json.dumps(
            {
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "metrics": metrics,
                "baseline": {key: baseline[key] for key in baseline["metric_keys"]},
                "delta_pct": {
                    key: _delta_pct(baseline[key], metric_map[key])
                    for key in baseline["metric_keys"]
                },
                "best_plan_hash": result.best_patch.plan_hash,
            },
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )
