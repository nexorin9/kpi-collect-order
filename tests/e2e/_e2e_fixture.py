"""Shared fixture for end-to-end scenario tests.

Loads the seeded deterministic corpus under ``tests/replay/`` (created by
``scripts/seed_replay.py``) and exposes a tiny surface used by every
scenario module so the wire-up stays uniform and replay-stable.
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final

from worker.candidate_diff import apply_candidate
from worker.constraints import LoadingState
from worker.dag_ir import DAGIR
from worker.dryrun import generate_patch
from worker.keep_discard import (
    ChainResult,
    ScoreInputs,
    ScoreResolver,
    run_keep_discard_chain,
)
from worker.replay_corpus import ReplayCorpus, ReplayEvent, build_corpus, load_csv
from worker.trial import Candidate, Decision


REPLAY_DIR: Final = Path(__file__).resolve().parent.parent / "replay"


def _read_manifest() -> dict[str, Any]:
    path = REPLAY_DIR / "corpus.manifest.json"
    return json.loads(path.read_text(encoding="utf-8"))


def load_baseline_dag() -> DAGIR:
    """Load ``tests/replay/sample_dag.json`` into a validated :class:`DAGIR`."""
    payload = json.loads((REPLAY_DIR / "sample_dag.json").read_text(encoding="utf-8"))
    return DAGIR.from_mapping(payload)


def load_loading_events() -> tuple[ReplayEvent, ...]:
    """Load the desensitized loading events emitted by ``seed_replay.py``."""
    path = REPLAY_DIR / "loading_events.csv"
    if not path.exists():
        raise FileNotFoundError(
            f"missing {path}; run `python scripts/seed_replay.py` first"
        )
    return load_csv(path)


def manifest_path() -> Path:
    return REPLAY_DIR / "corpus.manifest.json"


def build_pinned_corpus(
    events: tuple[ReplayEvent, ...],
    manifest: dict[str, Any],
) -> ReplayCorpus:
    """Pin the corpus per the manifest's window + validation slice."""
    window = manifest["windows"]["training_window"]
    return build_corpus(
        events,
        window_start=datetime.fromisoformat(window["start"].replace("Z", "+00:00")),
        window_end=datetime.fromisoformat(window["end"].replace("Z", "+00:00")),
        allowed_sources=manifest["allowed_sources"],
        max_events=manifest["max_events"],
        validation_event_ids=window["validation_event_ids"],
    )


def build_loading_state(
    corpus: ReplayCorpus,
    *,
    late_node_ids: tuple[str, ...] = (),
    late_sources: tuple[str, ...] = (),
) -> LoadingState:
    """Mirror the loading state the chain would observe at trial time.

    Each source listed in ``late_sources`` (or that flows into a node in
    ``late_node_ids``) is registered as *known but not yet loaded* — i.e.
    it appears in ``node_sources`` so ``unready_read`` elimination can
    fire, but it is missing from ``loaded_sources``.  This mirrors how the
    real chain observes an in-flight monthly close.
    """
    loaded: set[str] = set()
    node_to_sources: dict[str, set[str]] = defaultdict(set)
    late_node_set = set(late_node_ids)
    late_source_set = set(late_sources)
    for event in corpus.events:
        # Always map the node → source relation so unready_read has data.
        node_to_sources[event.node_id].add(event.source)
        # Loaded sources drop any entry tied to a late node or late source.
        if event.node_id in late_node_set or event.source in late_source_set:
            continue
        loaded.add(event.source)
    return LoadingState(
        loaded_sources=frozenset(loaded),
        node_sources={node: frozenset(srcs) for node, srcs in node_to_sources.items()},
    )


def scoring_resolver(
    *,
    corpus_amount: float,
    scanning_overhead_per_candidate: float = 50.0,
    punctuality_baseline: float = 0.9,
) -> ScoreResolver:
    """Return a deterministic score resolver.

    Each candidate mutates ``wait_seconds`` by a small amount; the resolver
    treats candidates that *reduce* the scanned amount as better (and keeps
    punctuality stable across the chain).  ``unready_reads`` is supplied by
    the caller via a wrapping closure.
    """

    def resolve(candidate: Candidate) -> ScoreInputs:
        # Deterministic scanned amount: candidates targeting earlier nodes
        # scan less — keep this simple and reproducible.
        scanned = scanning_overhead_per_candidate
        if candidate.key == "wait_seconds":
            try:
                waited = float(candidate.value)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                waited = 0.0
            scanned = max(scanned - waited, 1.0)
        return ScoreInputs(
            punctuality=punctuality_baseline,
            scanned_amount=scanned,
            corpus_amount=corpus_amount,
            unready_reads=0,
        )

    return resolve


def run_chain(
    *,
    trial_id: str,
    candidates: tuple[Candidate, ...],
    baseline_dag: DAGIR,
    loading_state: LoadingState,
    target_scheduler: str,
    corpus: ReplayCorpus,
    score_resolver: ScoreResolver | None = None,
    time_budget_seconds: float = 30.0,
) -> ChainResult:
    """Convenience wrapper that runs the full chain end to end."""
    return run_keep_discard_chain(
        trial_id=trial_id,
        candidates=candidates,
        baseline_dag=baseline_dag,
        loading_state=loading_state,
        target_scheduler=target_scheduler,
        score_resolver=score_resolver or scoring_resolver(corpus_amount=float(len(corpus.events))),
    )


def candidate_for_node(
    *,
    candidate_id: str,
    target_node: str,
    wait_seconds: float = 5.0,
) -> Candidate:
    """Build one ``wait_seconds`` candidate for the given node."""
    return Candidate(
        candidate_id=candidate_id,
        target_node=target_node,
        key="wait_seconds",
        value=wait_seconds,
    )


def dryrun_for(node_id: str, baseline_dag: DAGIR, wait_seconds: float) -> Candidate:
    """Build a ``Candidate`` and validate against the baseline DAG."""
    candidate = Candidate(
        candidate_id=f"cand-{node_id}",
        target_node=node_id,
        key="wait_seconds",
        value=wait_seconds,
    )
    apply_candidate(baseline_dag, candidate)
    return candidate


__all__ = [
    "REPLAY_DIR",
    "build_loading_state",
    "build_pinned_corpus",
    "candidate_for_node",
    "dryrun_for",
    "load_baseline_dag",
    "load_loading_events",
    "manifest_path",
    "run_chain",
    "scoring_resolver",
]
