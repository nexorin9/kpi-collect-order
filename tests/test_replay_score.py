"""Tests for deterministic replay corpus pinning and multi-objective scoring."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from worker.replay_corpus import ReplayEvent, build_corpus
from worker.score import score_candidate


def moment(hour: int) -> datetime:
    return datetime(2026, 7, 1, hour, tzinfo=timezone.utc)


def event(event_id: str, source: str, hour: int) -> ReplayEvent:
    return ReplayEvent(event_id, source, moment(hour), "aggregate", {"rows": hour})


def test_corpus_hash_is_stable_across_input_order() -> None:
    events = [event("b", "his", 2), event("a", "his", 1)]
    options = {
        "window_start": moment(0),
        "window_end": moment(3),
        "allowed_sources": ["his"],
        "max_events": 10,
    }
    first = build_corpus(events, **options)
    second = build_corpus(reversed(events), **options)
    assert first.sha256 == second.sha256
    assert [item.event_id for item in first.events] == ["a", "b"]


def test_corpus_applies_window_source_cap_and_validation_exclusion() -> None:
    corpus = build_corpus(
        [
            event("before", "his", 0),
            event("keep", "his", 1),
            event("validation", "his", 2),
            event("wrong-source", "lis", 1),
        ],
        window_start=moment(1),
        window_end=moment(3),
        allowed_sources=["his"],
        max_events=1,
        validation_event_ids=["validation"],
    )
    assert [item.event_id for item in corpus.events] == ["keep"]


def test_empty_corpus_is_deterministic_and_bad_bounds_fail() -> None:
    first = build_corpus([], window_start=moment(0), window_end=moment(1), allowed_sources=[], max_events=0)
    second = build_corpus([], window_start=moment(0), window_end=moment(1), allowed_sources=[], max_events=0)
    assert first.sha256 == second.sha256
    with pytest.raises(ValueError, match="window_start"):
        build_corpus([], window_start=moment(1), window_end=moment(1), allowed_sources=[], max_events=1)


def test_score_normalizes_components_and_matches_formula() -> None:
    result = score_candidate(punctuality=0.8, scanned_amount=20, corpus_amount=100, unready_reads=0)
    assert result.punctuality == 0.8
    assert result.scan_ratio == 0.2
    assert result.score == pytest.approx(0.34)
    assert result.decision == "rank"


def test_unready_read_forces_discard_before_normal_ranking() -> None:
    result = score_candidate(punctuality=1.0, scanned_amount=0, corpus_amount=100, unready_reads=1)
    assert result.decision == "discard"
    assert result.reason == "hard_constraint:unready_read"
    assert result.score < -999_999


def test_empty_and_extreme_scan_inputs_are_bounded() -> None:
    assert score_candidate(punctuality=0, scanned_amount=0, corpus_amount=0, unready_reads=0).scan_ratio == 0
    assert score_candidate(punctuality=1, scanned_amount=1000, corpus_amount=10, unready_reads=0).scan_ratio == 1
    with pytest.raises(ValueError):
        score_candidate(punctuality=1.1, scanned_amount=0, corpus_amount=1, unready_reads=0)
