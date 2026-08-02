"""Tests for score component calculations and normalization.

Task 42 covers:

* ``compute_punctuality(on_time_nodes, total_nodes) -> float`` — clamp to
  ``[0, 1]`` with explicit empty-corpus (zero node) semantics.
* ``compute_scan_ratio(scanned_bytes, corpus_bytes) -> float`` — clamp to
  ``[0, 1]`` with explicit empty-corpus (zero byte) semantics.
* ``compute_unready_reads(unready_count) -> int`` — guard non-negative
  integer.
* ``score_components(...)`` — wires the three components into a
  :class:`worker.score.ScoreResult` with the multi-objective ranking
  formula ``0.5·P - 0.3·S - 1e6·U`` and the hard-constraint-first discard
  rule (``U > 0`` ⇒ ``decision == 'discard'`` regardless of ``P`` / ``S``).

The same boundary / extreme / empty / hard-constraint priorities are
verified at both the **component** level (per-function) and the
**composition** level (``score_components``) so regressions in either layer
are surfaced by this single file.
"""

from __future__ import annotations

import pytest

from worker.score import (
    ScoreResult,
    compute_punctuality,
    compute_scan_ratio,
    compute_unready_reads,
    score_components,
)


# ---------------------------------------------------------------------------
# compute_punctuality
# ---------------------------------------------------------------------------


class TestComputePunctuality:
    def test_normal_ratio_is_returned_in_unit_interval(self) -> None:
        assert compute_punctuality(on_time_nodes=80, total_nodes=100) == pytest.approx(0.8)
        assert compute_punctuality(on_time_nodes=1, total_nodes=4) == pytest.approx(0.25)

    def test_full_credit_returns_one(self) -> None:
        assert compute_punctuality(on_time_nodes=10, total_nodes=10) == 1.0
        assert compute_punctuality(on_time_nodes=1, total_nodes=1) == 1.0

    def test_zero_credit_returns_zero(self) -> None:
        assert compute_punctuality(on_time_nodes=0, total_nodes=10) == 0.0
        assert compute_punctuality(on_time_nodes=0, total_nodes=1) == 0.0

    def test_empty_corpus_returns_vacuous_one(self) -> None:
        # No nodes → no late nodes → "perfect on-time" (vacuous truth).
        assert compute_punctuality(on_time_nodes=0, total_nodes=0) == 1.0

    def test_partial_zero_total_is_vacuous(self) -> None:
        # total_nodes==0 is the only case where on_time_nodes must also be 0.
        assert compute_punctuality(on_time_nodes=0, total_nodes=0) == 1.0

    def test_extreme_values_stay_in_unit_interval(self) -> None:
        # 1 of 10000 → small but well-formed ratio
        ratio = compute_punctuality(on_time_nodes=1, total_nodes=10_000)
        assert 0.0 < ratio < 1.0
        # 9999 of 10000 → close to but not equal to 1
        ratio = compute_punctuality(on_time_nodes=9_999, total_nodes=10_000)
        assert 0.0 < ratio < 1.0

    def test_negative_total_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="total_nodes"):
            compute_punctuality(on_time_nodes=0, total_nodes=-1)

    def test_negative_on_time_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="on_time_nodes"):
            compute_punctuality(on_time_nodes=-1, total_nodes=10)

    def test_on_time_exceeds_total_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="must not exceed"):
            compute_punctuality(on_time_nodes=11, total_nodes=10)
        with pytest.raises(ValueError, match="must not exceed"):
            compute_punctuality(on_time_nodes=1, total_nodes=0)

    def test_non_int_total_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="total_nodes"):
            compute_punctuality(on_time_nodes=1, total_nodes=10.0)  # type: ignore[arg-type]

    def test_non_int_on_time_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="on_time_nodes"):
            compute_punctuality(on_time_nodes=1.5, total_nodes=10)  # type: ignore[arg-type]

    def test_bool_inputs_rejected(self) -> None:
        # ``bool`` is a subclass of ``int`` in Python but semantically wrong here.
        with pytest.raises(ValueError):
            compute_punctuality(on_time_nodes=True, total_nodes=10)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            compute_punctuality(on_time_nodes=10, total_nodes=True)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# compute_scan_ratio
# ---------------------------------------------------------------------------


class TestComputeScanRatio:
    def test_normal_ratio_is_returned_in_unit_interval(self) -> None:
        assert compute_scan_ratio(scanned_bytes=250, corpus_bytes=1000) == pytest.approx(0.25)
        assert compute_scan_ratio(scanned_bytes=20, corpus_bytes=100) == pytest.approx(0.2)

    def test_full_scan_returns_one(self) -> None:
        assert compute_scan_ratio(scanned_bytes=1000, corpus_bytes=1000) == 1.0
        assert compute_scan_ratio(scanned_bytes=7, corpus_bytes=7) == 1.0

    def test_no_scan_returns_zero(self) -> None:
        assert compute_scan_ratio(scanned_bytes=0, corpus_bytes=1000) == 0.0

    def test_scan_exceeding_corpus_is_clamped_to_one(self) -> None:
        # Defensive: replay tooling may overcount due to rounding or staged
        # writes. Hard clamp keeps the score in [0, 1].
        assert compute_scan_ratio(scanned_bytes=2000, corpus_bytes=1000) == 1.0
        assert compute_scan_ratio(scanned_bytes=1_000_000, corpus_bytes=10) == 1.0

    def test_empty_corpus_zero_scanned_returns_zero(self) -> None:
        # corpus_bytes==0 AND scanned_bytes==0 → 0.0 (nothing scanned, nothing to scan)
        assert compute_scan_ratio(scanned_bytes=0, corpus_bytes=0) == 0.0

    def test_empty_corpus_nonzero_scanned_returns_one(self) -> None:
        # corpus_bytes==0 AND scanned_bytes>0 → 1.0 (degenerate edge)
        assert compute_scan_ratio(scanned_bytes=1, corpus_bytes=0) == 1.0
        assert compute_scan_ratio(scanned_bytes=1_000_000, corpus_bytes=0) == 1.0

    def test_extreme_values_stay_in_unit_interval(self) -> None:
        # 1 byte scanned of 1 PB
        ratio = compute_scan_ratio(scanned_bytes=1, corpus_bytes=10**15)
        assert 0.0 < ratio < 1.0
        # Full 1 PB scanned
        ratio = compute_scan_ratio(scanned_bytes=10**15, corpus_bytes=10**15)
        assert ratio == 1.0

    def test_negative_scanned_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="scanned_bytes"):
            compute_scan_ratio(scanned_bytes=-1, corpus_bytes=100)

    def test_negative_corpus_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="corpus_bytes"):
            compute_scan_ratio(scanned_bytes=0, corpus_bytes=-1)

    def test_non_int_scanned_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="scanned_bytes"):
            compute_scan_ratio(scanned_bytes=1.5, corpus_bytes=10)  # type: ignore[arg-type]

    def test_non_int_corpus_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="corpus_bytes"):
            compute_scan_ratio(scanned_bytes=1, corpus_bytes=10.0)  # type: ignore[arg-type]

    def test_bool_inputs_rejected(self) -> None:
        with pytest.raises(ValueError):
            compute_scan_ratio(scanned_bytes=True, corpus_bytes=10)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            compute_scan_ratio(scanned_bytes=10, corpus_bytes=True)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# compute_unready_reads
# ---------------------------------------------------------------------------


class TestComputeUnreadyReads:
    def test_zero_returns_zero(self) -> None:
        assert compute_unready_reads(0) == 0

    def test_positive_count_returns_int(self) -> None:
        assert compute_unready_reads(1) == 1
        assert compute_unready_reads(7) == 7
        assert compute_unready_reads(1_000_000) == 1_000_000

    def test_negative_count_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="unready_count"):
            compute_unready_reads(-1)

    def test_non_int_count_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="unready_count"):
            compute_unready_reads(1.5)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="unready_count"):
            compute_unready_reads("3")  # type: ignore[arg-type]

    def test_bool_count_rejected(self) -> None:
        with pytest.raises(ValueError):
            compute_unready_reads(True)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# score_components — composition with hard-constraint priority
# ---------------------------------------------------------------------------


class TestScoreComponents:
    def test_normal_inputs_produce_eligible_rank(self) -> None:
        result = score_components(
            on_time_nodes=80,
            total_nodes=100,
            scanned_bytes=250,
            corpus_bytes=1000,
            unready_count=0,
        )
        # P=0.8, S=0.25 → score = 0.5*0.8 - 0.3*0.25 = 0.4 - 0.075 = 0.325
        assert result.punctuality == pytest.approx(0.8)
        assert result.scan_ratio == pytest.approx(0.25)
        assert result.unready_reads == 0
        assert result.score == pytest.approx(0.325)
        assert result.decision == "rank"
        assert result.reason == "eligible"

    def test_hard_constraint_unready_forces_discard(self) -> None:
        # Perfect P, perfect S, but U=1 → still DISCARD (hard constraint priority).
        result = score_components(
            on_time_nodes=10,
            total_nodes=10,
            scanned_bytes=1000,
            corpus_bytes=1000,
            unready_count=1,
        )
        assert result.punctuality == 1.0
        assert result.scan_ratio == 1.0
        assert result.unready_reads == 1
        assert result.decision == "discard"
        assert result.reason == "hard_constraint:unready_read"
        # Score must be dominated by the 1e6 penalty, way below any eligible
        # candidate's score, so the ranker will never select this candidate.
        assert result.score < -999_999

    def test_hard_constraint_unready_overrides_high_punctuality(self) -> None:
        # Even with P=1.0 the discard rule wins.
        result = score_components(
            on_time_nodes=1,
            total_nodes=1,
            scanned_bytes=0,
            corpus_bytes=0,
            unready_count=5,
        )
        assert result.punctuality == 1.0
        assert result.scan_ratio == 0.0  # empty corpus + 0 scanned
        assert result.decision == "discard"
        assert result.unready_reads == 5
        assert result.score < -999_999 * 5  # type: ignore[operator]

    def test_empty_inputs_use_vacuous_punctuality_and_zero_scan(self) -> None:
        # total_nodes=0 AND corpus_bytes=0 AND scanned_bytes=0 AND unready_count=0
        # → vacuous P=1.0, S=0.0, eligible rank.
        result = score_components(
            on_time_nodes=0,
            total_nodes=0,
            scanned_bytes=0,
            corpus_bytes=0,
            unready_count=0,
        )
        assert result.punctuality == 1.0
        assert result.scan_ratio == 0.0
        assert result.unready_reads == 0
        # score = 0.5*1.0 - 0.3*0.0 - 0 = 0.5
        assert result.score == pytest.approx(0.5)
        assert result.decision == "rank"
        assert result.reason == "eligible"

    def test_extreme_large_inputs_stay_in_unit_interval(self) -> None:
        result = score_components(
            on_time_nodes=999_999,
            total_nodes=1_000_000,
            scanned_bytes=500_000,
            corpus_bytes=10_000_000_000,  # 10 GB corpus
            unready_count=0,
        )
        assert 0.0 <= result.punctuality <= 1.0
        assert 0.0 <= result.scan_ratio <= 1.0
        assert result.unready_reads == 0
        assert result.decision == "rank"

    def test_score_zero_punctuality_with_no_scan(self) -> None:
        result = score_components(
            on_time_nodes=0,
            total_nodes=10,
            scanned_bytes=0,
            corpus_bytes=1000,
            unready_count=0,
        )
        assert result.punctuality == 0.0
        assert result.scan_ratio == 0.0
        # score = 0.5*0 - 0.3*0 = 0.0
        assert result.score == 0.0
        assert result.decision == "rank"

    def test_scan_overflow_is_clamped_in_components(self) -> None:
        # scanned_bytes > corpus_bytes still yields S=1.0 in components path.
        result = score_components(
            on_time_nodes=10,
            total_nodes=10,
            scanned_bytes=2_000_000,
            corpus_bytes=1_000_000,
            unready_count=0,
        )
        assert result.scan_ratio == 1.0
        assert result.punctuality == 1.0
        # score = 0.5*1.0 - 0.3*1.0 = 0.2
        assert result.score == pytest.approx(0.2)
        assert result.decision == "rank"

    def test_returned_result_is_score_result_dataclass(self) -> None:
        result = score_components(
            on_time_nodes=5,
            total_nodes=10,
            scanned_bytes=10,
            corpus_bytes=100,
            unready_count=0,
        )
        assert isinstance(result, ScoreResult)
        # Frozen: assignment must raise.
        with pytest.raises(Exception):
            result.punctuality = 0.5  # type: ignore[misc]


class TestScoreComponentsValidation:
    def test_negative_total_nodes_propagates(self) -> None:
        with pytest.raises(ValueError):
            score_components(
                on_time_nodes=0,
                total_nodes=-1,
                scanned_bytes=0,
                corpus_bytes=0,
                unready_count=0,
            )

    def test_negative_scanned_bytes_propagates(self) -> None:
        with pytest.raises(ValueError):
            score_components(
                on_time_nodes=0,
                total_nodes=0,
                scanned_bytes=-1,
                corpus_bytes=10,
                unready_count=0,
            )

    def test_negative_corpus_bytes_propagates(self) -> None:
        with pytest.raises(ValueError):
            score_components(
                on_time_nodes=0,
                total_nodes=0,
                scanned_bytes=0,
                corpus_bytes=-1,
                unready_count=0,
            )

    def test_negative_unready_count_propagates(self) -> None:
        with pytest.raises(ValueError):
            score_components(
                on_time_nodes=0,
                total_nodes=0,
                scanned_bytes=0,
                corpus_bytes=0,
                unready_count=-1,
            )

    def test_on_time_exceeds_total_propagates(self) -> None:
        with pytest.raises(ValueError):
            score_components(
                on_time_nodes=5,
                total_nodes=3,
                scanned_bytes=0,
                corpus_bytes=10,
                unready_count=0,
            )


# ---------------------------------------------------------------------------
# Hard-constraint priority end-to-end (component + composition agreement)
# ---------------------------------------------------------------------------


class TestHardConstraintPriorityEndToEnd:
    def test_unready_at_component_layer(self) -> None:
        # Even an extreme punctuality cannot override U>0.
        p = compute_punctuality(100, 100)
        s = compute_scan_ratio(0, 1000)
        u = compute_unready_reads(3)
        assert p == 1.0
        assert s == 0.0
        assert u == 3
        result = score_components(
            on_time_nodes=100, total_nodes=100,
            scanned_bytes=0, corpus_bytes=1000,
            unready_count=3,
        )
        assert result.unready_reads == 3
        assert result.decision == "discard"

    def test_eligible_ranks_above_zero(self) -> None:
        # Any eligible candidate with non-zero P must rank above 0.
        result = score_components(
            on_time_nodes=1, total_nodes=10,
            scanned_bytes=0, corpus_bytes=1000,
            unready_count=0,
        )
        assert result.decision == "rank"
        # 0.5*0.1 - 0.3*0.0 = 0.05
        assert result.score == pytest.approx(0.05)

    def test_punctuality_and_scan_agree_with_score_candidate_path(self) -> None:
        # When using the already-normalized path, output must match the
        # components path (round-trip equivalence).
        from worker.score import score_candidate

        p = compute_punctuality(8, 10)
        s = compute_scan_ratio(20, 100)
        u = compute_unready_reads(0)

        composed = score_components(
            on_time_nodes=8, total_nodes=10,
            scanned_bytes=20, corpus_bytes=100,
            unready_count=0,
        )
        direct = score_candidate(
            punctuality=p, scanned_amount=s, corpus_amount=1.0, unready_reads=u
        )
        assert composed.punctuality == direct.punctuality
        assert composed.scan_ratio == direct.scan_ratio
        assert composed.unready_reads == direct.unready_reads
        assert composed.score == pytest.approx(direct.score)
        assert composed.decision == direct.decision
        assert composed.reason == direct.reason