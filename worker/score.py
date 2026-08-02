"""Multi-objective scoring for candidate DAG replay results.

This module exposes:

* Three pure **component** functions that perform explicit unit conversion /
  normalization, suitable for direct unit testing and use by higher-level
  orchestration code:

  - :func:`compute_punctuality` — converts ``(on_time_nodes, total_nodes)`` to
    a ``[0, 1]`` ratio.
  - :func:`compute_scan_ratio` — converts ``(scanned_bytes, corpus_bytes)``
    to a ``[0, 1]`` ratio with explicit empty-corpus semantics.
  - :func:`compute_unready_reads` — validates and clamps the integer count of
    direct reads of not-yet-loaded data.

* :func:`score_components` — a higher-level helper that wires the three
  components together and applies the multi-objective ranking formula
  ``0.5·P - 0.3·S - 1e6·U`` with the hard-constraint-first discard rule.

* :func:`score_candidate` — the existing helper that operates on **already
  normalized** components. Kept for backward compatibility with callers that
  have already computed the ratios themselves.
"""

from __future__ import annotations

from dataclasses import dataclass
import math


@dataclass(frozen=True, slots=True)
class ScoreResult:
    punctuality: float
    scan_ratio: float
    unready_reads: int
    score: float
    decision: str
    reason: str


# Vacuously perfect punctuality when the corpus has no nodes to evaluate.
# Rationale: a zero-node DAG cannot produce a late node, so the operator
# (statistician / ops) sees "perfect on-time" rather than an arbitrary zero.
_VACUOUS_PUNCTUALITY = 1.0


def compute_punctuality(on_time_nodes: int, total_nodes: int) -> float:
    """Normalize ``on_time_nodes / total_nodes`` into ``[0, 1]``.

    * ``total_nodes < 0`` → ``ValueError``.
    * ``on_time_nodes < 0`` → ``ValueError``.
    * ``on_time_nodes > total_nodes`` → ``ValueError`` (callers must not
      report more on-time nodes than total nodes).
    * ``total_nodes == 0`` → ``_VACUOUS_PUNCTUALITY`` (1.0) — see rationale
      in module docstring.

    The result is always a finite float in ``[0, 1]``.
    """
    if not isinstance(total_nodes, int) or isinstance(total_nodes, bool):
        raise ValueError("total_nodes must be an int")
    if not isinstance(on_time_nodes, int) or isinstance(on_time_nodes, bool):
        raise ValueError("on_time_nodes must be an int")
    if total_nodes < 0:
        raise ValueError("total_nodes must be non-negative")
    if on_time_nodes < 0:
        raise ValueError("on_time_nodes must be non-negative")
    if on_time_nodes > total_nodes:
        raise ValueError(
            f"on_time_nodes ({on_time_nodes}) must not exceed total_nodes ({total_nodes})"
        )
    if total_nodes == 0:
        return _VACUOUS_PUNCTUALITY
    ratio = on_time_nodes / total_nodes
    if ratio < 0.0 or ratio > 1.0 or not math.isfinite(ratio):
        raise ValueError(f"punctuality ratio out of range: {ratio}")
    return ratio


def compute_scan_ratio(scanned_bytes: int, corpus_bytes: int) -> float:
    """Normalize ``scanned_bytes / corpus_bytes`` into ``[0, 1]``.

    * Both inputs must be non-negative ints.
    * Empty-corpus semantics:
        - ``corpus_bytes == 0 and scanned_bytes == 0`` → ``0.0``
        - ``corpus_bytes == 0 and scanned_bytes > 0`` → ``1.0``
    * Otherwise: ``min(scanned_bytes / corpus_bytes, 1.0)``.
    """
    if not isinstance(scanned_bytes, int) or isinstance(scanned_bytes, bool):
        raise ValueError("scanned_bytes must be an int")
    if not isinstance(corpus_bytes, int) or isinstance(corpus_bytes, bool):
        raise ValueError("corpus_bytes must be an int")
    if scanned_bytes < 0:
        raise ValueError("scanned_bytes must be non-negative")
    if corpus_bytes < 0:
        raise ValueError("corpus_bytes must be non-negative")
    if corpus_bytes == 0:
        return 1.0 if scanned_bytes > 0 else 0.0
    ratio = scanned_bytes / corpus_bytes
    if not math.isfinite(ratio):
        raise ValueError(f"scan ratio not finite: {ratio}")
    if ratio < 0.0:
        raise ValueError(f"scan ratio negative: {ratio}")
    return min(ratio, 1.0)


def compute_unready_reads(unready_count: int) -> int:
    """Validate and return the integer count of not-yet-loaded data reads.

    The function is a thin guarded identity so that callers can pass either
    a raw counter from instrumentation or a pre-validated value; the return
    is always a non-negative ``int``.
    """
    if not isinstance(unready_count, int) or isinstance(unready_count, bool):
        raise ValueError("unready_count must be an int")
    if unready_count < 0:
        raise ValueError("unready_count must be non-negative")
    return int(unready_count)


def score_components(
    *,
    on_time_nodes: int,
    total_nodes: int,
    scanned_bytes: int,
    corpus_bytes: int,
    unready_count: int,
) -> ScoreResult:
    """Compute the normalized components and apply the ranking formula.

    This is the function higher-level orchestration code should call when it
    has raw counts and bytes available. It delegates to the three component
    helpers and then forwards into :func:`score_candidate` for the actual
    ranking rule, so the multi-objective formula and discard precedence
    remain in a single place.
    """
    punctuality = compute_punctuality(on_time_nodes, total_nodes)
    scan_ratio = compute_scan_ratio(scanned_bytes, corpus_bytes)
    unready_reads = compute_unready_reads(unready_count)
    return score_candidate(
        punctuality=punctuality,
        scanned_amount=scan_ratio,
        corpus_amount=1.0,
        unready_reads=unready_reads,
    )


def score_candidate(
    *,
    punctuality: float,
    scanned_amount: float,
    corpus_amount: float,
    unready_reads: int,
) -> ScoreResult:
    """Normalize components and apply hard-constraint-first scoring."""
    values = (punctuality, scanned_amount, corpus_amount)
    if not all(math.isfinite(value) for value in values):
        raise ValueError("score inputs must be finite")
    if not 0 <= punctuality <= 1:
        raise ValueError("punctuality must be within [0, 1]")
    if scanned_amount < 0 or corpus_amount < 0:
        raise ValueError("scan amounts must be non-negative")
    if unready_reads < 0:
        raise ValueError("unready_reads must be non-negative")

    if corpus_amount == 0:
        scan_ratio = 0.0 if scanned_amount == 0 else 1.0
    else:
        scan_ratio = min(scanned_amount / corpus_amount, 1.0)

    score = 0.5 * punctuality - 0.3 * scan_ratio - 1_000_000 * unready_reads
    if unready_reads > 0:
        return ScoreResult(
            punctuality,
            scan_ratio,
            unready_reads,
            score,
            "discard",
            "hard_constraint:unready_read",
        )
    return ScoreResult(punctuality, scan_ratio, unready_reads, score, "rank", "eligible")


__all__ = [
    "ScoreResult",
    "compute_punctuality",
    "compute_scan_ratio",
    "compute_unready_reads",
    "score_candidate",
    "score_components",
]