"""Dry-run scheduling patch generation for the KPI collector.

The trial loop in :mod:`worker.trial` produces a stream of
``keep / discard`` decisions over a bounded budget.  This module takes the
best candidate that survived the chain and turns it into the minimum
JSON document that an external scheduler (Airflow / DolphinScheduler / TDS)
can ``dry-run`` without committing any state to production.

A dry-run patch is meant to be reviewed by a statistician and an ops
engineer (double sign-off, see :mod:`worker.constraints` and the eventual
``worker.gate`` / ``internal/gate`` modules).  The patch therefore carries:

*   ``target_scheduler`` — which adapter owns the patch (``airflow``,
    ``dolphinscheduler``, ``tds``);
*   ``op`` — what operation the scheduler should dry-run
    (``patch_dag_node``, ``patch_retry_edge``, ``patch_skip_until``);
*   ``payload`` — the minimum node-level change payload (single
    ``target_node`` + ``key`` + ``value`` pair);
*   ``plan_hash`` — SHA-256 of the canonicalised payload so the gate can
    detect drift between dry-run approval and the eventual execute call;
*   ``requires_signoff`` — fixed list of roles that must approve before
    promote (``["statistician", "ops"]``).

The hash and the payload are computed deterministically so that two
runs over the same input produce identical bytes — this is what the
``keep / discard`` replay tests assert.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Final

from worker.candidate_diff import apply_candidate, validate_candidate_mutation
from worker.dag_ir import DAGIR
from worker.trial import Candidate


# ---------------------------------------------------------------------------
# Constants — fixed schema for the dry-run patch contract
# ---------------------------------------------------------------------------

REQUIRES_SIGNOFF: Final = ("statistician", "ops")

# Operations the scheduler adapter understands.  Each maps to a single
# adjustable field on a single DAG node, so the patch never carries more
# than one editable instruction.
SUPPORTED_OPS: Final = frozenset(
    {"patch_dag_node", "patch_retry_edge", "patch_skip_until"}
)


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------


def _validate_signoff(roles: tuple[str, ...]) -> tuple[str, ...]:
    """Ensure ``requires_signoff`` is a non-empty tuple of role names.

    The double sign-off (statistician + ops) is the gate's primary
    safety check; an empty list would silently pass any promote call.
    """

    if not isinstance(roles, tuple):
        raise ValueError(
            f"requires_signoff must be a tuple, got {type(roles).__name__}"
        )
    if not roles:
        raise ValueError("requires_signoff must be non-empty")
    if any(not isinstance(role, str) or not role for role in roles):
        raise ValueError("requires_signoff entries must be non-empty strings")
    return roles


@dataclass(frozen=True, slots=True)
class DryRunPatch:
    """The minimum patch a scheduler adapter can ``dry-run`` safely."""

    target_scheduler: str
    op: str
    payload: dict[str, Any]
    plan_hash: str
    requires_signoff: tuple[str, ...] = field(default_factory=lambda: REQUIRES_SIGNOFF)

    def __post_init__(self) -> None:
        if not self.target_scheduler:
            raise ValueError("target_scheduler must be non-empty")
        if self.op not in SUPPORTED_OPS:
            raise ValueError(
                f"unsupported op {self.op!r}; allowed={sorted(SUPPORTED_OPS)}"
            )
        if not self.payload:
            raise ValueError("payload must be non-empty")
        if not self.plan_hash:
            raise ValueError("plan_hash must be non-empty")
        # Re-validate signoff (frozen dataclass keeps the validated tuple).
        validated = _validate_signoff(self.requires_signoff)
        if validated is not self.requires_signoff:
            object.__setattr__(self, "requires_signoff", validated)

    def to_json(self) -> str:
        """Return a stable JSON string with a stable key order."""

        return json.dumps(
            {
                "target_scheduler": self.target_scheduler,
                "op": self.op,
                "payload": self.payload,
                "plan_hash": self.plan_hash,
                "requires_signoff": list(self.requires_signoff),
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    @classmethod
    def from_mapping(cls, payload: Mapping[str, Any]) -> "DryRunPatch":
        """Re-hydrate a patch (used by tests and the gate)."""

        if not isinstance(payload, Mapping):
            raise ValueError(
                f"from_mapping expects a mapping, got {type(payload).__name__}"
            )
        try:
            target_scheduler = payload["target_scheduler"]
            op = payload["op"]
            patch_payload = payload["payload"]
            plan_hash = payload["plan_hash"]
        except KeyError as missing:
            raise ValueError(f"missing required field: {missing.args[0]!r}") from None
        if not target_scheduler:
            raise ValueError("target_scheduler must be non-empty")
        if op not in SUPPORTED_OPS:
            raise ValueError(
                f"unsupported op {op!r}; allowed={sorted(SUPPORTED_OPS)}"
            )
        if not patch_payload:
            raise ValueError("payload must be non-empty")
        if not plan_hash:
            raise ValueError("plan_hash must be non-empty")
        return cls(
            target_scheduler=str(target_scheduler),
            op=str(op),
            payload=dict(patch_payload),
            plan_hash=str(plan_hash),
            requires_signoff=tuple(payload.get("requires_signoff", REQUIRES_SIGNOFF)),
        )


# ---------------------------------------------------------------------------
# Hashing helpers
# ---------------------------------------------------------------------------


def _canonical_payload(payload: Mapping[str, Any]) -> str:
    """Return a deterministic JSON string for hashing."""

    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def compute_plan_hash(target_scheduler: str, op: str, payload: Mapping[str, Any]) -> str:
    """SHA-256 hex digest of ``target_scheduler + op + canonical payload``.

    Two identical inputs always produce the same hash so the gate can
    detect drift between the dry-run approval and the eventual execute
    call.  Hash drift ⇒ 403.
    """

    if not target_scheduler:
        raise ValueError("target_scheduler must be non-empty")
    if op not in SUPPORTED_OPS:
        raise ValueError(f"unsupported op {op!r}; allowed={sorted(SUPPORTED_OPS)}")
    if not payload:
        raise ValueError("payload must be non-empty")

    seed = f"{target_scheduler}|{op}|{_canonical_payload(payload)}".encode("utf-8")
    return hashlib.sha256(seed).hexdigest()


# ---------------------------------------------------------------------------
# Payload builders — one per supported op
# ---------------------------------------------------------------------------


def _payload_for_node_field(candidate: Candidate) -> dict[str, Any]:
    return {
        "target_node": candidate.target_node,
        "key": candidate.key,
        "value": candidate.value,
        "candidate_id": candidate.candidate_id,
    }


def _op_for_key(key: str) -> str:
    if key == "wait_seconds":
        return "patch_dag_node"
    if key == "retry_edge":
        return "patch_retry_edge"
    if key == "skip_until":
        return "patch_skip_until"
    raise ValueError(f"unsupported candidate key {key!r}")


# ---------------------------------------------------------------------------
# Patch generation
# ---------------------------------------------------------------------------


def generate_patch(
    *,
    target_scheduler: str,
    baseline_dag: DAGIR,
    candidate: Candidate,
) -> DryRunPatch:
    """Return the minimum dry-run patch for one surviving candidate.

    The candidate is first re-validated against the baseline DAG (one-node,
    one-key, allow-listed field) and then translated into a scheduler
    payload.  If validation fails, a :class:`ValueError` is raised so the
    caller can mark the trial as invalid before the gate ever sees it.
    """

    diff = validate_candidate_mutation(baseline_dag, candidate)
    if not diff.is_valid:
        codes = ",".join(diff.error_codes) or "invalid_candidate"
        raise ValueError(f"candidate rejected: {codes}")

    # Re-apply so the payload reflects the after-state explicitly.
    apply_candidate(baseline_dag, candidate)

    op = _op_for_key(candidate.key)
    payload = _payload_for_node_field(candidate)
    plan_hash = compute_plan_hash(target_scheduler, op, payload)
    return DryRunPatch(
        target_scheduler=target_scheduler,
        op=op,
        payload=payload,
        plan_hash=plan_hash,
        requires_signoff=REQUIRES_SIGNOFF,
    )


def patch_payload_preview(patch: DryRunPatch) -> dict[str, Any]:
    """Return the patch as a plain dict — used by tests and the gate.

    Mirrors :meth:`DryRunPatch.to_json`: ``requires_signoff`` is exposed
    as a list so the JSON shape is preserved for downstream consumers
    (the gate's audit log, the OA attachment, etc.).
    """

    return {
        "target_scheduler": patch.target_scheduler,
        "op": patch.op,
        "payload": dict(patch.payload),
        "plan_hash": patch.plan_hash,
        "requires_signoff": list(patch.requires_signoff),
    }


__all__ = [
    "DryRunPatch",
    "REQUIRES_SIGNOFF",
    "SUPPORTED_OPS",
    "compute_plan_hash",
    "generate_patch",
    "patch_payload_preview",
    "_validate_signoff",
]