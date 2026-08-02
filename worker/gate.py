"""Python mirror of the Go ``internal/gate`` double-sign state machine.

Used by the Python e2e scenarios to assert the gate contract end-to-end
without spinning up the Go service.  The behaviour — states, allowed
transitions, plan_hash enforcement and signoff requirement list — is
the same as ``cmd/api/internal/gate/gate.go`` so a green Python test
corresponds to a green Go test.

The mirror is intentionally side-effect-free (no SQLite, no HTTP); it
exists so a single e2e scenario can demonstrate the missing-sign 403
and the two-sign approval locally.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Final


# ---------------------------------------------------------------------------
# State machine — mirrors cmd/api/internal/gate/gate.go
# ---------------------------------------------------------------------------


class GateState(str, Enum):
    DRAFT = "draft"
    STATISTICIAN_SIGNED = "statistician_signed"
    OPS_SIGNED = "ops_signed"
    APPROVED = "approved"


# Legal transitions: only statistician and ops in any order, then approve.
_LEGAL_TRANSITIONS: Final = frozenset(
    {
        (GateState.DRAFT, GateState.STATISTICIAN_SIGNED),
        (GateState.STATISTICIAN_SIGNED, GateState.OPS_SIGNED),
        (GateState.DRAFT, GateState.OPS_SIGNED),
        (GateState.OPS_SIGNED, GateState.STATISTICIAN_SIGNED),
        (GateState.OPS_SIGNED, GateState.STATISTICIAN_SIGNED),
        (GateState.STATISTICIAN_SIGNED, GateState.OPS_SIGNED),
        (GateState.STATISTICIAN_SIGNED, GateState.APPROVED),
        (GateState.OPS_SIGNED, GateState.APPROVED),
    }
)


REQUIRES_SIGNOFF: Final = ("statistician", "ops")


# ---------------------------------------------------------------------------
# Public types
# ---------------------------------------------------------------------------


@dataclass
class GateError(Exception):
    """Raised when the gate refuses a transition."""

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        self.message = message


@dataclass(frozen=True)
class SignRecord:
    role: str
    signed_at_ms: int  # monotonic deterministic counter (no wall clock)


@dataclass
class GateRecord:
    trial_id: str
    state: GateState = GateState.DRAFT
    statistician_signed: bool = False
    ops_signed: bool = False
    plan_hash: str | None = None
    sign_records: tuple[SignRecord, ...] = field(default_factory=tuple)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def _ensure_role(role: str) -> None:
    if role not in REQUIRES_SIGNOFF:
        raise GateError(f"unknown role {role!r}; allowed={REQUIRES_SIGNOFF}")


def _next_state(record: GateRecord) -> GateState:
    if record.statistician_signed and record.ops_signed:
        return GateState.APPROVED
    if record.statistician_signed:
        return GateState.STATISTICIAN_SIGNED
    if record.ops_signed:
        return GateState.OPS_SIGNED
    return GateState.DRAFT


def attach_plan_hash(record: GateRecord, plan_hash: str) -> None:
    """Pin the trial's plan_hash so promote can detect drift."""
    record.plan_hash = plan_hash


def sign(record: GateRecord, role: str, *, signed_at_ms: int) -> None:
    """Add one signature; rejects out-of-order or duplicate signing."""
    _ensure_role(role)
    if record.statistician_signed and role == "statistician":
        raise GateError("duplicate statistician signature")
    if record.ops_signed and role == "ops":
        raise GateError("duplicate ops signature")
    if record.state == GateState.APPROVED:
        raise GateError("trial is already approved; no further signatures accepted")
    target = _next_state(_apply(record, role))
    if (record.state, target) not in _LEGAL_TRANSITIONS:
        raise GateError(
            f"illegal transition {record.state.value} -> {target.value} for role={role}"
        )
    # Mutate the record so later promote/can_promote calls observe the
    # signed booleans — without these writes the second sign would still
    # compute the same partial state.
    if role == "statistician":
        record.statistician_signed = True
    elif role == "ops":
        record.ops_signed = True
    record.state = target
    record.sign_records = record.sign_records + (
        SignRecord(role=role, signed_at_ms=signed_at_ms),
    )


def _apply(record: GateRecord, role: str) -> GateRecord:
    preview = GateRecord(
        trial_id=record.trial_id,
        state=record.state,
        statistician_signed=record.statistician_signed,
        ops_signed=record.ops_signed,
        plan_hash=record.plan_hash,
        sign_records=record.sign_records,
    )
    if role == "statistician":
        preview.statistician_signed = True
    elif role == "ops":
        preview.ops_signed = True
    return preview


def promote(record: GateRecord, presented_plan_hash: str) -> None:
    """Approve the patch when both signatures + plan_hash match; reject otherwise."""
    if record.state != GateState.APPROVED:
        raise GateError("missing signoff: both statistician and ops must sign first")
    if record.plan_hash is None:
        raise GateError("no plan_hash attached to the trial")
    if presented_plan_hash != record.plan_hash:
        raise GateError("plan_hash drift detected between dry-run approval and promote call")


def can_promote(record: GateRecord, presented_plan_hash: str) -> bool:
    try:
        promote(record, presented_plan_hash)
        return True
    except GateError:
        return False


__all__ = [
    "GateError",
    "GateRecord",
    "GateState",
    "REQUIRES_SIGNOFF",
    "attach_plan_hash",
    "can_promote",
    "sign",
]
