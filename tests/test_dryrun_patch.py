"""Focused tests for ``worker.dryrun`` — dry-run patch generation and plan_hash.

Task 19 focuses on the four invariants of a dry-run patch:

1.  The patch dataclass carries ``target_scheduler``, ``op``, ``payload``,
    ``plan_hash`` and ``requires_signoff`` in stable, JSON-friendly form.
2.  ``compute_plan_hash`` is the canonical SHA-256 of the
    ``target_scheduler + op + canonical payload`` triple.
3.  ``requires_signoff`` defaults to ``("statistician", "ops")`` and is
    *always* non-empty — an empty signoff would silently bypass the gate.
4.  The same input always produces the same hash; the gate relies on this
    to detect drift between the dry-run approval and the execute call.

These tests exercise :mod:`worker.dryrun` in isolation from the rest of
the trial loop, so the patch contract stays auditable even when other
modules are still evolving.  Higher-level integration coverage lives in
``tests/test_keep_discard_chain.py``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

import pytest

from worker.dag_ir import DAGIR, DAGNode
from worker.dryrun import (
    DryRunPatch,
    REQUIRES_SIGNOFF,
    SUPPORTED_OPS,
    _canonical_payload,
    _validate_signoff,
    compute_plan_hash,
    generate_patch,
    patch_payload_preview,
)
from worker.trial import Candidate


# ---------------------------------------------------------------------------
# Fixtures — a tiny baseline DAG with one mutable node for patch generation
# ---------------------------------------------------------------------------


def _baseline_dag() -> DAGIR:
    return DAGIR(
        nodes=[
            DAGNode(
                node_id="load",
                depends_on=(),
                wait_seconds=0,
                retry_edge=None,
                skip_until=None,
            ),
            DAGNode(
                node_id="aggregate",
                depends_on=("load",),
                wait_seconds=0,
                retry_edge=None,
                skip_until=None,
            ),
        ]
    )


@pytest.fixture
def baseline_dag() -> DAGIR:
    return _baseline_dag()


def _candidate(
    candidate_id: str = "c1",
    target_node: str = "load",
    key: str = "wait_seconds",
    value: object = 5,
) -> Candidate:
    return Candidate(candidate_id, target_node, key, value)


def _sample_payload() -> dict[str, object]:
    return {
        "target_node": "load",
        "key": "wait_seconds",
        "value": 5,
        "candidate_id": "c1",
    }


def _plan_hash_for(payload: dict[str, object] | None = None) -> str:
    return compute_plan_hash(
        "airflow", "patch_dag_node", payload if payload is not None else _sample_payload()
    )


# ---------------------------------------------------------------------------
# 1. Patch dataclass — required fields, JSON round-trip, immutability
# ---------------------------------------------------------------------------


def test_dryrun_patch_has_required_fields(baseline_dag: DAGIR) -> None:
    """The patch carries every field the gate validates against."""

    patch = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )

    assert isinstance(patch, DryRunPatch)
    assert patch.target_scheduler == "airflow"
    assert patch.op in SUPPORTED_OPS
    # payload schema (T7 contract)
    assert patch.payload["target_node"] == "load"
    assert patch.payload["key"] == "wait_seconds"
    assert patch.payload["value"] == 5
    assert patch.payload["candidate_id"] == "c1"
    # plan_hash contract — 64 lowercase hex chars (SHA-256)
    assert isinstance(patch.plan_hash, str)
    assert len(patch.plan_hash) == 64
    assert all(ch in "0123456789abcdef" for ch in patch.plan_hash)
    # signoff contract
    assert patch.requires_signoff == REQUIRES_SIGNOFF
    assert patch.requires_signoff == ("statistician", "ops")


def test_dryrun_patch_to_json_is_stable(baseline_dag: DAGIR) -> None:
    """Two patches with identical fields serialize byte-for-byte."""

    patch_a = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    patch_b = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )

    assert patch_a.to_json() == patch_b.to_json()

    decoded = json.loads(patch_a.to_json())
    assert decoded == {
        "target_scheduler": "airflow",
        "op": "patch_dag_node",
        "payload": _sample_payload(),
        "plan_hash": patch_a.plan_hash,
        "requires_signoff": ["statistician", "ops"],
    }


def test_dryrun_patch_from_mapping_round_trips(baseline_dag: DAGIR) -> None:
    """`from_mapping` rehydrates a `to_json` patch identically."""

    original = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    decoded = json.loads(original.to_json())
    rehydrated = DryRunPatch.from_mapping(decoded)

    assert rehydrated == original
    assert rehydrated.to_json() == original.to_json()


def test_dryrun_patch_is_frozen(baseline_dag: DAGIR) -> None:
    """`@dataclass(frozen=True)` must reject attribute mutation."""

    patch = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    with pytest.raises((AttributeError, TypeError)):
        patch.plan_hash = "0" * 64  # type: ignore[misc]


def test_dryrun_patch_payload_preview_returns_dict(baseline_dag: DAGIR) -> None:
    """`patch_payload_preview` exposes the dataclass as a plain dict."""

    patch = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    preview = patch_payload_preview(patch)

    assert isinstance(preview, dict)
    assert preview["target_scheduler"] == "airflow"
    assert preview["op"] == "patch_dag_node"
    assert preview["plan_hash"] == patch.plan_hash
    assert preview["requires_signoff"] == ["statistician", "ops"]


# ---------------------------------------------------------------------------
# 2. plan_hash — SHA-256 of canonical payload, deterministic and sensitive
# ---------------------------------------------------------------------------


def test_plan_hash_is_64_lowercase_hex() -> None:
    """SHA-256 hex digest is exactly 64 lowercase characters."""

    digest = _plan_hash_for()
    assert len(digest) == 64
    assert digest == digest.lower()


def test_plan_hash_is_stable_for_same_input() -> None:
    """Two calls with identical inputs produce the same hash."""

    payload = _sample_payload()
    assert _plan_hash_for(payload) == _plan_hash_for(payload)


def test_plan_hash_is_stable_across_dict_equivalents() -> None:
    """Hash is order-insensitive at the payload level (canonical JSON)."""

    reordered = {
        "candidate_id": "c1",
        "value": 5,
        "key": "wait_seconds",
        "target_node": "load",
    }
    assert _plan_hash_for(_sample_payload()) == _plan_hash_for(reordered)


def test_plan_hash_changes_when_scheduler_changes() -> None:
    """Hash includes target_scheduler — different scheduler → different hash."""

    payload = _sample_payload()
    airflow = compute_plan_hash("airflow", "patch_dag_node", payload)
    ds = compute_plan_hash("dolphinscheduler", "patch_dag_node", payload)
    tds = compute_plan_hash("tds", "patch_dag_node", payload)
    assert len({airflow, ds, tds}) == 3


def test_plan_hash_changes_when_op_changes() -> None:
    """Hash includes op — different op → different hash."""

    payload = _sample_payload()
    a = compute_plan_hash("airflow", "patch_dag_node", payload)
    b = compute_plan_hash("airflow", "patch_retry_edge", payload)
    c = compute_plan_hash("airflow", "patch_skip_until", payload)
    assert len({a, b, c}) == 3


def test_plan_hash_changes_when_payload_changes() -> None:
    """Any change inside the canonical payload changes the hash."""

    base = _sample_payload()
    a = compute_plan_hash("airflow", "patch_dag_node", base)
    b = compute_plan_hash("airflow", "patch_dag_node", {**base, "value": 6})
    c = compute_plan_hash("airflow", "patch_dag_node", {**base, "target_node": "aggregate"})
    d = compute_plan_hash("airflow", "patch_dag_node", {**base, "candidate_id": "c2"})
    assert len({a, b, c, d}) == 4


def test_canonical_payload_is_stable_and_sorted() -> None:
    """`_canonical_payload` produces sorted-keys, no-whitespace JSON."""

    payload = {"b": 1, "a": 2, "nested": {"y": 1, "x": 2}}
    assert _canonical_payload(payload) == json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    # Repeated calls must be byte-identical.
    assert _canonical_payload(payload) == _canonical_payload(payload)


# ---------------------------------------------------------------------------
# 3. requires_signoff — non-empty, well-typed, validated everywhere
# ---------------------------------------------------------------------------


def test_requires_signoff_default_is_non_empty() -> None:
    """The module-level constant is non-empty and contains both roles."""

    assert isinstance(REQUIRES_SIGNOFF, tuple)
    assert REQUIRES_SIGNOFF
    assert REQUIRES_SIGNOFF == ("statistician", "ops")


def test_validate_signoff_rejects_empty_tuple() -> None:
    """An empty signoff tuple must be rejected — it would bypass the gate."""

    with pytest.raises(ValueError, match="non-empty"):
        _validate_signoff(())


def test_validate_signoff_rejects_empty_string_entry() -> None:
    """Empty strings inside the signoff tuple are not allowed."""

    with pytest.raises(ValueError, match="non-empty strings"):
        _validate_signoff(("", "ops"))


def test_validate_signoff_rejects_non_string_entry() -> None:
    """Non-string role names are rejected (e.g. accidental integers)."""

    with pytest.raises(ValueError, match="non-empty strings"):
        _validate_signoff(("statistician", 1))  # type: ignore[arg-type]


def test_validate_signoff_rejects_non_tuple() -> None:
    """Lists are technically iterable but the contract is tuple-shaped."""

    with pytest.raises(ValueError, match="must be a tuple"):
        _validate_signoff(["statistician", "ops"])  # type: ignore[arg-type]


def test_validate_signoff_passes_through_valid_input() -> None:
    """A well-formed signoff tuple is returned unchanged (identity)."""

    assert _validate_signoff(("statistician", "ops")) is ("statistician", "ops")


def test_dryrun_patch_rejects_empty_signoff_via_dataclass() -> None:
    """`DryRunPatch.__post_init__` rejects empty signoff at construction."""

    with pytest.raises(ValueError, match="non-empty"):
        DryRunPatch(
            target_scheduler="airflow",
            op="patch_dag_node",
            payload=_sample_payload(),
            plan_hash="0" * 64,
            requires_signoff=(),
        )


def test_dryrun_patch_rejects_empty_string_inside_signoff() -> None:
    """Empty-string entries inside the tuple are also rejected."""

    with pytest.raises(ValueError, match="non-empty strings"):
        DryRunPatch(
            target_scheduler="airflow",
            op="patch_dag_node",
            payload=_sample_payload(),
            plan_hash="0" * 64,
            requires_signoff=("statistician", ""),
        )


def test_dryrun_patch_requires_signoff_is_immutable_tuple() -> None:
    """The dataclass stores signoff as a tuple (frozen+tuple default)."""

    patch = DryRunPatch(
        target_scheduler="airflow",
        op="patch_dag_node",
        payload=_sample_payload(),
        plan_hash="0" * 64,
    )
    assert isinstance(patch.requires_signoff, tuple)


def test_dryrun_patch_from_mapping_rejects_empty_signoff() -> None:
    """`from_mapping` re-validates the signoff field — no silent bypass."""

    payload = {
        "target_scheduler": "airflow",
        "op": "patch_dag_node",
        "payload": _sample_payload(),
        "plan_hash": "0" * 64,
        "requires_signoff": [],
    }
    with pytest.raises(ValueError, match="non-empty"):
        DryRunPatch.from_mapping(payload)


def test_dryrun_patch_from_mapping_rejects_missing_fields() -> None:
    """`from_mapping` raises a clear error when a required field is absent."""

    for missing in ("target_scheduler", "op", "payload", "plan_hash"):
        broken = {
            "target_scheduler": "airflow",
            "op": "patch_dag_node",
            "payload": _sample_payload(),
            "plan_hash": "0" * 64,
        }
        broken.pop(missing)
        with pytest.raises(ValueError, match="missing required field"):
            DryRunPatch.from_mapping(broken)


def test_dryrun_patch_from_mapping_rejects_non_mapping() -> None:
    """`from_mapping` is strict — passing a list or string raises."""

    with pytest.raises(ValueError, match="from_mapping expects a mapping"):
        DryRunPatch.from_mapping([])  # type: ignore[arg-type]


def test_dryrun_patch_rejects_empty_payload() -> None:
    """An empty payload must be rejected — it would corrupt the hash."""

    with pytest.raises(ValueError, match="payload must be non-empty"):
        DryRunPatch(
            target_scheduler="airflow",
            op="patch_dag_node",
            payload={},
            plan_hash="0" * 64,
        )


def test_dryrun_patch_rejects_empty_plan_hash() -> None:
    """An empty plan_hash must be rejected."""

    with pytest.raises(ValueError, match="plan_hash must be non-empty"):
        DryRunPatch(
            target_scheduler="airflow",
            op="patch_dag_node",
            payload=_sample_payload(),
            plan_hash="",
        )


def test_dryrun_patch_rejects_unknown_op() -> None:
    """Ops outside ``SUPPORTED_OPS`` are rejected at construction time."""

    with pytest.raises(ValueError, match="unsupported op"):
        DryRunPatch(
            target_scheduler="airflow",
            op="patch_unknown",
            payload=_sample_payload(),
            plan_hash="0" * 64,
        )


# ---------------------------------------------------------------------------
# 4. compute_plan_hash validation — same contract as the dataclass
# ---------------------------------------------------------------------------


def test_compute_plan_hash_rejects_empty_target_scheduler() -> None:
    with pytest.raises(ValueError, match="target_scheduler must be non-empty"):
        compute_plan_hash("", "patch_dag_node", _sample_payload())


def test_compute_plan_hash_rejects_unknown_op() -> None:
    with pytest.raises(ValueError, match="unsupported op"):
        compute_plan_hash("airflow", "patch_unknown", _sample_payload())


def test_compute_plan_hash_rejects_empty_payload() -> None:
    with pytest.raises(ValueError, match="payload must be non-empty"):
        compute_plan_hash("airflow", "patch_dag_node", {})


# ---------------------------------------------------------------------------
# 5. generate_patch end-to-end — uses every validation path above
# ---------------------------------------------------------------------------


def test_generate_patch_returns_dryrun_patch_with_required_fields(
    baseline_dag: DAGIR,
) -> None:
    patch = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )

    assert isinstance(patch, DryRunPatch)
    assert patch.target_scheduler == "airflow"
    assert patch.op == "patch_dag_node"
    assert patch.payload["target_node"] == "load"
    assert patch.requires_signoff == ("statistician", "ops")
    assert len(patch.plan_hash) == 64


def test_generate_patch_rejects_invalid_candidate(baseline_dag: DAGIR) -> None:
    """A candidate that fails mutation validation raises ValueError."""

    # `wait_seconds` on `aggregate` is a legal key, but using a candidate_id
    # mismatch should fail mutation validation in apply_candidate.
    bad_candidate = Candidate("c_bad", "load", "wait_seconds", 5)
    # Forge a candidate that mutates a non-existent node by re-labelling it
    bogus = Candidate("c_bogus", "does_not_exist", "wait_seconds", 5)

    # legitimate candidate succeeds
    generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=bad_candidate,
    )

    # missing node is rejected by `validate_candidate_mutation`
    with pytest.raises(ValueError, match="candidate rejected"):
        generate_patch(
            target_scheduler="airflow",
            baseline_dag=baseline_dag,
            candidate=bogus,
        )


def test_generate_patch_is_replayable(baseline_dag: DAGIR) -> None:
    """Two patches over the same baseline are byte-identical."""

    a = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    b = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )

    assert a.plan_hash == b.plan_hash
    assert a.to_json() == b.to_json()
    assert a == b


def test_generate_patch_uses_target_scheduler_in_hash(baseline_dag: DAGIR) -> None:
    """Scheduler is part of the hash — changing it must change the digest."""

    airflow = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    ds = generate_patch(
        target_scheduler="dolphinscheduler",
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    assert airflow.plan_hash != ds.plan_hash
    assert airflow.target_scheduler == "airflow"
    assert ds.target_scheduler == "dolphinscheduler"


# ---------------------------------------------------------------------------
# 6. Cross-field guarantees — every gate-relevant field stays valid
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        {"target_scheduler": "airflow"},
        {"target_scheduler": "dolphinscheduler"},
        {"target_scheduler": "tds"},
    ],
)
def test_dryrun_patch_accepts_every_known_scheduler(
    baseline_dag: DAGIR, kwargs: Mapping[str, str]
) -> None:
    """The three documented schedulers all produce valid patches."""

    patch = generate_patch(
        target_scheduler=kwargs["target_scheduler"],
        baseline_dag=baseline_dag,
        candidate=_candidate(),
    )
    assert patch.target_scheduler == kwargs["target_scheduler"]
    assert patch.op in SUPPORTED_OPS
    assert patch.requires_signoff == REQUIRES_SIGNOFF


@pytest.mark.parametrize(
    "key,expected_op",
    [
        ("wait_seconds", "patch_dag_node"),
        ("retry_edge", "patch_retry_edge"),
        ("skip_until", "patch_skip_until"),
    ],
)
def test_dryrun_patch_op_maps_from_candidate_key(
    baseline_dag: DAGIR, key: str, expected_op: str
) -> None:
    """Each allowed candidate key has a matching supported op."""

    candidate = Candidate("c_map", "load", key, 1 if key != "retry_edge" else None)
    if key == "retry_edge":
        # Need an existing edge for retry_edge to be valid
        candidate = Candidate("c_map", "load", "retry_edge", ("load", "aggregate"))

    patch = generate_patch(
        target_scheduler="airflow",
        baseline_dag=baseline_dag,
        candidate=candidate,
    )
    assert patch.op == expected_op


def test_dryrun_patch_hash_is_independent_of_signoff() -> None:
    """plan_hash deliberately excludes signoff — signoff is policy, not content.

    If signoff were inside the hash, two different signoff orderings
    would produce different hashes and the gate could not detect payload
    drift reliably.
    """

    payload = _sample_payload()
    h_default = compute_plan_hash("airflow", "patch_dag_node", payload)
    # Recomputing the hash with a different signoff tuple must NOT affect it,
    # because signoff is not part of the canonical seed.
    # (compute_plan_hash does not take signoff — this test pins that fact.)
    h_repeat = compute_plan_hash("airflow", "patch_dag_node", payload)
    assert h_default == h_repeat