"""Single-change boundary for DAG trial candidates.

Candidate generation may be heuristic, but this module is deterministic: one
candidate may change exactly one adjustable field on exactly one existing node.
Structural edits and configuration outside the allow-list are rejected with
stable, audit-friendly error codes before replay starts.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from worker.dag_ir import ADJUSTABLE_KEYS, DAGIR, DAGNode
from worker.trial import Candidate


@dataclass(frozen=True, slots=True)
class DiffError:
    code: str
    message: str
    node_id: str | None = None
    field: str | None = None


@dataclass(frozen=True, slots=True)
class FieldChange:
    node_id: str
    field: str
    before: object
    after: object


@dataclass(frozen=True, slots=True)
class CandidateDiffResult:
    """Result of enforcing the one-node, one-key candidate boundary."""

    changes: tuple[FieldChange, ...]
    errors: tuple[DiffError, ...]

    @property
    def is_valid(self) -> bool:
        return not self.errors and len(self.changes) == 1

    @property
    def valid(self) -> bool:
        """Convenience alias for callers serialising this result."""
        return self.is_valid

    @property
    def error_codes(self) -> tuple[str, ...]:
        return tuple(error.code for error in self.errors)

    def require_valid(self) -> FieldChange:
        if not self.is_valid:
            codes = ",".join(self.error_codes) or "invalid_diff"
            raise ValueError(f"candidate diff rejected: {codes}")
        return self.changes[0]


def _node_fields(node: DAGNode) -> dict[str, object]:
    return {
        "depends_on": node.depends_on,
        "wait_seconds": node.wait_seconds,
        "retry_edge": node.retry_edge,
        "skip_until": node.skip_until,
        "metadata": dict(node.metadata),
    }


def diff_dags(baseline: DAGIR, candidate_dag: DAGIR) -> tuple[FieldChange, ...]:
    """Return deterministic field-level changes, including forbidden edits."""
    baseline_ids = baseline.node_ids
    candidate_ids = candidate_dag.node_ids
    changes: list[FieldChange] = []

    for node_id in sorted(baseline_ids | candidate_ids):
        if node_id not in baseline_ids:
            changes.append(FieldChange(node_id, "__node_added__", None, candidate_dag.node(node_id)))
            continue
        if node_id not in candidate_ids:
            changes.append(FieldChange(node_id, "__node_removed__", baseline.node(node_id), None))
            continue
        before_fields = _node_fields(baseline.node(node_id))
        after_fields = _node_fields(candidate_dag.node(node_id))
        for field in before_fields:
            if before_fields[field] != after_fields[field]:
                changes.append(
                    FieldChange(node_id, field, before_fields[field], after_fields[field])
                )

    if baseline.edges != candidate_dag.edges:
        changes.append(
            FieldChange("__dag__", "edges", baseline.edges, candidate_dag.edges)
        )
    return tuple(changes)


def validate_candidate_diff(
    baseline: DAGIR,
    candidate_dag: DAGIR,
    declared_candidate: Candidate | None = None,
) -> CandidateDiffResult:
    """Validate that two DAGs differ by exactly one allow-listed node field."""
    changes = diff_dags(baseline, candidate_dag)
    errors: list[DiffError] = []

    if not changes:
        errors.append(DiffError("no_change", "candidate is identical to baseline"))
        return CandidateDiffResult(changes, tuple(errors))

    changed_nodes = {change.node_id for change in changes}
    if len(changed_nodes) > 1:
        errors.append(
            DiffError(
                "multiple_nodes",
                f"candidate changes {len(changed_nodes)} nodes; exactly one is allowed",
            )
        )
    if len(changes) > 1:
        errors.append(
            DiffError(
                "multiple_changes",
                f"candidate changes {len(changes)} fields; exactly one is allowed",
            )
        )

    for change in changes:
        if change.field not in ADJUSTABLE_KEYS:
            errors.append(
                DiffError(
                    "unauthorized_field",
                    f"field {change.field!r} is not adjustable",
                    node_id=change.node_id,
                    field=change.field,
                )
            )

    if declared_candidate is not None:
        if declared_candidate.key not in ADJUSTABLE_KEYS:
            errors.append(
                DiffError(
                    "unknown_mutation_key",
                    f"unknown mutation key {declared_candidate.key!r}",
                    node_id=declared_candidate.target_node,
                    field=declared_candidate.key,
                )
            )
        elif len(changes) == 1:
            actual = changes[0]
            if (actual.node_id, actual.field) != (
                declared_candidate.target_node,
                declared_candidate.key,
            ):
                errors.append(
                    DiffError(
                        "declaration_mismatch",
                        "declared candidate does not match the observed DAG change",
                        node_id=declared_candidate.target_node,
                        field=declared_candidate.key,
                    )
                )
            elif actual.after != declared_candidate.value:
                errors.append(
                    DiffError(
                        "value_mismatch",
                        "declared candidate value does not match the observed DAG value",
                        node_id=declared_candidate.target_node,
                        field=declared_candidate.key,
                    )
                )

    return CandidateDiffResult(changes, tuple(errors))


def apply_candidate(baseline: DAGIR, candidate: Candidate) -> DAGIR:
    """Apply one declared mutation, relying on ``DAGIR`` for graph validation."""
    if candidate.key not in ADJUSTABLE_KEYS:
        raise ValueError(
            f"unknown_mutation_key: {candidate.key!r}; allowed={sorted(ADJUSTABLE_KEYS)}"
        )
    try:
        target = baseline.node(candidate.target_node)
    except KeyError as exc:
        raise ValueError(f"missing_node: {candidate.target_node!r}") from exc

    value = candidate.value
    if candidate.key == "retry_edge" and value is not None:
        if not isinstance(value, tuple):
            try:
                value = tuple(value)  # type: ignore[arg-type]
            except TypeError as exc:
                raise ValueError("invalid_retry_edge: expected two node ids") from exc
    replacement_node = replace(target, **{candidate.key: value})
    return baseline.with_node(replacement_node)


def validate_candidate_mutation(
    baseline: DAGIR, candidate: Candidate
) -> CandidateDiffResult:
    """Apply and validate a declared candidate, returning codes instead of crashing."""
    if candidate.key not in ADJUSTABLE_KEYS:
        error = DiffError(
            "unknown_mutation_key",
            f"unknown mutation key {candidate.key!r}",
            candidate.target_node,
            candidate.key,
        )
        return CandidateDiffResult((), (error,))
    if candidate.target_node not in baseline.node_ids:
        error = DiffError(
            "missing_node",
            f"candidate targets unknown node {candidate.target_node!r}",
            candidate.target_node,
            candidate.key,
        )
        return CandidateDiffResult((), (error,))
    try:
        candidate_dag = apply_candidate(baseline, candidate)
    except (TypeError, ValueError) as exc:
        text = str(exc)
        code = "dependency_cycle" if "cycle" in text else "invalid_value"
        error = DiffError(code, text, candidate.target_node, candidate.key)
        return CandidateDiffResult((), (error,))
    return validate_candidate_diff(baseline, candidate_dag, candidate)


__all__ = [
    "CandidateDiffResult",
    "DiffError",
    "FieldChange",
    "apply_candidate",
    "diff_dags",
    "validate_candidate_diff",
    "validate_candidate_mutation",
]
