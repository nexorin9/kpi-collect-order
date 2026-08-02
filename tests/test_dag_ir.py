"""Boundary tests for the DAG IR and single-change validator."""

from __future__ import annotations

import pytest

from worker.candidate_diff import (
    apply_candidate,
    diff_dags,
    validate_candidate_diff,
    validate_candidate_mutation,
)
from worker.dag_ir import DAGIR, DAGEdge, DAGNode
from worker.trial import Candidate


def base_dag() -> DAGIR:
    return DAGIR(
        nodes=(
            DAGNode("extract"),
            DAGNode("aggregate", depends_on=("extract",), wait_seconds=10.0),
            DAGNode("publish", depends_on=("aggregate",)),
        )
    )


def candidate(candidate_id: str, node: str, key: str, value: object) -> Candidate:
    return Candidate(candidate_id, node, key, value)


def test_dag_ir_accepts_dependencies_and_exposes_deduplicated_edges() -> None:
    dag = base_dag()
    assert dag.node_ids == {"extract", "aggregate", "publish"}
    assert dag.effective_edges == (
        DAGEdge("extract", "aggregate"),
        DAGEdge("aggregate", "publish"),
    )
    assert dag.find_cycle() is None


def test_duplicate_nodes_and_dangling_edges_are_rejected() -> None:
    with pytest.raises(ValueError, match="duplicate node"):
        DAGIR(nodes=(DAGNode("extract"), DAGNode("extract")))
    with pytest.raises(ValueError, match="unknown node"):
        DAGIR(nodes=(DAGNode("extract"),), edges=(DAGEdge("extract", "missing"),))
    with pytest.raises(ValueError, match="unknown node"):
        DAGIR(nodes=(DAGNode("extract"), DAGNode("aggregate", depends_on=("missing",))))


def test_dependency_cycle_is_rejected_deterministically() -> None:
    with pytest.raises(ValueError, match="dependency cycle: a -> b -> a"):
        DAGIR(
            nodes=(
                DAGNode("a", depends_on=("b",)),
                DAGNode("b", depends_on=("a",)),
            )
        )


def test_legal_single_change_is_accepted_and_matches_declaration() -> None:
    baseline = base_dag()
    declared = candidate("c1", "aggregate", "wait_seconds", 20.0)
    changed = apply_candidate(baseline, declared)
    result = validate_candidate_diff(baseline, changed, declared)
    assert result.is_valid
    assert result.error_codes == ()
    assert result.changes[0].node_id == "aggregate"
    assert result.changes[0].field == "wait_seconds"
    assert result.changes[0].before == 10.0
    assert result.changes[0].after == 20.0


def test_zero_change_is_rejected_as_no_op() -> None:
    baseline = base_dag()
    result = validate_candidate_diff(baseline, baseline)
    assert not result.valid
    assert result.error_codes == ("no_change",)


def test_multiple_keys_and_multiple_nodes_are_rejected() -> None:
    baseline = base_dag()
    changed = baseline.with_node(
        DAGNode("aggregate", depends_on=("extract",), wait_seconds=20.0, skip_until="window-b")
    ).with_node(DAGNode("publish", depends_on=("aggregate",), wait_seconds=5.0))
    result = validate_candidate_diff(baseline, changed)
    assert not result.valid
    assert "multiple_changes" in result.error_codes
    assert "multiple_nodes" in result.error_codes


def test_structural_edge_change_is_unauthorized() -> None:
    baseline = base_dag()
    changed = DAGIR(
        nodes=baseline.nodes,
        edges=(DAGEdge("extract", "publish"),),
    )
    result = validate_candidate_diff(baseline, changed)
    assert not result.valid
    assert result.error_codes == ("unauthorized_field",)
    assert result.changes[0].field == "edges"


def test_unknown_key_and_missing_node_return_auditable_codes() -> None:
    baseline = base_dag()
    unknown = validate_candidate_mutation(
        baseline, candidate("bad-key", "aggregate", "timeout", 1)
    )
    missing = validate_candidate_mutation(
        baseline, candidate("bad-node", "not-in-dag", "wait_seconds", 1)
    )
    assert unknown.error_codes == ("unknown_mutation_key",)
    assert missing.error_codes == ("missing_node",)


def test_retry_edge_cycle_is_rejected_before_replay() -> None:
    baseline = base_dag()
    result = validate_candidate_mutation(
        baseline,
        candidate("cycle", "publish", "retry_edge", ("publish", "extract")),
    )
    assert not result.valid
    assert result.error_codes == ("dependency_cycle",)


def test_declared_value_mismatch_is_rejected() -> None:
    baseline = base_dag()
    changed = apply_candidate(baseline, candidate("actual", "aggregate", "wait_seconds", 20.0))
    result = validate_candidate_diff(
        baseline,
        changed,
        candidate("declared", "aggregate", "wait_seconds", 30.0),
    )
    assert not result.valid
    assert result.error_codes == ("value_mismatch",)


def test_diff_is_deterministic_and_preserves_metadata_boundary() -> None:
    baseline = base_dag()
    changed = baseline.with_node(
        DAGNode(
            "aggregate",
            depends_on=("extract",),
            wait_seconds=20.0,
            metadata={"owner": "运营办"},
        )
    )
    first = diff_dags(baseline, changed)
    second = diff_dags(baseline, changed)
    assert first == second
    result = validate_candidate_diff(baseline, changed)
    assert not result.valid
    assert "unauthorized_field" in result.error_codes
    assert "metadata" in {change.field for change in result.changes}


def test_from_mapping_builds_same_validated_ir() -> None:
    dag = DAGIR.from_mapping(
        {
            "nodes": [
                {"id": "extract"},
                {"id": "aggregate", "depends_on": ["extract"], "wait_seconds": 3},
            ],
            "edges": [{"upstream": "extract", "downstream": "aggregate"}],
        }
    )
    assert dag.node("aggregate").wait_seconds == 3.0
    assert len(dag.effective_edges) == 1


def test_retry_edge_value_must_be_two_node_ids() -> None:
    with pytest.raises(ValueError, match="retry_edge"):
        DAGNode("aggregate", retry_edge=("extract",))


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
