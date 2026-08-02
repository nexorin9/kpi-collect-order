"""Tests for ``scripts/seed_replay.py`` — boundary validation and determinism."""

from __future__ import annotations

import csv
import hashlib
import json
from datetime import datetime
from pathlib import Path

import pytest

from scripts.seed_replay import (
    CorpusValidationError,
    MIN_EVENT_COUNT,
    MIN_NODE_COUNT,
    MIN_SOURCE_COUNT,
    MIN_WINDOW_COUNT,
    RANDOM_SEED,
    seed_replay,
    validate_corpus,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# Generation + boundary conformance
# ---------------------------------------------------------------------------


def test_seed_replay_writes_required_artifacts(tmp_path: Path) -> None:
    summary = seed_replay(tmp_path)
    for key in (
        "manifest_path",
        "dag_path",
        "events_csv_path",
        "corpus_sha256",
    ):
        assert key in summary, f"missing summary key: {key}"

    assert (tmp_path / "sample_dag.json").exists()
    assert (tmp_path / "loading_events.csv").exists()
    assert (tmp_path / "loading_events.parquet").exists()
    assert (tmp_path / "corpus.manifest.json").exists()


def test_seed_replay_meets_minimum_contract(tmp_path: Path) -> None:
    summary = seed_replay(tmp_path)
    assert summary["node_count"] >= MIN_NODE_COUNT
    assert summary["event_count_csv"] >= MIN_EVENT_COUNT

    dag = json.loads((tmp_path / "sample_dag.json").read_text(encoding="utf-8"))
    source_set = {
        node["metadata"]["source"]
        for node in dag["nodes"]
        if node.get("metadata", {}).get("source")
    }
    assert len(source_set) >= MIN_SOURCE_COUNT

    rows = _read_csv(tmp_path / "loading_events.csv")
    months = {
        datetime.fromisoformat(row["occurred_at"].replace("Z", "+00:00")).strftime("%Y-%m")
        for row in rows
    }
    assert len(months) >= MIN_WINDOW_COUNT


def test_seed_replay_is_deterministic_across_runs(tmp_path: Path) -> None:
    first = seed_replay(tmp_path)
    first_csv_sha = _file_sha256(tmp_path / "loading_events.csv")
    first_dag_sha = _file_sha256(tmp_path / "sample_dag.json")
    second = seed_replay(tmp_path)
    second_csv_sha = _file_sha256(tmp_path / "loading_events.csv")
    second_dag_sha = _file_sha256(tmp_path / "sample_dag.json")
    assert first["corpus_sha256"] == second["corpus_sha256"]
    assert first_csv_sha == second_csv_sha
    assert first_dag_sha == second_dag_sha
    assert first["event_count_csv"] == second["event_count_csv"]
    assert first["node_count"] == second["node_count"]


def test_seed_replay_uses_frozen_random_seed(tmp_path: Path) -> None:
    summary = seed_replay(tmp_path)
    manifest = json.loads((tmp_path / "corpus.manifest.json").read_text(encoding="utf-8"))
    assert manifest["seed"] == RANDOM_SEED


def test_seed_replay_validate_corpus_passes(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    summary = validate_corpus(tmp_path)
    assert summary["status"] == "ok"
    assert summary["node_count"] >= MIN_NODE_COUNT
    assert summary["distinct_source_count"] >= MIN_SOURCE_COUNT
    assert summary["window_count"] >= MIN_WINDOW_COUNT
    assert summary["event_count"] >= MIN_EVENT_COUNT
    assert summary["event_count"] <= summary["max_events"]


# ---------------------------------------------------------------------------
# Boundary violation paths
# ---------------------------------------------------------------------------


def test_validate_corpus_rejects_missing_artifact(tmp_path: Path) -> None:
    with pytest.raises(CorpusValidationError, match="missing corpus artifact"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_stale_dag_sha(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    dag_path = tmp_path / "sample_dag.json"
    dag_path.write_text(dag_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    with pytest.raises(CorpusValidationError, match="dag_sha256"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_stale_events_sha(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    events_path = tmp_path / "loading_events.csv"
    with events_path.open("a", encoding="utf-8") as handle:
        handle.write("EVT-DUMMY,FOO,2099-04-01T00:00:00+00:00,NODE_LOAD_SOURCES,{}\n")
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["max_events"] = max(manifest["max_events"], 1051)
    manifest["event_count"] = manifest.get("event_count", 1050) + 1
    manifest["per_window_event_count"]["2099-04"] = 1
    manifest["windows"]["training_window"]["end"] = "2099-04-02T00:00:00+00:00"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_out_of_window_event(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    events_path = tmp_path / "loading_events.csv"
    rows = _read_csv(events_path)
    rows[0]["occurred_at"] = "2080-01-01T00:00:00+00:00"
    fields = ("event_id", "source", "occurred_at", "node_id", "payload")
    with events_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["corpus_sha256"] = hashlib.sha256(
        events_path.read_bytes()
    ).hexdigest()
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError, match="outside the manifest training window"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_unknown_source(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    events_path = tmp_path / "loading_events.csv"
    rows = _read_csv(events_path)
    rows[0]["source"] = "SOURCE_BANNED"
    fields = ("event_id", "source", "occurred_at", "node_id", "payload")
    with events_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["corpus_sha256"] = hashlib.sha256(
        events_path.read_bytes()
    ).hexdigest()
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError, match="not in allowed_sources"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_duplicate_event_id(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    events_path = tmp_path / "loading_events.csv"
    rows = _read_csv(events_path)
    # Force a duplicate event_id by rewriting the second row's id.
    rows[1]["event_id"] = rows[0]["event_id"]
    rows[1]["occurred_at"] = rows[0]["occurred_at"]
    rows[1]["source"] = rows[0]["source"]
    rows[1]["node_id"] = rows[0]["node_id"]
    rows[1]["payload"] = rows[0]["payload"]
    fields = ("event_id", "source", "occurred_at", "node_id", "payload")
    with events_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["corpus_sha256"] = hashlib.sha256(
        events_path.read_bytes()
    ).hexdigest()
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError, match="duplicate event_id"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_when_max_events_exceeded(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["max_events"] = 5  # Way below the seeded 1050
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError, match="max_events is 5"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_fewer_than_min_events(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    events_path = tmp_path / "loading_events.csv"
    rows = _read_csv(events_path)
    keep = rows[:10]
    fields = ("event_id", "source", "occurred_at", "node_id", "payload")
    with events_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in keep:
            writer.writerow(row)
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["max_events"] = max(manifest["max_events"], 10)
    manifest["corpus_sha256"] = hashlib.sha256(
        events_path.read_bytes()
    ).hexdigest()
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError, match=f"minimum is {MIN_EVENT_COUNT}"):
        validate_corpus(tmp_path)


def test_validate_corpus_rejects_fewer_than_min_windows(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    events_path = tmp_path / "loading_events.csv"
    rows = _read_csv(events_path)
    # Collapse all events to the first window's anchor so only 1 window remains.
    rows = rows[:MIN_EVENT_COUNT]
    first_anchor = "2099-01-01T00:00:00+00:00"
    for index, row in enumerate(rows):
        row["occurred_at"] = first_anchor
        row["event_id"] = f"COLLAPSED-{index:04d}"
    fields = ("event_id", "source", "occurred_at", "node_id", "payload")
    with events_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    manifest_path = tmp_path / "corpus.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["max_events"] = max(manifest["max_events"], len(rows))
    manifest["corpus_sha256"] = hashlib.sha256(
        events_path.read_bytes()
    ).hexdigest()
    manifest["per_window_event_count"] = {"2099-01": len(rows)}
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with pytest.raises(CorpusValidationError, match=f"minimum is {MIN_WINDOW_COUNT}"):
        validate_corpus(tmp_path)


def test_seed_replay_can_skip_validation(tmp_path: Path) -> None:
    """The ``validate=False`` flag is exposed for ad-hoc reseeding."""
    summary = seed_replay(tmp_path, validate=False)
    assert summary["event_count_csv"] >= MIN_EVENT_COUNT


# ---------------------------------------------------------------------------
# Manifest shape
# ---------------------------------------------------------------------------


def test_manifest_references_known_artifacts(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    manifest = json.loads((tmp_path / "corpus.manifest.json").read_text(encoding="utf-8"))
    assert manifest["schema"] == "kpi-collect-order.replay.manifest/v1"
    assert manifest["seed"] == RANDOM_SEED
    assert manifest["event_count"] >= MIN_EVENT_COUNT
    assert manifest["max_events"] >= manifest["event_count"]
    assert isinstance(manifest["corpus_sha256"], str) and len(manifest["corpus_sha256"]) == 64
    assert "dag_sha256" in manifest["files"]
    assert len(manifest["allowed_sources"]) >= MIN_SOURCE_COUNT


def test_dag_has_required_node_topology(tmp_path: Path) -> None:
    seed_replay(tmp_path)
    dag = json.loads((tmp_path / "sample_dag.json").read_text(encoding="utf-8"))
    assert "nodes" in dag and "edges" in dag
    assert len(dag["nodes"]) >= MIN_NODE_COUNT
    node_ids = {node["node_id"] for node in dag["nodes"]}
    # Loading nodes (one per source) must be present so each source maps to a node.
    source_set = {
        node["metadata"]["source"]
        for node in dag["nodes"]
        if node.get("metadata", {}).get("source")
    }
    assert len(source_set) >= MIN_SOURCE_COUNT
    # Every edge references real nodes (no dangling references).
    for edge in dag["edges"]:
        assert edge["upstream"] in node_ids
        assert edge["downstream"] in node_ids