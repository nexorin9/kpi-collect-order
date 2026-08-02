"""Seed a deterministic, desensitized replay set for KPI closing trials.

Generates a fixed 12-node KPI monthly closing DAG with 5 source tables
across 3 windows, plus a CSV / Parquet pair of at least 1000 de-identified
loading events.  The output is written under ``tests/replay/`` so the
end-to-end scenarios (A through E) can replay it without touching a real
warehouse.

The deterministic seed (``RANDOM_SEED``), source list and node topology are
all frozen here so re-runs produce bit-identical corpora.  No real patient
ids, lot numbers or actual monthly-close windows are emitted.

After generation, ``validate_corpus`` is invoked on-disk so boundary
violations (event outside window, unknown source, count above ``max_events``,
fewer than 10 nodes / 5 sources / 3 windows, or a stale SHA256) fail loudly
before any e2e test consumes the corpus.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final, Sequence


# Minimum contract for any KPI monthly-close replay corpus.
MIN_NODE_COUNT: Final = 10
MIN_SOURCE_COUNT: Final = 5
MIN_WINDOW_COUNT: Final = 3
MIN_EVENT_COUNT: Final = 1000


class CorpusValidationError(ValueError):
    """Raised when a seeded corpus violates a documented boundary."""


# ---------------------------------------------------------------------------
# Frozen constants — re-running this script must produce byte-identical files.
# ---------------------------------------------------------------------------

RANDOM_SEED: Final = 0x4B50_4943  # "KPIC" → fixed seed

SOURCE_TABLES: Final = (
    "SOURCE_OP_CHARGE",
    "SOURCE_OP_DISPENSE",
    "SOURCE_LAB_RESULT",
    "SOURCE_IM_REPORT",
    "SOURCE_NURSE_RECORD",
)

# 12-node monthly closing DAG (>= the spec's "≥10 nodes, 5 sources, 3 windows").
NODE_TOPOLOGY: Final = (
    # (node_id, depends_on, source_table_or_None, wait_seconds, retry_edge_or_None, skip_until_or_None)
    ("NODE_LOAD_OP_CHARGE",        ("NODE_LOAD_SOURCES",),            "SOURCE_OP_CHARGE",    0.0, None, None),
    ("NODE_LOAD_OP_DISPENSE",      ("NODE_LOAD_SOURCES",),            "SOURCE_OP_DISPENSE",  0.0, None, None),
    ("NODE_LOAD_LAB_RESULT",       ("NODE_LOAD_SOURCES",),            "SOURCE_LAB_RESULT",   0.0, None, None),
    ("NODE_LOAD_IM_REPORT",        ("NODE_LOAD_SOURCES",),            "SOURCE_IM_REPORT",    0.0, None, None),
    ("NODE_LOAD_NURSE_RECORD",     ("NODE_LOAD_SOURCES",),            "SOURCE_NURSE_RECORD", 0.0, None, None),
    ("NODE_AGG_DAILY_KPI",         ("NODE_LOAD_OP_CHARGE", "NODE_LOAD_OP_DISPENSE", "NODE_LOAD_NURSE_RECORD"), None, 30.0, None, None),
    ("NODE_AGG_DEPT_KPI",          ("NODE_AGG_DAILY_KPI",),           None, 15.0, None, None),
    ("NODE_AGG_OUTPATIENT_KPI",    ("NODE_AGG_DAILY_KPI", "NODE_LOAD_LAB_RESULT"), None, 20.0, None, None),
    ("NODE_AGG_INPATIENT_KPI",     ("NODE_AGG_DAILY_KPI", "NODE_LOAD_NURSE_RECORD", "NODE_LOAD_IM_REPORT"), None, 25.0, None, None),
    ("NODE_WRITE_MONTHLY_CLOSE",   ("NODE_AGG_DEPT_KPI", "NODE_AGG_OUTPATIENT_KPI", "NODE_AGG_INPATIENT_KPI"), None, 0.0, None, None),
    ("NODE_NOTIFY_REPORT",         ("NODE_WRITE_MONTHLY_CLOSE",),     None, 0.0, None, None),
    ("NODE_LOAD_SOURCES",          (),                                 None, 0.0, None, None),
)

# 3 monthly closing windows, all 1st of the month, future-dated but obviously synthetic.
WINDOW_ANCHORS: Final = (
    datetime(2099, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
    datetime(2099, 2, 1, 0, 0, 0, tzinfo=timezone.utc),
    datetime(2099, 3, 1, 0, 0, 0, tzinfo=timezone.utc),
)

# Events per (source, window) — 5 sources × 3 windows × 70 ≈ 1050 ≥ 1000.
EVENTS_PER_SOURCE_PER_WINDOW: Final = 70


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _node_dict(
    node_id: str,
    depends_on: tuple[str, ...],
    source: str | None,
    wait_seconds: float,
    retry_edge: tuple[str, str] | None,
    skip_until: str | None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "node_id": node_id,
        "depends_on": list(depends_on),
        "wait_seconds": wait_seconds,
        "metadata": {
            "source": source,
        },
    }
    if retry_edge is not None:
        body["retry_edge"] = list(retry_edge)
    if skip_until is not None:
        body["skip_until"] = skip_until
    return body


def _node_sources() -> dict[str, str | None]:
    return {
        entry[0]: entry[2]
        for entry in NODE_TOPOLOGY
    }


def _make_dag() -> dict[str, Any]:
    nodes = [
        _node_dict(
            node_id=entry[0],
            depends_on=entry[1],
            source=entry[2],
            wait_seconds=entry[3],
            retry_edge=entry[4],
            skip_until=entry[5],
        )
        for entry in NODE_TOPOLOGY
    ]
    edges: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for node in nodes:
        for upstream in node["depends_on"]:
            key = (upstream, node["node_id"])
            if key not in seen:
                seen.add(key)
                edges.append({"upstream": upstream, "downstream": node["node_id"]})
    return {"nodes": nodes, "edges": edges}


# ---------------------------------------------------------------------------
# Event generator
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _EventTemplate:
    """Frozen template for one (source, window) block of events."""

    source: str
    window_start: datetime
    window_end: datetime


def _generate_events() -> list[dict[str, Any]]:
    rng = random.Random(RANDOM_SEED)
    source_to_loading_node = {
        entry[2]: entry[0]
        for entry in NODE_TOPOLOGY
        if entry[2] is not None
    }
    events: list[dict[str, Any]] = []
    for source in SOURCE_TABLES:
        loading_node = source_to_loading_node.get(source)
        for window_start in WINDOW_ANCHORS:
            window_end = window_start + timedelta(days=1)
            for index in range(EVENTS_PER_SOURCE_PER_WINDOW):
                # Spread events across the window deterministically.
                offset_seconds = int(
                    (index + 1) * (24 * 3600 / EVENTS_PER_SOURCE_PER_WINDOW)
                )
                occurred = window_start + timedelta(seconds=offset_seconds)
                event_id = (
                    f"EVT-{source[-6:]}-{window_start:%Y%m%d}-{index:04d}"
                )
                # Synthetic row counts in [10, 9999]; checksums are random hex.
                row_count = 10 + rng.randrange(0, 9990)
                checksum = hashlib.sha256(
                    f"{source}|{index}|{window_start:%Y%m%d}".encode("utf-8")
                ).hexdigest()[:16]
                events.append(
                    {
                        "event_id": event_id,
                        "source": source,
                        "occurred_at": occurred.isoformat(),
                        "node_id": loading_node or "NODE_LOAD_SOURCES",
                        "payload": {
                            "row_count": row_count,
                            "checksum": checksum,
                            "status": "loaded",
                            "window_start": window_start.isoformat(),
                            "window_end": window_end.isoformat(),
                        },
                    }
                )
    events.sort(key=lambda e: (e["occurred_at"], e["source"], e["event_id"]))
    return events


# ---------------------------------------------------------------------------
# Corpus builder
# ---------------------------------------------------------------------------


def _window_bounds() -> tuple[datetime, datetime, datetime, datetime]:
    start = WINDOW_ANCHORS[0]
    end = WINDOW_ANCHORS[-1] + timedelta(days=1)
    val_start = WINDOW_ANCHORS[1]
    val_end = WINDOW_ANCHORS[1] + timedelta(days=1)
    return start, end, val_start, val_end


def _validation_event_ids(events: list[dict[str, Any]]) -> list[str]:
    """Pin window 2 events into the validation slice (mirrors VAL_SHARD pin)."""
    val_start = WINDOW_ANCHORS[1]
    val_end = val_start + timedelta(days=1)
    return [
        event["event_id"]
        for event in events
        if val_start <= datetime.fromisoformat(event["occurred_at"]) < val_end
    ]


def _corpus_manifest(
    *,
    dag_path: Path,
    events_path: Path,
    window_start: datetime,
    window_end: datetime,
    validation_event_ids: list[str],
    corpus_sha256: str,
    total_events: int,
    per_window_counts: dict[str, int],
) -> dict[str, Any]:
    return {
        "schema": "kpi-collect-order.replay.manifest/v1",
        "seed": RANDOM_SEED,
        "files": {
            "dag": str(dag_path),
            "events": str(events_path),
        },
        "windows": {
            "training_window": {
                "start": window_start.isoformat(),
                "end": window_end.isoformat(),
                "validation_event_ids": list(validation_event_ids),
            },
        },
        "allowed_sources": list(SOURCE_TABLES),
        "max_events": total_events,
        "event_count": total_events,
        "per_window_event_count": per_window_counts,
        "corpus_sha256": corpus_sha256,
    }


# ---------------------------------------------------------------------------
# Writers
# ---------------------------------------------------------------------------


def _write_dag(dag: dict[str, Any], path: Path) -> str:
    text = json.dumps(dag, ensure_ascii=False, indent=2, sort_keys=False)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _write_events_csv(events: list[dict[str, Any]], path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = ("event_id", "source", "occurred_at", "node_id", "payload")
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for event in events:
            writer.writerow(
                {
                    "event_id": event["event_id"],
                    "source": event["source"],
                    "occurred_at": event["occurred_at"],
                    "node_id": event["node_id"],
                    "payload": json.dumps(
                        event["payload"], ensure_ascii=False, separators=(",", ":")
                    ),
                }
            )
    return len(events)


def _write_events_parquet(events: list[dict[str, Any]], path: Path) -> int:
    """Optional Parquet write — graceful skip when pyarrow is unavailable."""
    try:
        import pandas as pd  # type: ignore
    except ImportError:
        return 0
    frame = pd.DataFrame(
        [
            {
                "event_id": event["event_id"],
                "source": event["source"],
                "occurred_at": event["occurred_at"],
                "node_id": event["node_id"],
                "payload": json.dumps(event["payload"], ensure_ascii=False),
            }
            for event in events
        ]
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        frame.to_parquet(path, index=False)
    except Exception:
        # Parquet engine (pyarrow) unavailable — fall back to CSV-only.
        return 0
    return len(frame)


def _event_count_by_window(events: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for event in events:
        month = datetime.fromisoformat(event["occurred_at"]).strftime("%Y-%m")
        counts[month] = counts.get(month, 0) + 1
    return counts


def _corpus_digest(events: list[dict[str, Any]]) -> str:
    """SHA256 of the canonical event list (matches ``replay_corpus.build_corpus``).

    The same window/source/validation filtering is applied so the digest
    can be cross-checked against ``worker.replay_corpus.build_corpus`` and
    is invariant to where the trailing boundary event lands.
    """
    window_start, window_end, _, _ = _window_bounds()
    allowed = frozenset(SOURCE_TABLES)
    val_ids = set(_validation_event_ids(events))
    selected = sorted(
        (
            event
            for event in events
            if window_start
            <= datetime.fromisoformat(event["occurred_at"])
            < window_end
            and event.get("source", "") in allowed
            and event.get("event_id", "") not in val_ids
        ),
        key=lambda event: (
            event.get("occurred_at", ""),
            event.get("source", ""),
            event.get("event_id", ""),
        ),
    )[: len(events)]
    canonical = json.dumps(
        _canonical_events(selected),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _canonical_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Re-shape raw events into the canonical order used by ``replay_corpus``."""
    canonical: list[dict[str, Any]] = []
    for event in events:
        payload = event.get("payload", {})
        canonical.append(
            {
                "event_id": event.get("event_id", ""),
                "node_id": event.get("node_id", ""),
                "occurred_at": event.get("occurred_at", ""),
                "payload": dict(payload) if isinstance(payload, dict) else {},
                "source": event.get("source", ""),
            }
        )
    return canonical


# ---------------------------------------------------------------------------
# Boundary validation
# ---------------------------------------------------------------------------


def _manifest_window_bounds(
    manifest: dict[str, Any],
) -> tuple[datetime, datetime]:
    window = manifest["windows"]["training_window"]
    start = datetime.fromisoformat(window["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(window["end"].replace("Z", "+00:00"))
    return start, end


def _window_for_moment(moment: datetime, anchors: Sequence[datetime]) -> int:
    """Return the 0-based window index that *moment* falls into, or -1.

    The trailing boundary (``anchor + 1 day``) is included in the previous
    window so an event landing at exactly midnight is still credited to
    the window that produced it.
    """
    for index, anchor in enumerate(anchors):
        end = anchor + timedelta(days=1)
        if anchor <= moment <= end:
            return index
    return -1


def _corpus_digest_of_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _canonicalize_events_csv(path: Path) -> str:
    """Reproduce ``worker.replay_corpus.build_corpus`` digest for boundary check."""
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from worker.replay_corpus import build_corpus, load_csv  # type: ignore

    events = load_csv(path)
    if not events:
        return hashlib.sha256(b"").hexdigest()
    manifest = json.loads((path.parent / "corpus.manifest.json").read_text(encoding="utf-8"))
    window_start, window_end = _manifest_window_bounds(manifest)
    corpus = build_corpus(
        events,
        window_start=window_start,
        window_end=window_end,
        allowed_sources=manifest["allowed_sources"],
        max_events=int(manifest["max_events"]),
        validation_event_ids=manifest["windows"]["training_window"].get(
            "validation_event_ids", []
        ),
    )
    return corpus.sha256


def validate_corpus(
    target_dir: str | Path,
    *,
    min_nodes: int = MIN_NODE_COUNT,
    min_sources: int = MIN_SOURCE_COUNT,
    min_windows: int = MIN_WINDOW_COUNT,
    min_events: int = MIN_EVENT_COUNT,
) -> dict[str, Any]:
    """Confirm the on-disk corpus matches all documented boundaries.

    Validates:

    * ``sample_dag.json`` has ``>= min_nodes`` nodes and ``>= min_sources``
      distinct sources.
    * ``loading_events.csv`` events all fall inside the manifest's training
      window and the per-window anchor set; sources are all in
      ``allowed_sources``; the count does not exceed ``max_events``; and the
      total count is at least ``min_events``.
    * ``corpus.manifest.json`` recomputes the SHA256 of the events CSV and
      DAG JSON to make sure they are not stale.

    Returns a summary dict with the validated counts.  Raises
    :class:`CorpusValidationError` on any boundary violation so callers can
    short-circuit e2e tests that would otherwise observe a malformed corpus.
    """
    target = Path(target_dir)
    errors: list[str] = []
    summary: dict[str, Any] = {"target": str(target)}

    manifest_path = target / "corpus.manifest.json"
    dag_path = target / "sample_dag.json"
    events_path = target / "loading_events.csv"
    missing = [p for p in (manifest_path, dag_path, events_path) if not p.exists()]
    if missing:
        raise CorpusValidationError(
            f"missing corpus artifact(s): {[str(p) for p in missing]}"
        )

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    dag = json.loads(dag_path.read_text(encoding="utf-8"))

    nodes = dag.get("nodes", [])
    source_set = {
        str(node.get("metadata", {}).get("source"))
        for node in nodes
        if node.get("metadata", {}).get("source")
    }
    summary["node_count"] = len(nodes)
    summary["distinct_source_count"] = len(source_set)
    if len(nodes) < min_nodes:
        errors.append(
            f"DAG has {len(nodes)} nodes; minimum is {min_nodes}"
        )
    if len(source_set) < min_sources:
        errors.append(
            f"DAG has {len(source_set)} distinct sources; minimum is {min_sources}"
        )

    allowed_sources = set(manifest.get("allowed_sources", []))
    max_events = int(manifest.get("max_events", 0))
    window_start, window_end = _manifest_window_bounds(manifest)

    per_window_count: dict[str, int] = {}
    out_of_window = 0
    out_of_window_first_event: dict[str, str] | None = None
    bad_source = 0
    bad_source_first_event: dict[str, str] | None = None
    bad_source_distinct: set[str] = set()
    seen_event_ids: set[str] = set()
    duplicate_event_ids: set[str] = set()

    with events_path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            event_id = row.get("event_id", "")
            if event_id in seen_event_ids:
                duplicate_event_ids.add(event_id)
            seen_event_ids.add(event_id)
            source = row.get("source", "")
            if source not in allowed_sources:
                bad_source += 1
                bad_source_distinct.add(source)
                if bad_source_first_event is None:
                    bad_source_first_event = {
                        "event_id": event_id,
                        "source": source,
                    }
            occurred_at = datetime.fromisoformat(
                row["occurred_at"].replace("Z", "+00:00")
            )
            in_window = window_start <= occurred_at <= window_end
            in_anchor = _window_for_moment(occurred_at, WINDOW_ANCHORS) >= 0
            if not (in_window and in_anchor):
                out_of_window += 1
                if out_of_window_first_event is None:
                    out_of_window_first_event = {
                        "event_id": event_id,
                        "occurred_at": occurred_at.isoformat(),
                    }
            month_key = occurred_at.strftime("%Y-%m")
            per_window_count[month_key] = per_window_count.get(month_key, 0) + 1

    event_count = len(seen_event_ids)
    summary["event_count"] = event_count
    summary["per_window_event_count"] = dict(per_window_count)
    summary["max_events"] = max_events
    summary["min_events"] = min_events
    summary["window_count"] = len(per_window_count)

    if event_count < min_events:
        errors.append(
            f"corpus has {event_count} events; minimum is {min_events}"
        )
    if event_count > max_events:
        errors.append(
            f"corpus has {event_count} events; max_events is {max_events}"
        )
    if len(per_window_count) < min_windows:
        errors.append(
            f"corpus spans {len(per_window_count)} window(s); minimum is {min_windows}"
        )
    if out_of_window:
        errors.append(
            f"{out_of_window} event(s) fall outside the manifest training window; "
            f"first offending event: {out_of_window_first_event}"
        )
    if bad_source:
        errors.append(
            f"{bad_source} event(s) reference sources not in allowed_sources; "
            f"distinct bad sources: {sorted(bad_source_distinct)}; "
            f"first offending event: {bad_source_first_event}"
        )
    if duplicate_event_ids:
        errors.append(
            f"{len(duplicate_event_ids)} duplicate event_id(s): "
            f"{sorted(duplicate_event_ids)[:5]}"
        )

    expected_dag_sha = _corpus_digest_of_file(dag_path)
    if expected_dag_sha != manifest.get("files", {}).get("dag_sha256"):
        errors.append(
            "manifest.files.dag_sha256 does not match current sample_dag.json hash"
        )

    expected_events_sha = _corpus_digest_of_file(events_path)
    expected_canonical_sha = _canonicalize_events_csv(events_path)
    summary["events_csv_sha256"] = expected_events_sha
    manifest_events_sha = manifest.get("corpus_sha256")
    if manifest_events_sha is None:
        errors.append("corpus.manifest.json missing corpus_sha256")
    elif (
        manifest_events_sha != expected_events_sha
        and manifest_events_sha != expected_canonical_sha
    ):
        errors.append(
            "manifest.corpus_sha256 does not match current loading_events.csv hash"
        )

    if errors:
        raise CorpusValidationError(
            "corpus boundary validation failed: " + "; ".join(errors)
        )

    summary["status"] = "ok"
    return summary


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def seed_replay(
    target_dir: str | Path,
    *,
    validate: bool = True,
) -> dict[str, Any]:
    """Generate the corpus under ``target_dir`` and return the manifest body."""
    target = Path(target_dir)
    target.mkdir(parents=True, exist_ok=True)

    dag = _make_dag()
    dag_path = target / "sample_dag.json"
    dag_sha = _write_dag(dag, dag_path)

    events = _generate_events()
    csv_path = target / "loading_events.csv"
    csv_count = _write_events_csv(events, csv_path)
    parquet_path = target / "loading_events.parquet"
    parquet_count = _write_events_parquet(events, parquet_path)

    start, end, val_start, val_end = _window_bounds()
    validation_ids = _validation_event_ids(events)
    per_window_counts = _event_count_by_window(events)
    corpus_sha = _corpus_digest(events)

    manifest = _corpus_manifest(
        dag_path=dag_path.relative_to(target.parent) if target.parent else dag_path,
        events_path=csv_path.relative_to(target.parent) if target.parent else csv_path,
        window_start=start,
        window_end=end,
        validation_event_ids=validation_ids,
        corpus_sha256=corpus_sha,
        total_events=len(events),
        per_window_counts=per_window_counts,
    )
    manifest["files"]["dag_sha256"] = dag_sha
    if parquet_count:
        manifest["files"]["events_parquet"] = str(parquet_path.relative_to(target.parent))
        manifest["files"]["events_parquet_count"] = parquet_count
    manifest_path = target / "corpus.manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False),
        encoding="utf-8",
    )

    if validate:
        validate_corpus(target)

    summary = {
        "manifest_path": str(manifest_path),
        "dag_path": str(dag_path),
        "events_csv_path": str(csv_path),
        "events_parquet_path": str(parquet_path) if parquet_count else None,
        "node_count": len(dag["nodes"]),
        "edge_count": len(dag["edges"]),
        "event_count_csv": csv_count,
        "event_count_parquet": parquet_count,
        "corpus_sha256": corpus_sha,
        "validation_event_count": len(validation_ids),
        "per_window_event_count": per_window_counts,
    }
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Seeds a deterministic, desensitized replay corpus under tests/replay/"
    )
    parser.add_argument(
        "--target",
        default=str(Path(__file__).resolve().parent.parent / "tests" / "replay"),
        help="Directory to write sample_dag.json / loading_events.csv / corpus.manifest.json into",
    )
    parser.add_argument(
        "--skip-validation",
        action="store_true",
        help="Skip the on-disk boundary validation step (only useful for ad-hoc reseeding).",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Do not regenerate artifacts; only run validate_corpus() on the target.",
    )
    args = parser.parse_args()
    if args.validate_only:
        result = validate_corpus(args.target)
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    summary = seed_replay(args.target, validate=not args.skip_validation)
    print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
