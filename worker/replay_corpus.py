"""Build and pin deterministic replay corpora for KPI arrival trials."""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence


@dataclass(frozen=True, slots=True)
class ReplayEvent:
    event_id: str
    source: str
    occurred_at: datetime
    node_id: str
    payload: Mapping[str, Any]

    @classmethod
    def from_mapping(cls, row: Mapping[str, Any]) -> "ReplayEvent":
        raw_time = str(row["occurred_at"]).replace("Z", "+00:00")
        payload = row.get("payload", {})
        if isinstance(payload, str):
            payload = json.loads(payload) if payload else {}
        return cls(
            event_id=str(row["event_id"]),
            source=str(row["source"]),
            occurred_at=datetime.fromisoformat(raw_time),
            node_id=str(row["node_id"]),
            payload=dict(payload),
        )

    def canonical(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "node_id": self.node_id,
            "occurred_at": self.occurred_at.isoformat(),
            "payload": dict(self.payload),
            "source": self.source,
        }


@dataclass(frozen=True, slots=True)
class ReplayCorpus:
    events: tuple[ReplayEvent, ...]
    sha256: str


def build_corpus(
    events: Iterable[ReplayEvent],
    *,
    window_start: datetime,
    window_end: datetime,
    allowed_sources: Sequence[str],
    max_events: int,
    validation_event_ids: Iterable[str] = (),
) -> ReplayCorpus:
    """Return a deterministic, bounded corpus excluding validation events."""
    if window_start >= window_end:
        raise ValueError("window_start must be before window_end")
    if max_events < 0:
        raise ValueError("max_events must be non-negative")

    allowed = frozenset(allowed_sources)
    validation = frozenset(validation_event_ids)
    selected = sorted(
        (
            event
            for event in events
            if window_start <= event.occurred_at < window_end
            and event.source in allowed
            and event.event_id not in validation
        ),
        key=lambda event: (event.occurred_at, event.source, event.event_id),
    )[:max_events]
    canonical = json.dumps(
        [event.canonical() for event in selected],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return ReplayCorpus(tuple(selected), hashlib.sha256(canonical).hexdigest())


def load_csv(path: str | Path) -> tuple[ReplayEvent, ...]:
    with Path(path).open(encoding="utf-8", newline="") as handle:
        return tuple(ReplayEvent.from_mapping(row) for row in csv.DictReader(handle))


__all__ = ["ReplayCorpus", "ReplayEvent", "build_corpus", "load_csv"]
