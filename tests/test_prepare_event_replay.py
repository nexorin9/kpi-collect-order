from __future__ import annotations

from pathlib import Path

import pandas as pd

from worker.prepare_event_replay import download_single_shard


def _write_csv(path: Path, rows: int = 5) -> None:
    pd.DataFrame(
        {
            "ts": [f"2026-07-30T00:00:{index:02d}Z" for index in range(rows)],
            "source_id": ["source-a"] * rows,
            "loaded_at": [f"2026-07-30T00:01:{index:02d}Z" for index in range(rows)],
            "row_count": list(range(rows)),
            "checksum": [f"sample-{index}" for index in range(rows)],
            "status": ["ready"] * rows,
        }
    ).to_csv(path, index=False)


def test_retries_then_atomically_replaces_destination(tmp_path: Path) -> None:
    source = tmp_path / "events.csv"
    destination = tmp_path / "replay.csv"
    _write_csv(source)
    attempts = 0
    sleeps: list[float] = []

    def flaky_copy(source_path: Path, temp_path: Path) -> None:
        nonlocal attempts
        attempts += 1
        temp_path.write_text("partial", encoding="utf-8")
        if attempts < 3:
            raise OSError("temporary transport failure")
        temp_path.write_bytes(source_path.read_bytes())

    assert download_single_shard(
        source,
        destination,
        sleeper=sleeps.append,
        download_attempt=flaky_copy,
    )
    assert attempts == 3
    assert sleeps == [2, 4]
    assert destination.exists()
    assert not (tmp_path / "replay.csv.tmp").exists()
    assert len(pd.read_csv(destination)) == 5


def test_failed_attempt_removes_temp_and_stale_destination(tmp_path: Path) -> None:
    source = tmp_path / "events.csv"
    destination = tmp_path / "replay.csv"
    _write_csv(source)
    destination.write_text("stale", encoding="utf-8")

    def broken_copy(_source_path: Path, temp_path: Path) -> None:
        temp_path.write_text("partial", encoding="utf-8")
        raise OSError("offline")

    assert not download_single_shard(
        source,
        destination,
        max_attempts=2,
        sleeper=lambda _seconds: None,
        download_attempt=broken_copy,
    )
    assert not destination.exists()
    assert not (tmp_path / "replay.csv.tmp").exists()


def test_max_events_truncates_csv(tmp_path: Path) -> None:
    source = tmp_path / "events.csv"
    destination = tmp_path / "replay.csv"
    _write_csv(source, rows=8)

    assert download_single_shard(source, destination, max_events=3)
    result = pd.read_csv(destination)
    assert len(result) == 3
    assert result["row_count"].tolist() == [0, 1, 2]


def test_parquet_input_can_be_written_as_csv(tmp_path: Path) -> None:
    source = tmp_path / "events.parquet"
    destination = tmp_path / "replay.csv"
    pd.DataFrame({"source_id": ["a", "b"], "status": ["ready", "late"]}).to_parquet(
        source, index=False
    )

    assert download_single_shard(source, destination)
    assert pd.read_csv(destination).to_dict("records") == [
        {"source_id": "a", "status": "ready"},
        {"source_id": "b", "status": "late"},
    ]
