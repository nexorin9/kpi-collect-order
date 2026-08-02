"""Prepare a pinned, local replay file for KPI loading-event experiments.

This module adapts the reference ``download_single_shard`` control flow: a
bounded retry loop writes to a temporary path, removes partial artifacts after
failures, and atomically replaces the destination only after validation.
Inputs are limited to de-identified loading-event CSV or Parquet files.
"""

from __future__ import annotations

import argparse
import os
import shutil
import time
from collections.abc import Callable
from pathlib import Path
from typing import Final

import pandas as pd

SUPPORTED_SUFFIXES: Final = {".csv", ".parquet"}
DownloadAttempt = Callable[[Path, Path], None]
Sleeper = Callable[[float], None]


def cleanup_partial_paths(destination: Path) -> None:
    """Remove the temporary and destination files after a failed attempt."""
    for path in (destination.with_name(destination.name + ".tmp"), destination):
        try:
            path.unlink()
        except FileNotFoundError:
            continue


def _copy_local_source(source: Path, temp_path: Path) -> None:
    if not source.is_file():
        raise FileNotFoundError(f"loading-event source not found: {source}")
    with source.open("rb") as source_file, temp_path.open("wb") as target_file:
        shutil.copyfileobj(source_file, target_file, length=1024 * 1024)


def _read_events(path: Path, source_suffix: str, max_events: int | None) -> pd.DataFrame:
    if source_suffix == ".csv":
        return pd.read_csv(path, nrows=max_events)
    if source_suffix == ".parquet":
        frame = pd.read_parquet(path)
        return frame.head(max_events) if max_events is not None else frame
    raise ValueError("loading-event input must be CSV or Parquet")


def _write_events(frame: pd.DataFrame, path: Path, suffix: str) -> None:
    if suffix == ".csv":
        frame.to_csv(path, index=False)
    elif suffix == ".parquet":
        frame.to_parquet(path, index=False)
    else:
        raise ValueError("loading-event destination must be CSV or Parquet")


def download_single_shard(
    source: str | os.PathLike[str],
    destination: str | os.PathLike[str],
    *,
    max_events: int | None = None,
    max_attempts: int = 5,
    sleeper: Sleeper = time.sleep,
    download_attempt: DownloadAttempt | None = None,
) -> bool:
    """Prepare one loading-event shard with retries and atomic replacement.

    ``download_attempt`` is injectable for authenticated/internal transports and
    deterministic tests. It must copy or download ``source`` into ``temp_path``.
    """
    source_path = Path(source)
    destination_path = Path(destination)
    if source_path.suffix.lower() not in SUPPORTED_SUFFIXES:
        raise ValueError("loading-event source must be CSV or Parquet")
    if destination_path.suffix.lower() not in SUPPORTED_SUFFIXES:
        raise ValueError("loading-event destination must be CSV or Parquet")
    if max_events is not None and max_events < 0:
        raise ValueError("max_events must be non-negative")
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    destination_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = destination_path.with_name(destination_path.name + ".tmp")
    attempt_copy = download_attempt or _copy_local_source

    for attempt in range(1, max_attempts + 1):
        try:
            attempt_copy(source_path, temp_path)
            frame = _read_events(temp_path, source_path.suffix.lower(), max_events)
            _write_events(frame, temp_path, destination_path.suffix.lower())
            os.replace(temp_path, destination_path)
            return True
        except (OSError, ValueError, pd.errors.ParserError):
            cleanup_partial_paths(destination_path)
            if attempt < max_attempts:
                sleeper(2**attempt)
    return False


def prepare_event_replay(
    source: str | os.PathLike[str],
    destination: str | os.PathLike[str],
    *,
    max_events: int | None = None,
) -> Path:
    """Prepare a replay shard or raise a clear error after retries are exhausted."""
    destination_path = Path(destination)
    if not download_single_shard(source, destination_path, max_events=max_events):
        raise RuntimeError(f"failed to prepare replay file: {destination_path}")
    return destination_path


def main() -> int:
    parser = argparse.ArgumentParser(description="准备脱敏到数事件回放文件")
    parser.add_argument("source", help="脱敏 CSV/Parquet 源文件")
    parser.add_argument("destination", help="原子落盘的回放文件")
    parser.add_argument("--max-events", type=int, default=None, help="最多保留的事件数")
    args = parser.parse_args()
    output = prepare_event_replay(args.source, args.destination, max_events=args.max_events)
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
