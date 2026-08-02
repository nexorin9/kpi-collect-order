"""Validate the schema and content of ``tests/baselines/baseline.json``.

The CI job runs this script before the e2e suite to catch obvious typos or
schema drift in the manual baseline manifest *before* a 30-second pytest
run wastes time on a malformed baseline.

What is checked
---------------

1. The file exists at the conventional path
   ``<repo>/tests/baselines/baseline.json``.
2. It parses as valid JSON.
3. Required top-level keys are present.
4. The ``schema`` field is a recognised version string.
5. ``metric_keys`` references keys that actually appear in the document.
6. ``tolerance_pct`` is a non-negative number <= 100.
7. ``best_plan_hash`` is a 64-character lowercase hex string (SHA-256).
8. ``best_candidate`` is a dict with the required fields
   (``candidate_id``, ``target_node``, ``key``, ``value``).
9. Every entry in ``metric_keys`` has a numeric value.

The script exits 0 on success and prints a one-line summary; non-zero exit
on any structural problem so CI fails fast.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any


BASELINE_PATH = Path(__file__).resolve().parents[1] / "tests" / "baselines" / "baseline.json"
SCHEMA_VERSION = "kpi-collect-order.baseline/v1"
HEX64 = re.compile(r"^[0-9a-f]{64}$")

REQUIRED_TOP_KEYS: tuple[str, ...] = (
    "schema",
    "seed",
    "trial_id",
    "candidates_evaluated",
    "kept_candidates",
    "discarded_candidates",
    "max_unready_reads",
    "punctuality_average",
    "scan_ratio_average",
    "score_average",
    "best_candidate",
    "best_plan_hash",
    "metric_keys",
    "tolerance_pct",
    "notes",
)

REQUIRED_BEST_CANDIDATE_KEYS: tuple[str, ...] = (
    "candidate_id",
    "target_node",
    "key",
    "value",
)


def _fail(messages: list[str], line: str) -> None:
    messages.append(line)
    print(f"[FAIL] {line}", file=sys.stderr)


def _ok(line: str) -> None:
    print(f"[ OK ] {line}")


def validate(payload: dict[str, Any]) -> int:
    errors: list[str] = []

    # 1. schema field
    schema = payload.get("schema")
    if schema != SCHEMA_VERSION:
        _fail(errors, f"schema mismatch: expected {SCHEMA_VERSION!r}, got {schema!r}")
    else:
        _ok(f"schema = {schema}")

    # 2. required top-level keys
    missing = [k for k in REQUIRED_TOP_KEYS if k not in payload]
    if missing:
        _fail(errors, f"missing required keys: {missing}")
    else:
        _ok(f"all {len(REQUIRED_TOP_KEYS)} required top-level keys present")

    if errors:
        return 1

    # 3. tolerance_pct
    tolerance = payload.get("tolerance_pct")
    if not isinstance(tolerance, (int, float)) or tolerance < 0 or tolerance > 100:
        _fail(errors, f"tolerance_pct must be 0..100, got {tolerance!r}")
    else:
        _ok(f"tolerance_pct = {tolerance}")

    # 4. metric_keys refer to existing keys
    metric_keys = payload.get("metric_keys", [])
    if not isinstance(metric_keys, list) or not metric_keys:
        _fail(errors, "metric_keys must be a non-empty list")
    else:
        unresolved = [k for k in metric_keys if k not in payload]
        if unresolved:
            _fail(errors, f"metric_keys reference missing fields: {unresolved}")
        else:
            _ok(f"metric_keys ({len(metric_keys)}) resolve to actual values")

    # 5. best_plan_hash shape
    best_hash = payload.get("best_plan_hash")
    if not isinstance(best_hash, str) or not HEX64.match(best_hash):
        _fail(errors, f"best_plan_hash must be 64-char lowercase hex, got {best_hash!r}")
    else:
        _ok(f"best_plan_hash = {best_hash[:12]}… ({len(best_hash)} chars)")

    # 6. best_candidate shape
    best_candidate = payload.get("best_candidate")
    if not isinstance(best_candidate, dict):
        _fail(errors, f"best_candidate must be a dict, got {type(best_candidate).__name__}")
    else:
        cand_missing = [k for k in REQUIRED_BEST_CANDIDATE_KEYS if k not in best_candidate]
        if cand_missing:
            _fail(errors, f"best_candidate missing keys: {cand_missing}")
        else:
            _ok(f"best_candidate target_node={best_candidate['target_node']}")

    # 7. numeric checks
    for key in ("candidates_evaluated", "kept_candidates", "discarded_candidates", "max_unready_reads"):
        value = payload.get(key)
        if not isinstance(value, int) or value < 0:
            _fail(errors, f"{key} must be a non-negative integer, got {value!r}")

    for key in ("punctuality_average", "scan_ratio_average", "score_average"):
        value = payload.get(key)
        if not isinstance(value, (int, float)):
            _fail(errors, f"{key} must be numeric, got {type(value).__name__}")
        elif not (0.0 - 1e-9 <= value <= 1.0 + 1e-9):
            _fail(
                errors,
                f"{key} must be in [0,1] (rate/ratio range), got {value!r}",
            )

    if errors:
        for line in errors:
            print(f"[FAIL] {line}", file=sys.stderr)
        return 1

    _ok("baseline.json passed all schema/contract checks")
    return 0


def main() -> int:
    if not BASELINE_PATH.exists():
        print(f"[FAIL] baseline not found at {BASELINE_PATH}", file=sys.stderr)
        return 1

    try:
        payload = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        print(f"[FAIL] baseline.json is not valid JSON: {exc}", file=sys.stderr)
        return 1

    if not isinstance(payload, dict):
        print("[FAIL] baseline.json must decode to an object", file=sys.stderr)
        return 1

    return validate(payload)


if __name__ == "__main__":
    sys.exit(main())