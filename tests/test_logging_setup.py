"""Tests for ``worker.logging_setup`` — the structured JSON Lines logger.

The contract the trial runner and the keep/discard log replay depend on:

*   every log line is a single JSON object (JSON Lines)
*   every log line carries the seven required fields
    (``ts``, ``level``, ``trial_id``, ``round``, ``component``,
    ``event``, ``payload``)
*   identical inputs produce byte-identical lines (so the audit
    trail is replayable)
*   appending to ``runs/<trial_id>/keep_discard.log`` never
    overwrites earlier lines
*   the same inputs replay through :func:`read_json_lines` to
    the same dictionary tuples

These tests pin that contract.
"""

from __future__ import annotations

import io
import json
import logging
import threading
from pathlib import Path

import pytest

from worker.logging_setup import (
    ALLOWED_LOG_LEVELS,
    DEFAULT_COMPONENT,
    REQUIRED_LOG_FIELDS,
    JsonLinesFormatter,
    JsonLinesLogger,
    LogContext,
    bind_round,
    bind_trial,
    configure_default_loggers,
    keep_discard_log_writer,
    read_json_lines,
    stream_logger,
    validate_log_line,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


class _FrozenClock:
    """Returns the next value from a pre-baked list; past the end returns the last value."""

    def __init__(self, values: list[float]) -> None:
        self._values = list(values)
        self._cursor = 0

    def __call__(self) -> float:
        if self._cursor >= len(self._values):
            return self._values[-1]
        value = self._values[self._cursor]
        self._cursor += 1
        return value


@pytest.fixture()
def frozen_clock() -> _FrozenClock:
    return _FrozenClock([1_700_000_000.0, 1_700_000_001.5, 1_700_000_002.25])


@pytest.fixture()
def buffer_logger(frozen_clock: _FrozenClock) -> JsonLinesLogger:
    return stream_logger(io.StringIO(), clock=frozen_clock)


# ---------------------------------------------------------------------------
# Field completeness
# ---------------------------------------------------------------------------


def test_required_log_fields_list_is_stable() -> None:
    assert REQUIRED_LOG_FIELDS == (
        "ts",
        "level",
        "trial_id",
        "round",
        "component",
        "event",
        "payload",
    )


def test_log_line_carries_every_required_field(buffer_logger: JsonLinesLogger) -> None:
    buffer_logger.context = LogContext(
        trial_id="trial_001", round=3, component="kco.worker.trial"
    )
    rendered = buffer_logger.log(
        "candidate_evaluated",
        level="INFO",
        payload={"decision": "keep", "score": 0.42},
    )
    line = json.loads(rendered)
    for required in REQUIRED_LOG_FIELDS:
        assert required in line, f"missing field {required!r} in {line!r}"
    validate_log_line(line)


def test_unknown_level_coerced_to_info(buffer_logger: JsonLinesLogger) -> None:
    rendered = buffer_logger.log("candidate_evaluated", level="VERBOSE")
    line = json.loads(rendered)
    assert line["level"] == "INFO"


def test_default_component_is_used_when_context_empty() -> None:
    buffer = io.StringIO()
    logger = stream_logger(buffer, clock=_FrozenClock([1_700_000_000.0]))
    logger.context = LogContext()
    logger.log("trial_started", trial_id="trial_x")
    line = json.loads(buffer.getvalue().strip())
    assert line["component"] == DEFAULT_COMPONENT
    assert line["trial_id"] == "trial_x"
    assert line["round"] == 0


def test_event_argument_overrides_default_event(buffer_logger: JsonLinesLogger) -> None:
    rendered = buffer_logger.log("trial_completed", payload={"ok": True})
    line = json.loads(rendered)
    assert line["event"] == "trial_completed"
    assert line["payload"] == {"ok": True}


def test_validate_log_line_rejects_unknown_level() -> None:
    with pytest.raises(ValueError):
        validate_log_line(
            {
                "ts": "2026-01-01T00:00:00.000Z",
                "level": "VERBOSE",
                "trial_id": "trial_x",
                "round": 0,
                "component": "kco.worker",
                "event": "trial_started",
                "payload": {},
            }
        )


def test_validate_log_line_rejects_missing_field() -> None:
    with pytest.raises(ValueError) as exc:
        validate_log_line(
            {
                "ts": "2026-01-01T00:00:00.000Z",
                "level": "INFO",
                "trial_id": "trial_x",
                "round": 0,
                "component": "kco.worker",
                # ``event`` deliberately omitted
                "payload": {},
            }
        )
    assert "event" in str(exc.value)


def test_validate_log_line_rejects_non_string_event() -> None:
    with pytest.raises(ValueError):
        validate_log_line(
            {
                "ts": "2026-01-01T00:00:00.000Z",
                "level": "INFO",
                "trial_id": "trial_x",
                "round": 0,
                "component": "kco.worker",
                "event": 12,  # not a string
                "payload": {},
            }
        )


def test_validate_log_line_rejects_non_int_round() -> None:
    with pytest.raises(ValueError):
        validate_log_line(
            {
                "ts": "2026-01-01T00:00:00.000Z",
                "level": "INFO",
                "trial_id": "trial_x",
                "round": "1",  # str, not int
                "component": "kco.worker",
                "event": "trial_started",
                "payload": {},
            }
        )


# ---------------------------------------------------------------------------
# JSON Lines validity
# ---------------------------------------------------------------------------


def test_each_line_is_one_json_object(buffer_logger: JsonLinesLogger) -> None:
    buffer_logger.context = LogContext(trial_id="trial_a", round=1)
    buffer_logger.log("candidate_evaluated", payload={"decision": "keep"})
    buffer_logger.log("candidate_evaluated", payload={"decision": "discard"})
    buffer_logger.log("trial_completed", payload={"kept": 1})

    lines = buffer_logger._handle.getvalue().strip().split("\n")  # type: ignore[union-attr]
    assert len(lines) == 3
    for line in lines:
        # Round-trip via JSON — must parse cleanly and not be an array
        parsed = json.loads(line)
        assert isinstance(parsed, dict)
        for required in REQUIRED_LOG_FIELDS:
            assert required in parsed


def test_keep_discard_log_is_json_lines_on_disk(tmp_path: Path) -> None:
    runs_dir = tmp_path / "runs"
    logger = keep_discard_log_writer(
        runs_dir=runs_dir,
        trial_id="trial_disk",
        clock=_FrozenClock([1_700_000_000.0, 1_700_000_001.0]),
    )
    logger.context.round = 1
    logger.log("candidate_evaluated", payload={"score": 0.5})
    logger.context.round = 2
    logger.log("candidate_evaluated", payload={"score": 0.4})
    logger.close()

    path = runs_dir / "trial_disk" / "keep_discard.log"
    assert path.exists()
    lines = path.read_text(encoding="utf-8").strip().split("\n")
    assert len(lines) == 2
    for line in lines:
        parsed = json.loads(line)
        for required in REQUIRED_LOG_FIELDS:
            assert required in parsed


# ---------------------------------------------------------------------------
# Determinism / replay
# ---------------------------------------------------------------------------


def test_same_input_produces_byte_identical_lines() -> None:
    """Two loggers with the same clock + context emit identical strings."""

    a = stream_logger(io.StringIO(), clock=_FrozenClock([1_700_000_000.0]))
    b = stream_logger(io.StringIO(), clock=_FrozenClock([1_700_000_000.0]))
    for logger in (a, b):
        logger.context = LogContext(trial_id="trial_x", round=1)
        logger.log("candidate_evaluated", payload={"score": 0.5})

    assert a._handle.getvalue() == b._handle.getvalue()  # type: ignore[union-attr]


def test_read_json_lines_round_trip(tmp_path: Path) -> None:
    runs_dir = tmp_path / "runs"
    logger = keep_discard_log_writer(
        runs_dir=runs_dir,
        trial_id="trial_replay",
        clock=_FrozenClock([1_700_000_000.0, 1_700_000_001.5]),
    )
    logger.context.round = 1
    logger.log("trial_started", payload={"candidates": 12})
    logger.context.round = 2
    logger.log("candidate_evaluated", payload={"score": 0.5})
    logger.close()

    path = runs_dir / "trial_replay" / "keep_discard.log"
    lines = read_json_lines(path)
    assert len(lines) == 2
    assert lines[0]["event"] == "trial_started"
    assert lines[0]["round"] == 1
    assert lines[0]["payload"] == {"candidates": 12}
    assert lines[1]["event"] == "candidate_evaluated"
    assert lines[1]["round"] == 2


def test_read_json_lines_handles_missing_file(tmp_path: Path) -> None:
    assert read_json_lines(tmp_path / "nope.log") == ()


def test_read_json_lines_skips_blank_lines(tmp_path: Path) -> None:
    path = tmp_path / "blank.log"
    path.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "ts": "2026-01-01T00:00:00.000Z",
                        "level": "INFO",
                        "trial_id": "t",
                        "round": 0,
                        "component": "kco.worker",
                        "event": "trial_started",
                        "payload": {},
                    }
                ),
                "",
                json.dumps(
                    {
                        "ts": "2026-01-01T00:00:01.000Z",
                        "level": "INFO",
                        "trial_id": "t",
                        "round": 1,
                        "component": "kco.worker",
                        "event": "candidate_evaluated",
                        "payload": {"x": 1},
                    }
                ),
                "",
            ]
        ),
        encoding="utf-8",
    )
    lines = read_json_lines(path)
    assert len(lines) == 2


def test_read_json_lines_rejects_garbage(tmp_path: Path) -> None:
    path = tmp_path / "garbage.log"
    path.write_text("not json at all", encoding="utf-8")
    with pytest.raises(ValueError):
        read_json_lines(path)


# ---------------------------------------------------------------------------
# Append-only
# ---------------------------------------------------------------------------


def test_write_is_append_only_across_loggers(tmp_path: Path) -> None:
    """Two loggers writing to the same file must not overwrite earlier lines."""

    runs_dir = tmp_path / "runs"
    a = keep_discard_log_writer(
        runs_dir=runs_dir,
        trial_id="trial_append",
        clock=_FrozenClock([1_700_000_000.0]),
    )
    a.context.round = 1
    a.log("trial_started", payload={"phase": "a"})
    a.close()

    b = keep_discard_log_writer(
        runs_dir=runs_dir,
        trial_id="trial_append",
        clock=_FrozenClock([1_700_000_001.0]),
    )
    b.context.round = 2
    b.log("candidate_evaluated", payload={"phase": "b"})
    b.close()

    path = runs_dir / "trial_append" / "keep_discard.log"
    raw = path.read_text(encoding="utf-8")
    lines = [json.loads(line) for line in raw.strip().split("\n")]
    assert len(lines) == 2
    assert lines[0]["payload"]["phase"] == "a"
    assert lines[1]["payload"]["phase"] == "b"


def test_open_creates_parent_directories(tmp_path: Path) -> None:
    runs_dir = tmp_path / "deep" / "nested" / "runs"
    logger = keep_discard_log_writer(
        runs_dir=runs_dir, trial_id="trial_nested", clock=_FrozenClock([1_700_000_000.0])
    )
    logger.log("trial_started", payload={})
    logger.close()
    assert (runs_dir / "trial_nested" / "keep_discard.log").exists()


# ---------------------------------------------------------------------------
# Context helpers
# ---------------------------------------------------------------------------


def test_bind_trial_overrides_then_restores(buffer_logger: JsonLinesLogger) -> None:
    buffer_logger.context = LogContext(trial_id="trial_outer", round=2)
    with bind_trial(buffer_logger, "trial_inner"):
        buffer_logger.log("trial_started", payload={"stage": "inside"})
        assert buffer_logger.context.trial_id == "trial_inner"

    buffer_logger.log("trial_started", payload={"stage": "outside"})
    lines = [
        json.loads(line) for line in buffer_logger._handle.getvalue().strip().split("\n")  # type: ignore[union-attr]
    ]
    assert lines[0]["trial_id"] == "trial_inner"
    assert lines[1]["trial_id"] == "trial_outer"


def test_bind_round_overrides_then_restores(buffer_logger: JsonLinesLogger) -> None:
    buffer_logger.context = LogContext(trial_id="trial_x", round=1)
    with bind_round(buffer_logger, 7):
        buffer_logger.log("candidate_evaluated", payload={"k": 1})
    buffer_logger.log("candidate_evaluated", payload={"k": 2})

    lines = [
        json.loads(line) for line in buffer_logger._handle.getvalue().strip().split("\n")  # type: ignore[union-attr]
    ]
    assert lines[0]["round"] == 7
    assert lines[1]["round"] == 1


# ---------------------------------------------------------------------------
# Payload coercion
# ---------------------------------------------------------------------------


def test_payload_coercion_handles_unserialisable_values(buffer_logger: JsonLinesLogger) -> None:
    class _Weird:
        def __repr__(self) -> str:
            return "<weird>"

    rendered = buffer_logger.log(
        "candidate_evaluated",
        payload={"obj": _Weird(), "bytes": b"abc", "list": [1, 2, _Weird()]},
    )
    line = json.loads(rendered)
    assert line["payload"]["obj"] == "<weird>"
    assert line["payload"]["bytes"] == "abc"
    assert line["payload"]["list"] == [1, 2, "<weird>"]


def test_payload_supports_null_and_scalars(buffer_logger: JsonLinesLogger) -> None:
    buffer_logger.log("info", payload=None)
    buffer_logger.log("info", payload="text")
    buffer_logger.log("info", payload=42)
    buffer_logger.log("info", payload=True)
    lines = [
        json.loads(line) for line in buffer_logger._handle.getvalue().strip().split("\n")  # type: ignore[union-attr]
    ]
    assert lines[0]["payload"] is None
    assert lines[1]["payload"] == "text"
    assert lines[2]["payload"] == 42
    assert lines[3]["payload"] is True


# ---------------------------------------------------------------------------
# Convenience aliases
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("level_name", ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"])
def test_level_aliases_set_level_field(
    level_name: str, buffer_logger: JsonLinesLogger
) -> None:
    method = getattr(buffer_logger, level_name.lower())
    rendered = method("evt", payload={"k": "v"})
    line = json.loads(rendered)
    assert line["level"] == level_name


# ---------------------------------------------------------------------------
# Stdlib formatter bridge
# ---------------------------------------------------------------------------


def test_formatter_renders_record_with_required_fields() -> None:
    formatter = JsonLinesFormatter()
    record = logging.LogRecord(
        name="kco.worker",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="ignored",
        args=(),
        exc_info=None,
    )
    record.ts = "2026-01-01T00:00:00.000Z"
    record.trial_id = "trial_001"
    record.round = 5
    record.component = "kco.worker.trial"
    record.event = "candidate_evaluated"
    record.payload = {"ok": True}

    rendered = formatter.format(record)
    parsed = json.loads(rendered)
    assert parsed["level"] == "INFO"
    assert parsed["trial_id"] == "trial_001"
    assert parsed["round"] == 5
    assert parsed["event"] == "candidate_evaluated"
    assert parsed["payload"] == {"ok": True}


def test_formatter_falls_back_to_message_when_payload_missing() -> None:
    formatter = JsonLinesFormatter()
    record = logging.LogRecord(
        name="kco.worker",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="hello world",
        args=(),
        exc_info=None,
    )
    record.ts = "2026-01-01T00:00:00.000Z"
    record.trial_id = "trial_x"
    record.round = 0
    record.component = "kco.worker"
    record.event = "trial_started"
    # No ``payload`` attribute → falls back to ``msg``
    parsed = json.loads(formatter.format(record))
    assert parsed["payload"] == "hello world"


def test_configure_default_loggers_does_not_stack_handlers() -> None:
    configure_default_loggers(stream=io.StringIO())
    configure_default_loggers(stream=io.StringIO())
    root = logging.getLogger()
    json_handlers = [
        h
        for h in root.handlers
        if getattr(h, "_kco_json_handler", False)
    ]
    assert len(json_handlers) == 1


# ---------------------------------------------------------------------------
# Round record keep/discard log integration
# ---------------------------------------------------------------------------


def test_keep_discard_log_writer_uses_unified_event_field(
    tmp_path: Path,
) -> None:
    """A log line emitted via :func:`keep_discard_log_writer` is a
    structured JSON Lines event (not a raw ``RoundRecord``)."""

    runs_dir = tmp_path / "runs"
    logger = keep_discard_log_writer(
        runs_dir=runs_dir,
        trial_id="trial_unified",
        clock=_FrozenClock([1_700_000_000.0]),
        component="kco.worker.trial",
    )
    logger.context.round = 3
    logger.log(
        "candidate_evaluated",
        level="INFO",
        payload={
            "candidate_id": "c1",
            "decision": "keep",
            "score": 0.5,
            "first_divergence_event": "",
        },
    )
    logger.close()

    path = runs_dir / "trial_unified" / "keep_discard.log"
    line = json.loads(path.read_text(encoding="utf-8").strip())
    assert line["component"] == "kco.worker.trial"
    assert line["round"] == 3
    assert line["event"] == "candidate_evaluated"
    assert line["payload"]["candidate_id"] == "c1"


# ---------------------------------------------------------------------------
# Stress / large-volume
# ---------------------------------------------------------------------------


def test_logger_handles_many_lines_efficiently(tmp_path: Path) -> None:
    """1000 lines on the same file must round-trip identically."""

    runs_dir = tmp_path / "runs"
    logger = keep_discard_log_writer(
        runs_dir=runs_dir,
        trial_id="trial_bulk",
        clock=_FrozenClock([1_700_000_000.0]),
    )
    for round_idx in range(1, 1001):
        logger.context.round = round_idx
        logger.log(
            "candidate_evaluated",
            payload={"candidate_id": f"c{round_idx}", "score": round_idx / 1000.0},
        )
    logger.close()

    path = runs_dir / "trial_bulk" / "keep_discard.log"
    lines = read_json_lines(path)
    assert len(lines) == 1000
    for round_idx, line in enumerate(lines, start=1):
        assert line["round"] == round_idx
        assert line["payload"]["candidate_id"] == f"c{round_idx}"
        assert line["payload"]["score"] == round_idx / 1000.0


# ---------------------------------------------------------------------------
# Context manager / handle lifecycle
# ---------------------------------------------------------------------------


def test_logger_context_manager_closes_handle(tmp_path: Path) -> None:
    path = tmp_path / "cm.log"
    with JsonLinesLogger(path=path, clock=_FrozenClock([1_700_000_000.0])) as logger:
        logger.log("trial_started", payload={})
        assert logger._handle is not None  # type: ignore[union-attr]
    # After exit the handle is closed
    assert logger._handle is None  # type: ignore[union-attr]
    assert path.exists()


def test_logger_close_is_idempotent(tmp_path: Path) -> None:
    logger = JsonLinesLogger(path=tmp_path / "idem.log", clock=_FrozenClock([1_700_000_000.0]))
    logger.log("trial_started", payload={})
    logger.close()
    logger.close()  # must not raise
    assert logger._handle is None  # type: ignore[union-attr]


# ---------------------------------------------------------------------------
# Levels enum sanity
# ---------------------------------------------------------------------------


def test_allowed_log_levels_are_the_python_set() -> None:
    assert ALLOWED_LOG_LEVELS == frozenset(
        {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    )


# ---------------------------------------------------------------------------
# Concurrent appends within the same process
# ---------------------------------------------------------------------------


def test_concurrent_appends_are_serialised(tmp_path: Path) -> None:
    """Two threads writing through the same logger must not corrupt lines."""

    path = tmp_path / "concurrent.log"
    logger = JsonLinesLogger(path=path, clock=_FrozenClock([1_700_000_000.0]))

    def worker(prefix: str, count: int) -> None:
        for i in range(count):
            logger.log(
                "candidate_evaluated",
                payload={"prefix": prefix, "i": i},
            )

    threads = [
        threading.Thread(target=worker, args=("a", 50)),
        threading.Thread(target=worker, args=("b", 50)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    logger.close()

    lines = read_json_lines(path)
    assert len(lines) == 100
    # Every line parses as JSON (no torn writes).
    for line in lines:
        assert "candidate_evaluated" == line["event"]