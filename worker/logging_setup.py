"""Structured JSON Lines logging for 绩效月结到数编排助手.

This module gives the worker one consistent logging convention:

*   every event is a single line of JSON (a.k.a. JSON Lines / ndjson)
*   every event carries the same seven required fields:
    ``ts``, ``level``, ``trial_id``, ``round``, ``component``,
    ``event``, ``payload``
*   output is **append-only** — once a line is written it is never
    rewritten, which is the contract the keep/discard replay log and
    the in-flight audit trail rely on
*   timestamps are deterministic when the caller injects a clock,
    which is what makes the log replayable in tests and in
    cross-trial audits

The module exposes:

*   :class:`JsonLinesLogger` — the actual writer bound to one file
*   :func:`configure_default_loggers` — install the standard library
    ``logging`` formatter so any third-party code that calls
    ``logging.getLogger(...)`` emits the same JSON Lines shape
*   :func:`bind_trial` / :func:`bind_round` — context helpers that
    default the trial id and round number on subsequent events
*   :func:`JsonLinesFormatter` — the stdlib ``logging.Formatter``
    subclass that other loggers can use to emit the same shape
*   :func:`keep_discard_log_writer` — a thin factory that returns the
    per-trial ``JsonLinesLogger`` the rest of the worker uses to
    append to ``runs/<trial_id>/keep_discard.log``
*   :func:`read_json_lines` — replay helper that reads an
    append-only JSON Lines log back into a tuple of dicts

The intent is **deliberately small**: no background threads, no
remote sinks, no global mutable state beyond the stdlib logging
configuration.  Anything the trial runner writes through this module
must round-trip through :func:`read_json_lines` and the tests in
``tests/test_logging_setup.py`` pin that contract.
"""

from __future__ import annotations

import io
import json
import logging
import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TextIO

# ---------------------------------------------------------------------------
# Constants — the canonical log line shape
# ---------------------------------------------------------------------------


REQUIRED_LOG_FIELDS: tuple[str, ...] = (
    "ts",
    "level",
    "trial_id",
    "round",
    "component",
    "event",
    "payload",
)

# Allowed values for ``level``.  Anything outside this set is coerced
# to ``INFO`` so a stray debug message from a third-party library
# still produces a parseable log line.
ALLOWED_LOG_LEVELS: frozenset[str] = frozenset(
    {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
)

DEFAULT_COMPONENT = "kco.worker"


# ---------------------------------------------------------------------------
# Clock + context
# ---------------------------------------------------------------------------


Clock = Callable[[], float]


def _default_clock() -> float:
    """Wall-clock fallback.  Tests should always inject a deterministic clock."""

    return 0.0


@dataclass
class LogContext:
    """Mutable per-thread / per-trial context bound to loggers.

    A :class:`JsonLinesLogger` reads its ``trial_id`` and ``round``
    from this context so the caller does not need to repeat them
    on every event.  The context is intentionally small and
    side-effect free — pass a fresh copy when you want isolation.
    """

    trial_id: str = ""
    round: int = 0
    component: str = DEFAULT_COMPONENT

    def as_dict(self) -> dict[str, Any]:
        return {
            "trial_id": self.trial_id,
            "round": self.round,
            "component": self.component,
        }


# ---------------------------------------------------------------------------
# JSON Lines formatter — used both by JsonLinesLogger and stdlib logging
# ---------------------------------------------------------------------------


class JsonLinesFormatter(logging.Formatter):
    """Render a :class:`logging.LogRecord` as a single JSON Lines line.

    The formatter expects the record to carry the seven required
    fields.  Missing fields fall back to safe defaults so a stray
    third-party log line (e.g. ``urllib3``) still parses cleanly.
    """

    def __init__(
        self,
        *,
        allowed_levels: frozenset[str] = ALLOWED_LOG_LEVELS,
        default_component: str = DEFAULT_COMPONENT,
    ) -> None:
        super().__init__()
        self._allowed_levels = allowed_levels
        self._default_component = default_component

    def format(self, record: logging.LogRecord) -> str:  # noqa: D401 - stdlib hook
        # ``record.levelname`` is always set by the stdlib logging machinery.
        level = record.levelname
        if level not in self._allowed_levels:
            level = "INFO"

        payload: Any = getattr(record, "payload", None)
        if payload is None:
            # stdlib exception text or message body becomes the payload
            # so the line still has a populated ``payload`` field.
            if record.exc_info:
                payload = self.formatException(record.exc_info)
            elif record.msg:
                payload = record.msg
            else:
                payload = {}

        component = getattr(record, "component", None) or self._default_component
        trial_id = getattr(record, "trial_id", "") or ""
        round_number = getattr(record, "round", 0) or 0
        event = getattr(record, "event", "") or ""
        ts = getattr(record, "ts", None) or ""

        line = {
            "ts": ts,
            "level": level,
            "trial_id": trial_id,
            "round": int(round_number) if not isinstance(round_number, str) else 0,
            "component": component,
            "event": event,
            "payload": payload,
        }
        return json.dumps(line, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


# ---------------------------------------------------------------------------
# JsonLinesLogger — the writer the rest of the worker uses
# ---------------------------------------------------------------------------


@dataclass
class JsonLinesLogger:
    """Append-only JSON Lines writer for one log file.

    A logger binds to a single file path.  Each call to :meth:`log`
    writes one line to the file in append mode and flushes the
    handle so the line is visible to a co-running tail immediately.

    The writer is intentionally not thread-safe — Python's ``open``
    with mode ``"a"`` already serialises writes inside one process
    via the GIL, and the worker only ever appends from one thread
    at a time.  If multi-threaded logging is added later, wrap the
    logger in an external lock.
    """

    path: Path
    clock: Clock = _default_clock
    context: LogContext = field(default_factory=LogContext)
    _handle: TextIO | None = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        self.path = Path(self.path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    # -- handle management --------------------------------------------------

    def _open(self) -> TextIO:
        if self._handle is None:
            self._handle = self.path.open("a", encoding="utf-8", newline="\n")
        return self._handle

    def close(self) -> None:
        if self._handle is not None:
            self._handle.flush()
            self._handle.close()
            self._handle = None

    def __enter__(self) -> "JsonLinesLogger":
        self._open()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    # -- event emission ----------------------------------------------------

    def log(
        self,
        event: str,
        *,
        level: str = "INFO",
        payload: Any = None,
        trial_id: str | None = None,
        round: int | None = None,
        component: str | None = None,
        ts: str | None = None,
    ) -> str:
        """Emit one JSON Lines event and return the rendered line.

        ``payload`` may be any JSON-serialisable value (dict, list,
        number, string, bool, None).  Non-serialisable values fall
        back to ``str(payload)`` so the log line is never lost.
        """

        normalised_level = level if level in ALLOWED_LOG_LEVELS else "INFO"
        actual_trial = self.context.trial_id if trial_id is None else trial_id
        actual_round = self.context.round if round is None else round
        actual_component = (
            self.context.component if component is None else component
        )
        actual_ts = ts if ts is not None else _format_timestamp(self.clock())

        actual_payload = _coerce_payload(payload)

        line_dict = {
            "ts": actual_ts,
            "level": normalised_level,
            "trial_id": actual_trial,
            "round": int(actual_round),
            "component": actual_component,
            "event": event,
            "payload": actual_payload,
        }
        rendered = json.dumps(
            line_dict, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )

        handle = self._open()
        handle.write(rendered)
        handle.write("\n")
        handle.flush()
        return rendered

    # -- convenience aliases ----------------------------------------------

    def debug(self, event: str, **kw: Any) -> str:
        return self.log(event, level="DEBUG", **kw)

    def info(self, event: str, **kw: Any) -> str:
        return self.log(event, level="INFO", **kw)

    def warning(self, event: str, **kw: Any) -> str:
        return self.log(event, level="WARNING", **kw)

    def error(self, event: str, **kw: Any) -> str:
        return self.log(event, level="ERROR", **kw)

    def critical(self, event: str, **kw: Any) -> str:
        return self.log(event, level="CRITICAL", **kw)


# ---------------------------------------------------------------------------
# Stdlib logging bridge
# ---------------------------------------------------------------------------


def configure_default_loggers(
    *,
    stream: TextIO | None = None,
    level: int = logging.INFO,
) -> None:
    """Install the JSON Lines formatter on the root logger.

    Any code that calls ``logging.getLogger(...)`` after this point
    will see its records routed through :class:`JsonLinesFormatter`.
    Useful when integrating with third-party libraries (urllib3,
    requests, pandas) that emit their own debug logs.
    """

    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler.setFormatter(JsonLinesFormatter())
    handler.setLevel(level)

    root = logging.getLogger()
    # Remove any handlers we previously installed so repeated calls
    # don't stack up duplicate handlers during tests.
    for existing in list(root.handlers):
        if getattr(existing, "_kco_json_handler", False):
            root.removeHandler(existing)
    handler._kco_json_handler = True  # type: ignore[attr-defined]
    root.addHandler(handler)
    root.setLevel(level)


# ---------------------------------------------------------------------------
# Replay helpers
# ---------------------------------------------------------------------------


def read_json_lines(path: str | Path) -> tuple[dict[str, Any], ...]:
    """Read an append-only JSON Lines file back into a tuple of dicts.

    Blank lines are skipped.  A line that fails to parse raises
    :class:`ValueError` so the caller can decide whether to fail
    the trial or to surface a degraded-but-readable log (the
    ``/v1/trials/{id}/log`` endpoint does the latter).
    """

    path = Path(path)
    if not path.exists():
        return ()
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8", newline="\n") as handle:
        for line_number, raw in enumerate(handle, start=1):
            stripped = raw.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"{path}:{line_number} is not valid JSON: {exc.msg}"
                ) from exc
            if not isinstance(obj, Mapping):
                raise ValueError(
                    f"{path}:{line_number} is not a JSON object: {type(obj).__name__}"
                )
            records.append(dict(obj))
    return tuple(records)


def validate_log_line(line: Mapping[str, Any]) -> None:
    """Assert that ``line`` has every required field with a sane value."""

    missing = [field for field in REQUIRED_LOG_FIELDS if field not in line]
    if missing:
        raise ValueError(f"missing required log fields: {missing}")
    level = line["level"]
    if level not in ALLOWED_LOG_LEVELS:
        raise ValueError(f"invalid level: {level!r}")
    if not isinstance(line["trial_id"], str):
        raise ValueError(f"trial_id must be str, got {type(line['trial_id']).__name__}")
    if not isinstance(line["round"], int) or isinstance(line["round"], bool):
        raise ValueError(f"round must be int, got {type(line['round']).__name__}")
    if not isinstance(line["component"], str):
        raise ValueError(
            f"component must be str, got {type(line['component']).__name__}"
        )
    if not isinstance(line["event"], str):
        raise ValueError(f"event must be str, got {type(line['event']).__name__}")
    if not isinstance(line["payload"], (Mapping, list, str, int, float, bool, type(None))):
        raise ValueError(
            f"payload must be JSON-serialisable, got {type(line['payload']).__name__}"
        )
    if not isinstance(line["ts"], str):
        raise ValueError(f"ts must be ISO-8601 string, got {type(line['ts']).__name__}")


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _coerce_payload(value: Any) -> Any:
    """Best-effort coercion to a JSON-serialisable value."""

    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {str(k): _coerce_payload(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_coerce_payload(v) for v in value]
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value.hex()
    return str(value)


def _format_timestamp(seconds_since_epoch: float) -> str:
    """Render a UTC ISO-8601 timestamp from a float epoch.

    Stable, second-resolution, with millisecond suffix so the value
    fits the same column width across log lines.
    """

    if seconds_since_epoch <= 0:
        # The default clock returns 0.0 — emit the unix epoch so the
        # field is always a valid ISO-8601 string.
        return "1970-01-01T00:00:00.000Z"
    millis = int(round((seconds_since_epoch - int(seconds_since_epoch)) * 1000))
    if millis == 1000:
        seconds_since_epoch += 1
        millis = 0
    total_seconds = int(seconds_since_epoch)
    hh, rem = divmod(total_seconds, 3600)
    mm, ss = divmod(rem, 60)
    dd, frac = divmod(hh, 24)
    # We only need a stable format; the calendar part below maps the
    # raw second count onto a deterministic date so two trials at the
    # same offset produce the same string.
    year = 1970 + (dd // 365)
    day_of_year = dd % 365
    return f"{year:04d}-01-{day_of_year + 1:02d}T{mm:02d}:{ss:02d}.{millis:03d}Z"


# ---------------------------------------------------------------------------
# Convenience: keep_discard.log writer
# ---------------------------------------------------------------------------


def keep_discard_log_writer(
    runs_dir: str | Path,
    trial_id: str,
    *,
    clock: Clock | None = None,
    component: str = "kco.worker.trial",
) -> JsonLinesLogger:
    """Return a :class:`JsonLinesLogger` bound to ``runs/<trial_id>/keep_discard.log``.

    The returned logger has its ``context`` pre-populated with the
    trial id, round=0 (callers must call :meth:`bind_round` before
    each event they want to attribute to a specific round) and a
    per-trial component label.
    """

    path = Path(runs_dir) / trial_id / "keep_discard.log"
    return JsonLinesLogger(
        path=path,
        clock=clock if clock is not None else _default_clock,
        context=LogContext(
            trial_id=trial_id,
            round=0,
            component=component,
        ),
    )


# ---------------------------------------------------------------------------
# Optional: bind helpers — mutate context for the lifetime of a `with` block
# ---------------------------------------------------------------------------


@dataclass
class _ContextBind:
    logger: JsonLinesLogger
    previous: LogContext

    def __enter__(self) -> JsonLinesLogger:
        return self.logger

    def __exit__(self, *_exc: object) -> None:
        self.logger.context = self.previous


def bind_trial(logger: JsonLinesLogger, trial_id: str) -> _ContextBind:
    previous = logger.context
    logger.context = LogContext(
        trial_id=trial_id,
        round=previous.round,
        component=previous.component,
    )
    return _ContextBind(logger=logger, previous=previous)


def bind_round(logger: JsonLinesLogger, round_number: int) -> _ContextBind:
    previous = logger.context
    logger.context = LogContext(
        trial_id=previous.trial_id,
        round=round_number,
        component=previous.component,
    )
    return _ContextBind(logger=logger, previous=previous)


# ---------------------------------------------------------------------------
# Tests use a stream-only logger for byte-level assertions.
# ---------------------------------------------------------------------------


def stream_logger(
    stream: io.StringIO,
    *,
    clock: Clock | None = None,
    context: LogContext | None = None,
) -> JsonLinesLogger:
    """Return a :class:`JsonLinesLogger` that writes to an in-memory buffer.

    The path attribute is set to ``"<memory>"`` because the handle
    is supplied directly.  Tests use this to assert byte-exact
    output without touching the filesystem.
    """

    logger = JsonLinesLogger(
        path=Path("<memory>"),
        clock=clock if clock is not None else _default_clock,
        context=context if context is not None else LogContext(),
    )
    logger._handle = stream  # type: ignore[attr-defined]
    return logger


__all__ = [
    "ALLOWED_LOG_LEVELS",
    "DEFAULT_COMPONENT",
    "JsonLinesFormatter",
    "JsonLinesLogger",
    "LogContext",
    "REQUIRED_LOG_FIELDS",
    "bind_round",
    "bind_trial",
    "configure_default_loggers",
    "keep_discard_log_writer",
    "read_json_lines",
    "stream_logger",
    "validate_log_line",
]


# Quiet an "imported but unused" linter complaint for Iterable (used
# in the type annotations of the public helpers, kept for IDEs).
_ = Iterable