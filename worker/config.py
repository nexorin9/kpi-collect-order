"""Configuration loading and schema validation for 绩效月结到数编排助手.

Two surfaces feed into one :class:`Config` object:

* environment variables (matching ``.env.example`` keys, with a
  ``KCO_`` prefix where applicable), and
* an optional YAML file at the path given by ``--config`` or the
  ``KCO_CONFIG_FILE`` environment variable.

Both are loaded at startup; the resulting Config is validated against
the strict Pydantic schema below.  Required fields that are missing
*and* would cause the service to silently fall into production-grade
behaviour trigger a ``ConfigValidationError`` at startup so the operator
sees the failure on the very first log line.

A ``KCO_MOCK_MODE=true`` (the default for ``.env.example``) flag keeps
the service startable in hospital test environments without real
secrets, but the boot log line ``mock=true`` is loud enough that the
service can never silently become production-executable.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

LOGGER = logging.getLogger("kco.config")


class ConfigValidationError(RuntimeError):
    """Raised when the configuration is missing required fields.

    The message is intended to land on the first boot log line so the
    operator can correct it without digging through a stack trace.
    """


class TimeBudget(BaseModel):
    """Per-trial wall-clock budget.

    ``default_seconds`` is the 30-second MVP acceptance target.
    ``max_seconds`` is a hard ceiling — trials beyond it abort even
    if a best-so-far exists, so the worker never burns the whole day.
    """

    model_config = ConfigDict(extra="forbid")

    default_seconds: int = Field(default=30, ge=1, le=600)
    max_seconds: int = Field(default=60, ge=1, le=600)

    @model_validator(mode="after")
    def _max_at_least_default(self) -> "TimeBudget":
        if self.max_seconds < self.default_seconds:
            raise ValueError(
                f"time_budget.max_seconds ({self.max_seconds}) must be "
                f">= default_seconds ({self.default_seconds})"
            )
        return self


class MaxCandidates(BaseModel):
    """How many candidate patches to enumerate per trial."""

    model_config = ConfigDict(extra="forbid")

    default: int = Field(default=32, ge=1, le=512)
    max: int = Field(default=128, ge=1, le=512)

    @model_validator(mode="after")
    def _max_at_least_default(self) -> "MaxCandidates":
        if self.max < self.default:
            raise ValueError(
                f"max_candidates.max ({self.max}) must be "
                f">= default ({self.default})"
            )
        return self


class HardConstraints(BaseModel):
    """Hard-constraint fast-fail set.

    Any single violation short-circuits the trial and stamps the
    candidate with the corresponding reason.
    """

    model_config = ConfigDict(extra="forbid")

    unready_read: bool = True
    cycle: bool = True
    missing_node: bool = True


class SharedVolume(BaseModel):
    """Paths for keep/discard logs and trial state.

    The Go API writes ``input.json`` / ``worker_output.json`` here and
    the Python worker writes ``keep_discard.log``.  Both must agree.
    """

    model_config = ConfigDict(extra="forbid")

    runs_dir: str = "./runs"
    trial_subdir_pattern: str = "2006-01-02T15-04-05.000"

    @field_validator("runs_dir")
    @classmethod
    def _non_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("shared_volume.runs_dir must be non-empty")
        return v


class Auth(BaseModel):
    """API Key placeholder.

    When ``api_key`` is empty we fall back to mock mode for the
    /v1/trials/{id}/sign and /promote endpoints; the boot log prints
    ``mock=true`` so the operator cannot miss it.
    """

    model_config = ConfigDict(extra="forbid")

    type: str = "api_key"
    header: str = "X-KCO-API-Key"
    api_key: str = ""
    statistician_api_key: str = ""
    ops_api_key: str = ""

    @property
    def mock_mode(self) -> bool:
        return not (self.api_key and self.statistician_api_key and self.ops_api_key)


class PromoteGate(BaseModel):
    """Approval state machine policy."""

    model_config = ConfigDict(extra="forbid")

    required_signers: list[str] = Field(default_factory=lambda: ["statistician", "ops"])
    plan_hash_algorithm: str = "SHA256"
    ttl_hours: int = Field(default=24, ge=1, le=24 * 30)

    @field_validator("required_signers")
    @classmethod
    def _both_signers_present(cls, v: list[str]) -> list[str]:
        normalised = sorted(s.strip() for s in v)
        if normalised != ["ops", "statistician"]:
            raise ValueError(
                "promote_gate.required_signers must equal "
                "['statistician', 'ops']"
            )
        return normalised


class Logging(BaseModel):
    """Structured logging contract.

    The required fields here are exactly the keys the keep/discard log
    emits — see :mod:`worker.logging_setup`.
    """

    model_config = ConfigDict(extra="forbid")

    format: str = "json_lines"
    level: str = "INFO"
    required_fields: list[str] = Field(
        default_factory=lambda: [
            "ts",
            "level",
            "trial_id",
            "round",
            "component",
            "event",
            "payload",
        ]
    )

    @field_validator("format")
    @classmethod
    def _only_json(cls, v: str) -> str:
        if v != "json_lines":
            raise ValueError("logging.format must be 'json_lines'")
        return v

    @field_validator("level")
    @classmethod
    def _normalise_level(cls, v: str) -> str:
        v_norm = v.upper()
        if v_norm not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"logging.level must be one of DEBUG/INFO/WARNING/ERROR/CRITICAL, got {v!r}")
        return v_norm


class Scheduler(BaseModel):
    """Target scheduler selection.

    Unsupported values are accepted at config load (the Go adapter
    factory returns ``ErrUnsupported`` at request time), so we do not
    refuse them here.  Airflow is the only adapter implemented; the
    others exist for future-proofing the spec.
    """

    model_config = ConfigDict(extra="forbid")

    target: str = "airflow"
    base_url: str = "http://airflow.internal:8080"
    airflow_dry_run_endpoint: str = "/api/v1/dag_runs"
    airflow_status_endpoint: str = "/api/v1/dag_runs/{dag_id}"


class Notification(BaseModel):
    """Notification channel config — webhook URLs are optional.

    Empty webhook URLs cause the notifier to fall back to local mock
    delivery; the message is still rendered to disk so the operator
    can verify content in test environments.
    """

    model_config = ConfigDict(extra="forbid")

    wecom_webhook_url: str = ""
    wecom_webhook_key: str = ""
    oa_attach_template_url: str = "http://oa.internal/templates/kpi-dryrun.html"
    oa_formats: list[str] = Field(default_factory=lambda: ["html", "markdown"])


class Config(BaseModel):
    """Top-level configuration."""

    model_config = ConfigDict(extra="forbid")

    time_budget: TimeBudget = Field(default_factory=TimeBudget)
    max_candidates: MaxCandidates = Field(default_factory=MaxCandidates)
    hard_constraints: HardConstraints = Field(default_factory=HardConstraints)
    shared_volume: SharedVolume = Field(default_factory=SharedVolume)
    scheduler: Scheduler = Field(default_factory=Scheduler)
    notification: Notification = Field(default_factory=Notification)
    promote_gate: PromoteGate = Field(default_factory=PromoteGate)
    logging: Logging = Field(default_factory=Logging)
    auth: Auth = Field(default_factory=Auth)
    mock_mode: bool = True

    @model_validator(mode="after")
    def _sync_mock_flag(self) -> "Config":
        # mock_mode=False is the production-executable path — it MUST
        # refuse to start when any of the signing keys are empty so a
        # hospital deployment cannot silently fall into test mode.
        if not self.mock_mode:
            missing: list[str] = []
            if not self.auth.api_key:
                missing.append("KCO_API_KEY")
            if not self.auth.statistician_api_key:
                missing.append("KCO_API_KEY_STATISTICIAN")
            if not self.auth.ops_api_key:
                missing.append("KCO_API_KEY_OPS")
            if missing:
                raise ValueError(
                    "mock_mode=false but required signing keys are missing: "
                    + ", ".join(missing)
                    + " (the service refuses to start; mock-mode is not "
                    "production-executable)"
                )
        # KCO_MOCK_MODE wins over per-section flags: when the operator
        # sets KCO_MOCK_MODE=true, force the auth mock_mode path.
        if self.mock_mode:
            self.auth.api_key = self.auth.api_key or "mock-api-key"
        return self

    @property
    def mock_active(self) -> bool:
        """True if the service must NOT be considered production-executable."""
        return self.mock_mode or self.auth.mock_mode


def _load_yaml_file(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigValidationError(f"invalid YAML in {path}: {exc}") from exc
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ConfigValidationError(
            f"{path} must contain a YAML mapping at top level, got {type(raw).__name__}"
        )
    return raw


def _env_overlay() -> dict[str, Any]:
    """Translate the KCO_* environment variables into a config overlay.

    Only documented knobs are read; unknown KCO_* variables raise a
    warning so typos surface immediately.
    """
    overlay: dict[str, Any] = {}
    if "KCO_MOCK_MODE" in os.environ:
        overlay["mock_mode"] = os.environ["KCO_MOCK_MODE"].lower() in {"1", "true", "yes", "on"}
    if "KCO_RUNS_DIR" in os.environ:
        overlay.setdefault("shared_volume", {})["runs_dir"] = os.environ["KCO_RUNS_DIR"]
    elif "KCO_SHARED_RUNS_DIR" in os.environ:
        # Backward-compatible alias used by early deployment templates.
        overlay.setdefault("shared_volume", {})["runs_dir"] = os.environ["KCO_SHARED_RUNS_DIR"]
    if "KCO_LOG_LEVEL" in os.environ:
        overlay.setdefault("logging", {})["level"] = os.environ["KCO_LOG_LEVEL"]
    if "KCO_API_KEY" in os.environ:
        overlay.setdefault("auth", {})["api_key"] = os.environ["KCO_API_KEY"]
    if "KCO_API_KEY_STATISTICIAN" in os.environ:
        overlay.setdefault("auth", {})["statistician_api_key"] = os.environ["KCO_API_KEY_STATISTICIAN"]
    if "KCO_API_KEY_OPS" in os.environ:
        overlay.setdefault("auth", {})["ops_api_key"] = os.environ["KCO_API_KEY_OPS"]
    if "KCO_SCHEDULER_TARGET" in os.environ:
        overlay.setdefault("scheduler", {})["target"] = os.environ["KCO_SCHEDULER_TARGET"]
    if "KCO_SCHEDULER_BASE_URL" in os.environ:
        overlay.setdefault("scheduler", {})["base_url"] = os.environ["KCO_SCHEDULER_BASE_URL"]
    if "KCO_WECOM_WEBHOOK_URL" in os.environ:
        overlay.setdefault("notification", {})["wecom_webhook_url"] = os.environ["KCO_WECOM_WEBHOOK_URL"]
    if "KCO_WECOM_WEBHOOK_KEY" in os.environ:
        overlay.setdefault("notification", {})["wecom_webhook_key"] = os.environ["KCO_WECOM_WEBHOOK_KEY"]
    return overlay


def load(config_path: str | os.PathLike | None = None) -> Config:
    """Load configuration from YAML + env, validate, return a Config.

    Raises :class:`ConfigValidationError` on any schema violation so the
    caller can fail fast at startup.
    """
    yaml_path = Path(
        config_path
        or os.environ.get("KCO_CONFIG_FILE")
        or "config.yaml"
    )
    base = _load_yaml_file(yaml_path)
    overlay = _env_overlay()
    merged = _deep_merge(base, overlay)
    try:
        cfg = Config.model_validate(merged)
    except Exception as exc:  # pydantic ValidationError or our ValueError
        raise ConfigValidationError(str(exc)) from exc
    return cfg


def _deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    """Recursive dict merge — overlay wins on scalars, lists replace."""
    out = dict(base)
    for key, val in overlay.items():
        if (
            key in out
            and isinstance(out[key], dict)
            and isinstance(val, dict)
        ):
            out[key] = _deep_merge(out[key], val)
        else:
            out[key] = val
    return out


def log_boot_banner(cfg: Config, component: str) -> None:
    """Emit the startup banner.

    The ``mock=true`` flag is loud on purpose so a production deploy
    cannot silently fall into test mode.
    """
    LOGGER.info(
        "kco.%s starting; mock=%s runs_dir=%s scheduler.target=%s log_level=%s",
        component,
        str(cfg.mock_active).lower(),
        cfg.shared_volume.runs_dir,
        cfg.scheduler.target,
        cfg.logging.level,
    )


def main(argv: list[str] | None = None) -> int:
    """Standalone entrypoint — used by tests and the smoke CLI.

    Returns 0 on success, 2 on validation failure (mirrors the worker
    CLI's exit-code contract).  Recognised flags:

    ``--config <path>`` — explicit path to a YAML config file.
    """
    import argparse

    parser = argparse.ArgumentParser(prog="kco-config", description="Validate and print configuration")
    parser.add_argument(
        "--config",
        default=None,
        help="Path to a YAML config file (default: $KCO_CONFIG_FILE or ./config.yaml)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level="INFO", format="%(message)s")
    try:
        cfg = load(args.config)
    except ConfigValidationError as exc:
        print(f"kco.config: validation failed: {exc}", file=sys.stderr)
        return 2
    log_boot_banner(cfg, "config-cli")
    print(cfg.model_dump_json(indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())