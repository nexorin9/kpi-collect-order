"""Tests for :mod:`worker.config`.

Covers YAML loading, env overlay, schema validation, mock-mode
enforcement and the boot banner.  These tests are independent of the
HTTP layer; they validate the contract the Go layer relies on via
``runs/<trial_id>/keep_discard.log`` field names.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

import pytest

from worker.config import (
    Auth,
    Config,
    ConfigValidationError,
    HardConstraints,
    Logging,
    MaxCandidates,
    PromoteGate,
    SharedVolume,
    TimeBudget,
    _deep_merge,
    _env_overlay,
    load,
    log_boot_banner,
    main as config_main,
)


# ---------------------------------------------------------------------------
# TimeBudget
# ---------------------------------------------------------------------------


class TestTimeBudget:
    def test_defaults_match_mvp_acceptance(self) -> None:
        tb = TimeBudget()
        assert tb.default_seconds == 30
        assert tb.max_seconds == 60

    def test_max_must_be_greater_than_default(self) -> None:
        with pytest.raises(ValueError, match="max_seconds"):
            TimeBudget(default_seconds=60, max_seconds=30)

    def test_rejects_zero(self) -> None:
        with pytest.raises(ValueError):
            TimeBudget(default_seconds=0, max_seconds=0)

    def test_extra_keys_rejected(self) -> None:
        with pytest.raises(Exception):
            TimeBudget(default_seconds=10, max_seconds=20, surprise="nope")  # type: ignore[call-arg]


# ---------------------------------------------------------------------------
# MaxCandidates
# ---------------------------------------------------------------------------


class TestMaxCandidates:
    def test_defaults(self) -> None:
        mc = MaxCandidates()
        assert mc.default == 32
        assert mc.max == 128

    def test_max_must_be_greater_than_default(self) -> None:
        with pytest.raises(ValueError):
            MaxCandidates(default=64, max=10)


# ---------------------------------------------------------------------------
# PromoteGate
# ---------------------------------------------------------------------------


class TestPromoteGate:
    def test_default_signers(self) -> None:
        pg = PromoteGate()
        assert sorted(pg.required_signers) == ["ops", "statistician"]

    def test_rejects_alternative_signers(self) -> None:
        with pytest.raises(ValueError, match="required_signers"):
            PromoteGate(required_signers=["admin"])  # type: ignore[arg-type]

    def test_ttl_too_large_rejected(self) -> None:
        with pytest.raises(ValueError):
            PromoteGate(ttl_hours=24 * 365)


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------


class TestLoggingConfig:
    def test_default_format_json_lines(self) -> None:
        lg = Logging()
        assert lg.format == "json_lines"
        assert lg.level == "INFO"
        assert "ts" in lg.required_fields
        assert "trial_id" in lg.required_fields

    def test_normalises_level_case(self) -> None:
        lg = Logging(level="debug")
        assert lg.level == "DEBUG"

    def test_rejects_unknown_level(self) -> None:
        with pytest.raises(ValueError):
            Logging(level="TRACE")

    def test_rejects_non_json_format(self) -> None:
        with pytest.raises(ValueError):
            Logging(format="plain")


# ---------------------------------------------------------------------------
# HardConstraints
# ---------------------------------------------------------------------------


class TestHardConstraints:
    def test_all_three_enabled_by_default(self) -> None:
        hc = HardConstraints()
        assert hc.unready_read and hc.cycle and hc.missing_node


# ---------------------------------------------------------------------------
# SharedVolume
# ---------------------------------------------------------------------------


class TestSharedVolume:
    def test_default_runs_dir(self) -> None:
        sv = SharedVolume()
        assert sv.runs_dir == "./runs"

    def test_rejects_empty_runs_dir(self) -> None:
        with pytest.raises(ValueError):
            SharedVolume(runs_dir="   ")


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------


class TestAuth:
    def test_mock_when_all_keys_blank(self) -> None:
        a = Auth()
        assert a.mock_mode is True

    def test_not_mock_when_keys_present(self) -> None:
        a = Auth(api_key="k", statistician_api_key="stk", ops_api_key="ops")
        assert a.mock_mode is False


# ---------------------------------------------------------------------------
# _deep_merge helper
# ---------------------------------------------------------------------------


class TestDeepMerge:
    def test_overlay_wins_on_scalars(self) -> None:
        assert _deep_merge({"a": 1}, {"a": 2}) == {"a": 2}

    def test_recursive_dict_merge(self) -> None:
        base = {"x": {"y": 1, "z": 2}}
        overlay = {"x": {"y": 99}}
        assert _deep_merge(base, overlay) == {"x": {"y": 99, "z": 2}}

    def test_list_replaces_not_concatenates(self) -> None:
        assert _deep_merge({"a": [1, 2]}, {"a": [3]}) == {"a": [3]}

    def test_new_keys_added(self) -> None:
        assert _deep_merge({"a": 1}, {"b": 2}) == {"a": 1, "b": 2}


# ---------------------------------------------------------------------------
# _env_overlay
# ---------------------------------------------------------------------------


class TestEnvOverlay:
    def test_kco_mock_mode_parsing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("KCO_MOCK_MODE", "true")
        assert _env_overlay()["mock_mode"] is True
        monkeypatch.setenv("KCO_MOCK_MODE", "false")
        assert _env_overlay()["mock_mode"] is False
        monkeypatch.setenv("KCO_MOCK_MODE", "1")
        assert _env_overlay()["mock_mode"] is True
        monkeypatch.delenv("KCO_MOCK_MODE", raising=False)
        assert "mock_mode" not in _env_overlay()

    def test_runs_dir_overlay(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("KCO_RUNS_DIR", "/var/runs")
        overlay = _env_overlay()
        assert overlay["shared_volume"]["runs_dir"] == "/var/runs"

    def test_shared_runs_dir_legacy_alias(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("KCO_RUNS_DIR", raising=False)
        monkeypatch.setenv("KCO_SHARED_RUNS_DIR", "/legacy/runs")
        assert _env_overlay()["shared_volume"]["runs_dir"] == "/legacy/runs"


# ---------------------------------------------------------------------------
# load() integration
# ---------------------------------------------------------------------------


class TestLoad:
    def test_defaults_when_no_yaml_and_no_env(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.chdir(tmp_path)
        for k in (
            "KCO_MOCK_MODE",
            "KCO_RUNS_DIR",
            "KCO_LOG_LEVEL",
            "KCO_API_KEY",
            "KCO_API_KEY_STATISTICIAN",
            "KCO_API_KEY_OPS",
            "KCO_SCHEDULER_TARGET",
            "KCO_SCHEDULER_BASE_URL",
            "KCO_WECOM_WEBHOOK_URL",
            "KCO_WECOM_WEBHOOK_KEY",
            "KCO_CONFIG_FILE",
        ):
            monkeypatch.delenv(k, raising=False)
        cfg = load()
        assert cfg.mock_mode is True
        assert cfg.shared_volume.runs_dir == "./runs"
        assert cfg.scheduler.target == "airflow"
        assert cfg.auth.mock_mode is True
        assert cfg.logging.level == "INFO"

    def test_repository_yaml_example_matches_schema(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv("KCO_API_KEY", raising=False)
        monkeypatch.delenv("KCO_API_KEY_STATISTICIAN", raising=False)
        monkeypatch.delenv("KCO_API_KEY_OPS", raising=False)
        example = Path(__file__).parents[1] / "config.yaml.example"
        cfg = load(example)
        assert cfg.time_budget.default_seconds == 30
        assert cfg.max_candidates.max == 128
        assert cfg.hard_constraints.unready_read is True
        assert cfg.scheduler.airflow_dry_run_endpoint == "/api/v1/dag_runs"
        assert cfg.auth.mock_mode is True

    def test_yaml_overrides(self, tmp_path: Path) -> None:
        cfg_file = tmp_path / "config.yaml"
        cfg_file.write_text(
            "time_budget:\n  default_seconds: 12\n  max_seconds: 24\n"
            "shared_volume:\n  runs_dir: /var/lib/kco/runs\n",
            encoding="utf-8",
        )
        cfg = load(cfg_file)
        assert cfg.time_budget.default_seconds == 12
        assert cfg.time_budget.max_seconds == 24
        assert cfg.shared_volume.runs_dir == "/var/lib/kco/runs"

    def test_env_overrides_yaml(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cfg_file = tmp_path / "config.yaml"
        cfg_file.write_text(
            "shared_volume:\n  runs_dir: /from/yaml\n",
            encoding="utf-8",
        )
        monkeypatch.setenv("KCO_RUNS_DIR", "/from/env")
        cfg = load(cfg_file)
        assert cfg.shared_volume.runs_dir == "/from/env"

    def test_invalid_yaml_raises_validation_error(
        self, tmp_path: Path
    ) -> None:
        cfg_file = tmp_path / "bad.yaml"
        cfg_file.write_text("time_budget: [unbalanced", encoding="utf-8")
        with pytest.raises(ConfigValidationError):
            load(cfg_file)

    def test_yaml_top_level_must_be_mapping(
        self, tmp_path: Path
    ) -> None:
        cfg_file = tmp_path / "list.yaml"
        cfg_file.write_text("- 1\n- 2\n", encoding="utf-8")
        with pytest.raises(ConfigValidationError):
            load(cfg_file)

    def test_invalid_max_candidates_rejected(
        self, tmp_path: Path
    ) -> None:
        cfg_file = tmp_path / "config.yaml"
        cfg_file.write_text(
            "max_candidates:\n  default: 100\n  max: 50\n",
            encoding="utf-8",
        )
        with pytest.raises(ConfigValidationError, match="max_candidates"):
            load(cfg_file)

    def test_unknown_required_signers_rejected(
        self, tmp_path: Path
    ) -> None:
        cfg_file = tmp_path / "config.yaml"
        cfg_file.write_text(
            "promote_gate:\n  required_signers: [admin]\n",
            encoding="utf-8",
        )
        with pytest.raises(ConfigValidationError, match="required_signers"):
            load(cfg_file)

    def test_mock_active_property(self) -> None:
        cfg = Config()
        assert cfg.mock_active is True
        cfg.mock_mode = False
        cfg.auth.api_key = "k"
        cfg.auth.statistician_api_key = "stk"
        cfg.auth.ops_api_key = "ops"
        assert cfg.mock_active is False


# ---------------------------------------------------------------------------
# log_boot_banner
# ---------------------------------------------------------------------------


class TestBootBanner:
    def test_logs_mock_true_loudly(self, caplog: pytest.LogCaptureFixture) -> None:
        cfg = Config()
        with caplog.at_level(logging.INFO):
            log_boot_banner(cfg, "test-component")
        joined = "\n".join(record.getMessage() for record in caplog.records)
        assert "mock=true" in joined
        assert "test-component" in joined
        assert cfg.shared_volume.runs_dir in joined


# ---------------------------------------------------------------------------
# CLI main()
# ---------------------------------------------------------------------------


class TestCLI:
    def test_main_returns_0_on_valid_config(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        monkeypatch.chdir(tmp_path)
        for k in (
            "KCO_MOCK_MODE",
            "KCO_RUNS_DIR",
            "KCO_LOG_LEVEL",
            "KCO_API_KEY",
            "KCO_API_KEY_STATISTICIAN",
            "KCO_API_KEY_OPS",
            "KCO_SCHEDULER_TARGET",
            "KCO_SCHEDULER_BASE_URL",
            "KCO_WECOM_WEBHOOK_URL",
            "KCO_WECOM_WEBHOOK_KEY",
            "KCO_CONFIG_FILE",
        ):
            monkeypatch.delenv(k, raising=False)
        rc = config_main([])
        captured = capsys.readouterr()
        assert rc == 0
        # stdout is the dumped config; it must be valid JSON.
        payload = json.loads(captured.out.split("\n\n")[-1].strip())
        assert "time_budget" in payload
        assert "shared_volume" in payload

    def test_main_returns_2_on_invalid_config(
        self, tmp_path: Path
    ) -> None:
        cfg_file = tmp_path / "config.yaml"
        cfg_file.write_text(
            "promote_gate:\n  required_signers: [admin]\n",
            encoding="utf-8",
        )
        rc = config_main(["--config", str(cfg_file)])
        assert rc == 2