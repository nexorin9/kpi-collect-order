"""Tests for :mod:`worker.cli` startup validation contract.

Phase 4 Task 15 closed a small gap: before this task, ``worker.cli``
parsed args and ran subcommands without ever calling the Pydantic
schema validator.  This file locks down the new contract:

* both ``scaffold`` and ``run-trial`` go through :func:`worker.config.load`
  before the subcommand body runs;
* a malformed YAML or schema violation exits with code ``2`` and a
  ``kco-worker: config validation failed: ...`` line on stderr;
* the boot banner (``mock=true|false ...``) is emitted exactly once
  per startup;
* mock mode is the **default** path (test env) so missing signing keys
  do not refuse to start.
"""

from __future__ import annotations

import io
import json
import logging
import os
from pathlib import Path

import pytest

import worker.cli as cli
from worker import config as worker_config


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_config(tmp_path: Path, body: str | dict) -> Path:
    p = tmp_path / "config.yaml"
    if isinstance(body, dict):
        import yaml

        p.write_text(yaml.safe_dump(body), encoding="utf-8")
    else:
        p.write_text(body, encoding="utf-8")
    return p


def _capture_log_banner(caplog: pytest.LogCaptureFixture) -> list[str]:
    """Return the records emitted by ``kco.config`` (the boot banner)."""
    return [
        rec.getMessage()
        for rec in caplog.records
        if rec.name == "kco.config"
    ]


# ---------------------------------------------------------------------------
# Mock-mode default (test environment)
# ---------------------------------------------------------------------------


class TestMockModeDefault:
    def test_missing_yaml_uses_mock_mode(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # No KCO_CONFIG_FILE → loader falls back to ./config.yaml which
        # doesn't exist → empty mapping → all defaults → mock_mode=True.
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("KCO_CONFIG_FILE", raising=False)
        for var in (
            "KCO_API_KEY",
            "KCO_API_KEY_STATISTICIAN",
            "KCO_API_KEY_OPS",
            "KCO_RUNS_DIR",
            "KCO_LOG_LEVEL",
            "KCO_SCHEDULER_TARGET",
            "KCO_SCHEDULER_BASE_URL",
            "KCO_WECOM_WEBHOOK_URL",
            "KCO_WECOM_WEBHOOK_KEY",
            "KCO_MOCK_MODE",
        ):
            monkeypatch.delenv(var, raising=False)
        caplog.set_level(logging.INFO, logger="kco.config")
        rc = cli.main(["scaffold"])
        assert rc == 0
        banner = _capture_log_banner(caplog)
        assert banner, "boot banner must be emitted"
        assert "mock=true" in banner[0]

    def test_scaffold_emits_boot_banner(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("KCO_CONFIG_FILE", raising=False)
        for var in (
            "KCO_API_KEY",
            "KCO_API_KEY_STATISTICIAN",
            "KCO_API_KEY_OPS",
            "KCO_RUNS_DIR",
            "KCO_LOG_LEVEL",
            "KCO_SCHEDULER_TARGET",
            "KCO_SCHEDULER_BASE_URL",
            "KCO_WECOM_WEBHOOK_URL",
            "KCO_WECOM_WEBHOOK_KEY",
            "KCO_MOCK_MODE",
        ):
            monkeypatch.delenv(var, raising=False)
        caplog.set_level(logging.INFO, logger="kco.config")
        rc = cli.main(["scaffold"])
        assert rc == 0
        banner = _capture_log_banner(caplog)
        assert any("mock=true" in line for line in banner)


# ---------------------------------------------------------------------------
# Validation failure exits 2 with a clear stderr message
# ---------------------------------------------------------------------------


class TestValidationFailure:
    def test_malformed_yaml_exits_2(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        cfg = _write_config(
            tmp_path,
            # YAML list at top level → ConfigValidationError
            "- not\n- a\n- mapping\n",
        )
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        for var in ("KCO_API_KEY", "KCO_API_KEY_STATISTICIAN", "KCO_API_KEY_OPS"):
            monkeypatch.delenv(var, raising=False)
        rc = cli.main(["scaffold"])
        captured = capsys.readouterr()
        assert rc == 2
        assert "kco-worker: config validation failed" in captured.err

    def test_schema_violation_exits_2(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        cfg = _write_config(
            tmp_path,
            {"time_budget": {"default_seconds": 100, "max_seconds": 50}},
        )
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        rc = cli.main(["scaffold"])
        captured = capsys.readouterr()
        assert rc == 2
        assert "config validation failed" in captured.err
        assert "max_seconds" in captured.err

    def test_run_trial_also_validates(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        cfg = _write_config(
            tmp_path,
            {"logging": {"level": "BANANA"}},
        )
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        rc = cli.main(
            [
                "run-trial",
                "--input",
                str(tmp_path / "in.json"),
                "--output",
                str(tmp_path / "out.json"),
            ]
        )
        captured = capsys.readouterr()
        assert rc == 2
        assert "config validation failed" in captured.err
        # Subcommand body must NOT run when config is invalid — no output
        # file should be created, no input file required.
        assert not (tmp_path / "out.json").exists()


# ---------------------------------------------------------------------------
# run-trial happy path runs after validation
# ---------------------------------------------------------------------------


class TestRunTrialAfterValidation:
    def _request(self, path: Path) -> None:
        path.write_text(
            json.dumps(
                {
                    "trial_id": "trial_cli_validation",
                    "target_scheduler": "airflow",
                    "op": "patch_dag_node",
                    "mutation_key": "wait_seconds",
                    "mutation_value": 5,
                    "extra_payload": {"unready_reads": 0},
                }
            ),
            encoding="utf-8",
        )

    def test_run_trial_writes_response_after_validation(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        cfg_path = _write_config(tmp_path, {})
        input_path = tmp_path / "req.json"
        output_path = tmp_path / "resp.json"
        self._request(input_path)
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg_path))
        for var in ("KCO_API_KEY", "KCO_API_KEY_STATISTICIAN", "KCO_API_KEY_OPS"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setenv("KCO_RUNS_DIR", str(tmp_path / "runs"))
        caplog.set_level(logging.INFO, logger="kco.config")
        rc = cli.main(
            [
                "run-trial",
                "--input",
                str(input_path),
                "--output",
                str(output_path),
            ]
        )
        assert rc == 0
        assert output_path.exists()
        body = json.loads(output_path.read_text(encoding="utf-8"))
        assert body["trial_id"] == "trial_cli_validation"
        assert body["state"] == "completed"
        # boot banner ran before subcommand body
        banner = _capture_log_banner(caplog)
        assert any("kco.worker starting" in line for line in banner)


# ---------------------------------------------------------------------------
# Config validation type checks — explicit "非法值类型" coverage
# ---------------------------------------------------------------------------


class TestInvalidTypeRejected:
    def test_max_candidates_must_be_int(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        cfg = _write_config(
            tmp_path,
            {"max_candidates": {"default": "not-a-number", "max": 64}},
        )
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        rc = cli.main(["scaffold"])
        captured = capsys.readouterr()
        assert rc == 2
        assert "config validation failed" in captured.err

    def test_required_signers_must_include_both_roles(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        cfg = _write_config(
            tmp_path,
            {"promote_gate": {"required_signers": ["only-ops"]}},
        )
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        rc = cli.main(["scaffold"])
        captured = capsys.readouterr()
        assert rc == 2
        assert "config validation failed" in captured.err


# ---------------------------------------------------------------------------
# Mock-mode override via env (production-executable smoke test)
# ---------------------------------------------------------------------------


class TestMockModeOverride:
    def test_mock_mode_false_requires_keys(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture,
    ) -> None:
        cfg = _write_config(tmp_path, {"mock_mode": False})
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        monkeypatch.delenv("KCO_MOCK_MODE", raising=False)
        monkeypatch.delenv("KCO_API_KEY", raising=False)
        monkeypatch.delenv("KCO_API_KEY_STATISTICIAN", raising=False)
        monkeypatch.delenv("KCO_API_KEY_OPS", raising=False)
        rc = cli.main(["scaffold"])
        captured = capsys.readouterr()
        assert rc == 2
        # The Python loader raises a validation error before the banner
        # is emitted; that is the correct fail-fast contract.
        assert "config validation failed" in captured.err

    def test_mock_mode_false_with_keys_passes(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        cfg = _write_config(tmp_path, {"mock_mode": False})
        monkeypatch.setenv("KCO_CONFIG_FILE", str(cfg))
        monkeypatch.delenv("KCO_MOCK_MODE", raising=False)
        monkeypatch.setenv("KCO_API_KEY", "real-key")
        monkeypatch.setenv("KCO_API_KEY_STATISTICIAN", "real-stat")
        monkeypatch.setenv("KCO_API_KEY_OPS", "real-ops")
        caplog.set_level(logging.INFO, logger="kco.config")
        rc = cli.main(["scaffold"])
        assert rc == 0
        banner = _capture_log_banner(caplog)
        assert any("mock=false" in line for line in banner)


# ---------------------------------------------------------------------------
# WorkerConfig helper exposed for completeness
# ---------------------------------------------------------------------------


def test_worker_config_module_loads(tmp_path: Path) -> None:
    """Sanity: ``worker.config`` is the same module worker.cli imports."""
    assert cli.load_config is worker_config.load
    assert cli.ConfigValidationError is worker_config.ConfigValidationError
    assert cli.log_boot_banner is worker_config.log_boot_banner