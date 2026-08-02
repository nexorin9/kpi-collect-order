"""Tests for scripts/compose_validate.py.

These tests cover both happy paths (current docker-compose.yml) and the
failure modes the validator must surface — missing healthcheck, missing
shared volume, bad healthcheck structure, build/image absent, etc.

We deliberately avoid `subprocess` roundtrips for the inline cases and
exercise the in-process `parse_compose_yaml` + `validate_compose` so the
tests run quickly inside the broader pytest suite.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

# Make `scripts/` importable as a package.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.compose_validate import (  # noqa: E402
    parse_compose_yaml,
    validate_compose,
)


# ---- helpers -------------------------------------------------------------

def _good_compose() -> str:
    return textwrap.dedent(
        """
        services:
          api:
            build:
              context: .
              dockerfile: Dockerfile.api
            image: kpi-collect-order/api:phase4-t31
            ports:
              - "8080:8080"
            environment:
              KCO_MOCK_MODE: "true"
            volumes:
              - runs:/app/runs
            healthcheck:
              test: ["CMD-SHELL", "wget -qO- http://127.0.0.1:8080/health >/dev/null 2>&1 || exit 1"]
              interval: 15s
              timeout: 5s
              retries: 4
              start_period: 10s

          worker:
            profiles: ["worker", "all"]
            build:
              context: .
              dockerfile: Dockerfile.worker
            image: kpi-collect-order/worker:phase4-t31
            volumes:
              - runs:/app/runs

        volumes:
          runs:
            name: kpi-collect-order-runs
        """
    ).lstrip("\n")


# ---- parse_compose_yaml --------------------------------------------------

def test_parse_round_trips_minimal_yaml():
    spec = parse_compose_yaml(_good_compose())
    assert isinstance(spec, dict)
    assert "api" in spec["services"]
    assert "runs" in spec["volumes"]
    assert spec["services"]["api"]["image"] == "kpi-collect-order/api:phase4-t31"


def test_parse_handles_env_var_syntax():
    yaml_text = textwrap.dedent(
        """
        services:
          api:
            image: kpi-collect-order/api:phase4-t31
            environment:
              KCO_MOCK_MODE: "${KCO_MOCK_MODE:-true}"
              KCO_API_KEY_STATISTICIAN: "${KCO_API_KEY_STATISTICIAN:-replace-me}"
        """
    )
    spec = parse_compose_yaml(yaml_text)
    env = spec["services"]["api"]["environment"]
    assert env["KCO_MOCK_MODE"] == "${KCO_MOCK_MODE:-true}"
    assert env["KCO_API_KEY_STATISTICIAN"] == "${KCO_API_KEY_STATISTICIAN:-replace-me}"


def test_parse_handles_inline_list():
    yaml_text = textwrap.dedent(
        """
        services:
          api:
            image: kpi-collect-order/api:phase4-t31
            ports:
              - "8080:8080"
              - "9090:9090"
        """
    )
    spec = parse_compose_yaml(yaml_text)
    assert spec["services"]["api"]["ports"] == ["8080:8080", "9090:9090"]


def test_parse_skips_comments_correctly():
    yaml_text = (
        "# top-level comment\n"
        "services:\n"
        "  api:\n"
        "    # indented comment\n"
        "    image: foo\n"
    )
    spec = parse_compose_yaml(yaml_text)
    assert spec == {"services": {"api": {"image": "foo"}}}


# ---- validate_compose ----------------------------------------------------

def test_validate_good_compose_passes():
    spec = parse_compose_yaml(_good_compose())
    report = validate_compose(spec)
    assert report.ok, report.dump()


def test_validate_rejects_missing_healthcheck_on_api():
    text = textwrap.dedent(
        """
        services:
          api:
            build:
              context: .
              dockerfile: Dockerfile.api
            image: kpi-collect-order/api:phase4-t31
            ports:
              - "8080:8080"
            environment:
              KCO_MOCK_MODE: "true"
            volumes:
              - runs:/app/runs
            # healthcheck intentionally missing

          worker:
            profiles: ["worker", "all"]
            build:
              context: .
              dockerfile: Dockerfile.worker
            image: kpi-collect-order/worker:phase4-t31
            volumes:
              - runs:/app/runs

        volumes:
          runs:
            name: kpi-collect-order-runs
        """
    ).lstrip("\n")
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.service == "api" and "healthcheck" in (p.field or "") for p in report.problems)


def test_validate_rejects_api_without_runs_volume():
    text = _good_compose().replace("      - runs:/app/runs\n", "")
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.service == "api" and p.field == "volumes" for p in report.problems)


def test_validate_rejects_missing_top_level_runs_volume():
    text = _good_compose().replace("volumes:\n  runs:\n    name: kpi-collect-order-runs\n", "")
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.field == "volumes" for p in report.problems)


def test_validate_rejects_service_without_build_or_image():
    text = textwrap.dedent(
        """
        services:
          api:
            healthcheck:
              test: ["CMD", "true"]
        volumes:
          runs:
            name: foo
        """
    )
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.service == "api" for p in report.problems)


def test_validate_rejects_empty_healthcheck_test():
    text = _good_compose().replace(
        '["CMD-SHELL", "wget -qO- http://127.0.0.1:8080/health >/dev/null 2>&1 || exit 1"]',
        '["CMD-SHELL"]',
    )
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.field == "healthcheck.test" for p in report.problems)


def test_validate_rejects_bad_retries_type():
    text = _good_compose().replace("retries: 4", 'retries: "four"')
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.field == "healthcheck.retries" for p in report.problems)


def test_validate_rejects_environment_must_be_dict_or_list():
    text = textwrap.dedent(
        """
        services:
          api:
            image: foo
            environment: "KCO_MOCK_MODE=true"
        volumes:
          runs:
            name: foo
        """
    )
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    assert not report.ok
    assert any(p.field == "environment" for p in report.problems)


def test_validate_top_level_must_be_mapping():
    report = validate_compose("not-a-mapping")  # type: ignore[arg-type]
    assert not report.ok


def test_validate_long_lived_must_exist():
    text = _good_compose()
    spec = parse_compose_yaml(text)
    report = validate_compose(spec, long_lived=("api", "scheduler"))
    assert not report.ok
    assert any(p.service == "scheduler" for p in report.problems)


def test_validate_runs_volume_naming_convention():
    """api's volume mount may use either 'runs' or 'kpi-collect-order-runs' as
    the source (the latter being the named-volume reference)."""
    text = textwrap.dedent(
        """
        services:
          api:
            image: kpi-collect-order/api:phase4-t31
            volumes:
              - kpi-collect-order-runs:/app/runs
            healthcheck:
              test: ["CMD-SHELL", "true"]
        volumes:
          runs:
            name: kpi-collect-order-runs
        """
    )
    spec = parse_compose_yaml(text)
    report = validate_compose(spec)
    # The named-volume reference ends with 'runs' so the suffix match
    # in the validator should accept it.
    assert report.ok, report.dump()


# ---- CLI -----------------------------------------------------------------

def test_cli_accepts_real_compose_file(tmp_path: Path):
    compose = tmp_path / "docker-compose.yml"
    compose.write_text(_good_compose(), encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "-m", "scripts.compose_validate", str(compose)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout


def test_cli_reports_validation_failure(tmp_path: Path):
    compose = tmp_path / "docker-compose.yml"
    # Bad: api service with no healthcheck and no runs volume mount.
    compose.write_text(
        textwrap.dedent(
            """
            services:
              api:
                image: kpi-collect-order/api:phase4-t31
            """
        ),
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, "-m", "scripts.compose_validate", str(compose)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2
    assert "FAILED" in result.stderr


def test_cli_emits_json_report(tmp_path: Path):
    compose = tmp_path / "docker-compose.yml"
    compose.write_text(_good_compose(), encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "-m", "scripts.compose_validate", str(compose), "--json"],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    payload = json.loads(result.stdout)
    assert payload["ok"] is True
    assert payload["problems"] == []


def test_cli_missing_file_exits_3(tmp_path: Path):
    missing = tmp_path / "does-not-exist.yml"
    result = subprocess.run(
        [sys.executable, "-m", "scripts.compose_validate", str(missing)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 3
    assert "not found" in result.stderr


def test_cli_against_project_compose_file():
    """Smoke: run the validator against the in-repo docker-compose.yml."""
    compose = PROJECT_ROOT / "docker-compose.yml"
    if not compose.exists():
        pytest.skip("docker-compose.yml missing from repo")
    result = subprocess.run(
        [sys.executable, "-m", "scripts.compose_validate", str(compose)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
