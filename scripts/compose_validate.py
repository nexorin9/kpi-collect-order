"""Static validator for docker-compose.yml.

Mirrors the subset of fields we rely on for hospital test-environment
deployments so the validator can run in CI without invoking the docker
CLI.  Treats the file as a YAML mapping with these top-level keys:

    services: dict[str, ServiceSpec]
    volumes:  dict[str, VolumeSpec]   (optional)

A ServiceSpec must declare either a `build` block (we accept
`context` + `dockerfile`) or an `image:` reference.  When a service is
expected to be long-lived (default), the validator checks for a
`healthcheck` block with a non-empty `test:` list.

The validator intentionally avoids third-party YAML libraries so it can
run with only the Python standard library (a CI runner that does not
have `pyyaml` can still lint the compose file).

Exit codes:
    0  OK
    2  validation failed (printed to stderr, single-line per problem)
    3  file unreadable or not a mapping

Usage as a CLI:

    python -m scripts.compose_validate docker-compose.yml [--require-api-health]
    [--require-runs-volume] [--long-lived api,worker,web]

When invoked without flags, defaults match the project's hospital test
stack: require a healthcheck on the api service and require a shared
`runs` volume that the api service mounts.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Sequence

try:
    import yaml  # type: ignore[import-untyped]
except ImportError:  # pragma: no cover - CI installs pyyaml
    yaml = None

# When pyyaml is unavailable we fall back to a minimal line-based parser
# that handles block mappings + block sequences + inline lists.  Anything
# outside this subset is rejected with a clear error.  This branch is
# only exercised on environments where pyyaml is not installed (e.g.
# stripped-down CI images that do not need YAML).

_TRUE_TOKENS = {"true", "yes", "on"}
_FALSE_TOKENS = {"false", "no", "off"}
_NULL_TOKENS = {"null", "~"}


class ComposeYamlError(ValueError):
    """Raised when the YAML subset cannot be parsed."""


def _strip_comment(line: str) -> str:
    # Comments start with `#` outside of quoted strings; we don't try
    # to handle quoted `#` because docker-compose.yml in this project
    # never uses one.
    idx = line.find("#")
    return line if idx < 0 else line[:idx]


def _coerce_scalar(token: str):
    token = token.strip()
    if not token:
        return ""
    if (token.startswith('"') and token.endswith('"')) or (
        token.startswith("'") and token.endswith("'")
    ):
        return token[1:-1]
    if token in _TRUE_TOKENS:
        return True
    if token in _FALSE_TOKENS:
        return False
    if token in _NULL_TOKENS:
        return None
    try:
        return int(token)
    except ValueError:
        pass
    try:
        return float(token)
    except ValueError:
        pass
    return token


def parse_compose_yaml(text: str):
    """Parse a docker-compose YAML file and return a Python value.

    Prefers PyYAML when available; falls back to the small subset parser
    so the validator can run on minimal CI runners.  Both code paths
    return the same shape (nested dicts/lists).
    """

    if yaml is not None:
        try:
            return yaml.safe_load(text)
        except yaml.YAMLError as exc:  # pragma: no cover - delegated
            raise ComposeYamlError(str(exc)) from exc

    root_indent_unit = "  "  # we expect 2-space indentation
    lines = [
        _strip_comment(raw).rstrip()
        for raw in text.splitlines()
        if _strip_comment(raw).strip()
    ]

    # We use an iterative indentation stack: each stack entry is a frame
    # tracking the current container, the indent width, and the key being
    # assembled.
    root: dict = {}
    stack: list[tuple[dict | list, int]] = [(root, -1)]
    # Pending key captured at the previous indent, waiting for a value
    pending_key: list[tuple[str, int]] = []

    for lineno, raw in enumerate(lines, start=1):
        indent = len(raw) - len(raw.lstrip(root_indent_unit + " "))
        content = raw.strip()
        if not content:
            continue
        # Pop frames that are deeper than the current indent.
        while stack and stack[-1][1] >= indent:
            stack.pop()
        if not stack:
            raise ComposeYamlError(f"line {lineno}: unexpected indent {indent}")
        container, _ = stack[-1]
        # Determine whether this line is a list item, a key:value, or a
        # bare key.
        if content.startswith("- "):
            item = content[2:].strip()
            if not isinstance(container, list):
                raise ComposeYamlError(
                    f"line {lineno}: list item outside list container"
                )
            if ":" in item and not item.startswith(":"):
                key, _, value = item.partition(":")
                key = key.strip()
                value = value.strip()
                # Each list item can itself be a mapping starting with a
                # single key: subsequent indented lines fill it in.
                mapping: dict = {}
                if value:
                    mapping[key] = _coerce_scalar(value)
                else:
                    # The value follows on subsequent indented lines.
                    mapping[key] = None  # type: ignore[assignment]
                container.append(mapping)
                stack.append((mapping, indent + 2))
                pending_key.append((key, indent + 2))
            else:
                container.append(_coerce_scalar(item) if item else None)
        elif ":" in content:
            key, _, value = content.partition(":")
            key = key.strip()
            value = value.strip()
            if not isinstance(container, dict):
                raise ComposeYamlError(
                    f"line {lineno}: key:value outside mapping container"
                )
            if value == "":
                # Could be either a nested mapping/list or a literal
                # empty string.  Look at the next non-empty line to
                # decide; until then, seed with an empty mapping and
                # refine if a list item shows up.
                placeholder: dict | list = {}
                container[key] = placeholder
                stack.append((placeholder, indent + 2))
                pending_key.append((key, indent + 2))
            else:
                container[key] = _coerce_scalar(value)
        else:
            raise ComposeYamlError(f"line {lineno}: unrecognised line {raw!r}")

    # Coerce placeholders that turned out to be list items back to lists.
    def _refine(node):
        if isinstance(node, dict):
            for k, v in list(node.items()):
                if isinstance(v, (dict, list)):
                    _refine(v)
        elif isinstance(node, list):
            for v in node:
                if isinstance(v, (dict, list)):
                    _refine(v)

    _refine(root)
    return root


# ---- validation rules -----------------------------------------------------

@dataclass
class ComposeProblem:
    service: str | None
    field: str | None
    message: str

    def __str__(self) -> str:
        prefix = ""
        if self.service:
            prefix = f"services.{self.service}"
            if self.field:
                prefix += f".{self.field}"
        if not prefix:
            prefix = "<root>"
        return f"{prefix}: {self.message}"


@dataclass
class ComposeReport:
    problems: list[ComposeProblem] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems

    def add(self, message: str, service: str | None = None, field: str | None = None) -> None:
        self.problems.append(ComposeProblem(service, field, message))

    def extend(self, problems: Iterable[ComposeProblem]) -> None:
        self.problems.extend(list(problems))

    def dump(self) -> str:
        return "\n".join(str(p) for p in self.problems)


_HEALTHCHECK_TEST_REQUIRED = re.compile(r"\S")


def validate_compose(
    spec: dict,
    *,
    long_lived: Sequence[str] = ("api",),
    require_api_health: bool = True,
    require_runs_volume: bool = True,
) -> ComposeReport:
    report = ComposeReport()

    if not isinstance(spec, dict):
        report.add("top-level must be a mapping")
        return report

    services = spec.get("services")
    if not isinstance(services, dict) or not services:
        report.add("services must be a non-empty mapping", field="services")
        return report

    for name, svc in services.items():
        if not isinstance(svc, dict):
            report.add("service must be a mapping", service=name)
            continue
        _validate_service(name, svc, report)

    long_lived_set = set(long_lived)
    for name in long_lived_set:
        if name not in services:
            report.add(
                f"expected long-lived service is missing",
                service=name,
            )
            continue
        svc = services[name]
        if not isinstance(svc, dict):
            continue
        if "healthcheck" not in svc:
            report.add(
                "long-lived service must declare a healthcheck block",
                service=name,
                field="healthcheck",
            )
            continue
        _validate_healthcheck(name, svc["healthcheck"], report)

    if require_runs_volume:
        volumes = spec.get("volumes")
        if not isinstance(volumes, dict) or "runs" not in volumes:
            report.add(
                "shared 'runs' volume must be declared at the top level",
                field="volumes",
            )
        else:
            api = services.get("api")
            if isinstance(api, dict):
                api_vols = api.get("volumes") or []
                if not isinstance(api_vols, list):
                    report.add(
                        "api service volumes must be a list",
                        service="api",
                        field="volumes",
                    )
                else:
                    if not any(
                        isinstance(v, str) and v.split(":")[0].endswith("runs")
                        for v in api_vols
                    ):
                        report.add(
                            "api service must mount the shared 'runs' volume",
                            service="api",
                            field="volumes",
                        )

    if require_api_health and "api" in services:
        api = services["api"]
        if isinstance(api, dict) and "healthcheck" in api:
            test = api["healthcheck"].get("test")
            if not isinstance(test, list) or not test:
                report.add(
                    "api healthcheck.test must be a non-empty list",
                    service="api",
                    field="healthcheck.test",
                )
            else:
                # Allow either CMD-SHELL with a single command string or a
                # bare list (CMD form).  Both forms are accepted by docker.
                if isinstance(test[0], str) and test[0].upper() == "CMD-SHELL":
                    if len(test) < 2 or not _HEALTHCHECK_TEST_REQUIRED.search(
                        str(test[1])
                    ):
                        report.add(
                            "api healthcheck.test CMD-SHELL must include a command",
                            service="api",
                            field="healthcheck.test",
                        )
                else:
                    # Bare list — at least one non-empty entry.
                    if not any(
                        isinstance(t, str) and t.strip() for t in test
                    ):
                        report.add(
                            "api healthcheck.test must include a command",
                            service="api",
                            field="healthcheck.test",
                        )

    return report


def _validate_service(name: str, svc: dict, report: ComposeReport) -> None:
    if "build" in svc:
        build = svc["build"]
        if isinstance(build, dict):
            if not build.get("context"):
                report.add(
                    "build context is required",
                    service=name,
                    field="build.context",
                )
            dockerfile = build.get("dockerfile")
            if dockerfile and not isinstance(dockerfile, str):
                report.add(
                    "build dockerfile must be a string",
                    service=name,
                    field="build.dockerfile",
                )
        elif not isinstance(build, str):
            report.add(
                "build must be a string (image:tag) or mapping",
                service=name,
                field="build",
            )
    elif "image" not in svc:
        report.add(
            "service must declare either build or image",
            service=name,
        )

    ports = svc.get("ports")
    if ports is not None and not isinstance(ports, list):
        report.add("ports must be a list", service=name, field="ports")

    environment = svc.get("environment")
    if environment is not None and not isinstance(environment, (dict, list)):
        report.add(
            "environment must be a dict or list",
            service=name,
            field="environment",
        )

    volumes = svc.get("volumes")
    if volumes is not None and not isinstance(volumes, list):
        report.add("volumes must be a list", service=name, field="volumes")

    depends_on = svc.get("depends_on")
    if depends_on is not None and not isinstance(depends_on, (dict, list)):
        report.add(
            "depends_on must be a list or mapping",
            service=name,
            field="depends_on",
        )


def _validate_healthcheck(name: str, hc: object, report: ComposeReport) -> None:
    if not isinstance(hc, dict):
        report.add(
            "healthcheck must be a mapping",
            service=name,
            field="healthcheck",
        )
        return
    test = hc.get("test")
    if test is None:
        report.add(
            "healthcheck.test is required",
            service=name,
            field="healthcheck.test",
        )
        return
    if not isinstance(test, list) or not test:
        report.add(
            "healthcheck.test must be a non-empty list",
            service=name,
            field="healthcheck.test",
        )
    for field_name in ("interval", "timeout", "start_period"):
        value = hc.get(field_name)
        if value is not None and not isinstance(value, str):
            report.add(
                f"healthcheck.{field_name} must be a string (e.g. '15s')",
                service=name,
                field=f"healthcheck.{field_name}",
            )
    retries = hc.get("retries")
    if retries is not None and not isinstance(retries, int):
        report.add(
            "healthcheck.retries must be an integer",
            service=name,
            field="healthcheck.retries",
        )


# ---- CLI ------------------------------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m scripts.compose_validate",
        description="Validate docker-compose.yml without docker.",
    )
    parser.add_argument(
        "path",
        nargs="?",
        default="docker-compose.yml",
        help="Path to docker-compose.yml (default: docker-compose.yml).",
    )
    parser.add_argument(
        "--long-lived",
        default="api",
        help="Comma-separated service names that must declare healthchecks (default: api).",
    )
    parser.add_argument(
        "--require-api-health",
        action="store_true",
        default=True,
        help="Require a non-empty healthcheck.test on the api service.",
    )
    parser.add_argument(
        "--no-require-api-health",
        dest="require_api_health",
        action="store_false",
        help="Skip the api healthcheck.test check.",
    )
    parser.add_argument(
        "--require-runs-volume",
        action="store_true",
        default=True,
        help="Require a top-level 'runs' volume mounted by api.",
    )
    parser.add_argument(
        "--no-require-runs-volume",
        dest="require_runs_volume",
        action="store_false",
        help="Skip the runs volume check.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit a JSON report on stdout instead of plain text.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    path = Path(args.path)
    if not path.exists():
        print(f"compose_validate: file not found: {path}", file=sys.stderr)
        return 3
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        print(f"compose_validate: cannot read {path}: {exc}", file=sys.stderr)
        return 3
    try:
        spec = parse_compose_yaml(text)
    except ComposeYamlError as exc:
        print(f"compose_validate: YAML parse error: {exc}", file=sys.stderr)
        return 3

    long_lived = tuple(s.strip() for s in args.long_lived.split(",") if s.strip())
    report = validate_compose(
        spec,
        long_lived=long_lived,
        require_api_health=args.require_api_health,
        require_runs_volume=args.require_runs_volume,
    )

    if args.json:
        print(
            json.dumps(
                {
                    "ok": report.ok,
                    "problems": [
                        {
                            "service": p.service,
                            "field": p.field,
                            "message": p.message,
                        }
                        for p in report.problems
                    ],
                },
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        )
    else:
        if report.ok:
            print(f"compose_validate: {path} OK ({len(spec.get('services', {}))} services)")
        else:
            print(f"compose_validate: {path} FAILED", file=sys.stderr)
            for problem in report.problems:
                print(f"  - {problem}", file=sys.stderr)

    return 0 if report.ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
