"""CLI entrypoint for 绩效月结到数编排助手 — Python worker.

Supports two subcommands:

* ``scaffold`` — legacy stub the bootstrap tests still call (Phase 4
  Task 2 marked this as scaffold-only).
* ``run-trial`` — the thin bridge the Go ``cmd/api`` server invokes.
  It reads a JSON ``WorkerRequest`` from ``--input``, runs the
  keep / discard chain end-to-end over a synthesised baseline DAG,
  and writes a JSON ``WorkerResponse`` to ``--output``.  Inputs come
  from the REST layer; outputs go back to it.  Any failure leaves a
  ``runs/<trial_id>/keep_discard.log`` and ``runs/<trial_id>/
  input.json`` on disk so the operator can replay the failure
  manually.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from worker.candidate_diff import apply_candidate
from worker.config import ConfigValidationError, load as load_config, log_boot_banner
from worker.constraints import LoadingState
from worker.dag_ir import DAGIR, DAGNode, DAGEdge
from worker.keep_discard import (
    run_keep_discard_chain,
    plan_hash_for_candidate,
    make_default_evaluator,
    ScoreInputs,
)
from worker.replay_corpus import ReplayCorpus
from worker.trial import Candidate, TIME_BUDGET


# ---------------------------------------------------------------------------
# Subcommand dispatch
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="kco-worker",
        description="绩效月结到数编排助手 — Python worker",
    )
    # Top-level --config so both subcommands share one validated config.
    # Validation runs before dispatch so a missing production secret or
    # malformed YAML fails fast and never reaches the trial loop.
    parser.add_argument(
        "--config",
        default=None,
        help="Path to a YAML config file (default: $KCO_CONFIG_FILE or ./config.yaml).",
    )
    sub = parser.add_subparsers(dest="subcommand")
    sub.required = True

    p_scaffold = sub.add_parser(
        "scaffold",
        help="Phase 4 Task 2 scaffold — emitted when no subcommand matches",
    )
    p_scaffold.add_argument("--trial")

    p_run = sub.add_parser(
        "run-trial",
        help="Thin CLI bridge used by the Go REST layer",
    )
    p_run.add_argument(
        "--input",
        required=True,
        help="Path to the JSON WorkerRequest file (one document, UTF-8).",
    )
    p_run.add_argument(
        "--output",
        required=True,
        help="Path to write the JSON WorkerResponse file.  Will be created "
        "or truncated.",
    )

    args = parser.parse_args(argv)

    # Startup validation — same contract as cmd/api/main.go so the two
    # processes can never disagree on which secrets / scheduler the
    # deployment is using.  The boot banner prints ``mock=true`` (or
    # ``false``) so a production deploy cannot silently fall into test
    # mode.
    try:
        cfg = load_config(args.config)
    except ConfigValidationError as exc:
        print(f"kco-worker: config validation failed: {exc}", file=sys.stderr)
        return 2
    log_boot_banner(cfg, "worker")

    if args.subcommand == "scaffold":
        return _run_scaffold(args)
    if args.subcommand == "run-trial":
        return _run_trial(args, cfg)
    parser.error("unknown subcommand")
    return 2


# ---------------------------------------------------------------------------
# Legacy scaffold — kept for the Phase 4 Task 2 entrypoints until
# they are deleted by the cleanup task.
# ---------------------------------------------------------------------------


def _run_scaffold(args: argparse.Namespace) -> int:
    print(
        f"kpi-collect-order worker scaffold: config={args.config} trial={args.trial}",
        file=sys.stderr,
    )
    return 0


# ---------------------------------------------------------------------------
# run-trial — the bridge the Go layer shells out to.
# ---------------------------------------------------------------------------


# Allowed mutation keys match worker.constraints.ALLOWED_MUTATION_KEYS so
# the contract holds without re-validating in two places.
_ALLOWED_KEYS = {"wait_seconds", "retry_edge", "skip_until"}


def _run_trial(args: argparse.Namespace, cfg=None) -> int:
    """Read the JSON WorkerRequest, run the chain, write the response.

    Returns 0 on success, 0 on chain-level discard (a no-op is still a
    clean run we want logged), and 2 on usage-level errors so the Go
    bridge can surface them as BridgeError.

    ``cfg`` is the validated :class:`worker.config.Config` from the
    startup pass; it is reserved for future use (e.g. reading the
    scheduler target list, mock-mode override) and currently only
    documents that startup validation already ran.
    """
    _ = cfg  # startup validation already ran in main()
    try:
        req = json.loads(Path(args.input).read_text(encoding="utf-8"))
    except FileNotFoundError:
        print(f"kco-worker: input file not found: {args.input}", file=sys.stderr)
        return 2
    except json.JSONDecodeError as exc:
        print(f"kco-worker: cannot parse input: {exc}", file=sys.stderr)
        return 2

    trial_id = req.get("trial_id", "")
    target = req.get("target_scheduler", "")
    if not trial_id or not target:
        print(
            "kco-worker: trial_id and target_scheduler are required",
            file=sys.stderr,
        )
        return 2
    if req.get("op") not in {"patch_dag_node", "patch_retry_edge", "patch_skip_until"}:
        print(f"kco-worker: unsupported op {req.get('op')!r}", file=sys.stderr)
        return 2
    mutation_key = req.get("mutation_key", "")
    if mutation_key not in _ALLOWED_KEYS:
        print(
            f"kco-worker: mutation_key must be one of {sorted(_ALLOWED_KEYS)}",
            file=sys.stderr,
        )
        return 2

    runs_dir = req.get("runs_dir") or os.environ.get("RUNS_DIR") or "runs"
    runs_path = Path(runs_dir) / trial_id
    runs_path.mkdir(parents=True, exist_ok=True)

    started = datetime.now(timezone.utc)
    response: dict = {
        "trial_id": trial_id,
        "started_at": started.isoformat(),
    }

    try:
        dag, loading_state, candidate = _build_inputs(req)
    except (KeyError, ValueError, TypeError) as exc:
        response["state"] = "failed"
        response["reason"] = f"invalid request: {exc}"
        response["finished_at"] = datetime.now(timezone.utc).isoformat()
        _write_response(args.output, response)
        return 0

    # Resolve the patch up front so even a no-op input shape is checkable
    # by the REST layer.  When the chain discards everything (no surviving
    # candidate) we still report plan_hash=None and best_patch omitted.
    try:
        baseline_patch = plan_hash_for_candidate(
            target_scheduler=target,
            baseline_dag=dag,
            candidate=candidate,
        )
    except ValueError as exc:
        response["state"] = "failed"
        response["reason"] = f"plan_hash computation rejected: {exc}"
        response["finished_at"] = datetime.now(timezone.utc).isoformat()
        _write_response(args.output, response)
        return 0

    chain = run_keep_discard_chain(
        trial_id=trial_id,
        candidates=[candidate],
        baseline_dag=dag,
        loading_state=loading_state,
        target_scheduler=target,
        score_resolver=_score_resolver(req),
        corpus=None,
        time_budget_seconds=req.get("time_budget_sec") or TIME_BUDGET,
    )

    finished = datetime.now(timezone.utc)
    response["finished_at"] = finished.isoformat()
    response["state"] = "completed"
    response["reason"] = ""

    if chain.best_candidate is None or chain.best_patch is None:
        response["state"] = "completed"
        response["reason"] = "no surviving candidate"
        response["best_score"] = None
    else:
        response["best_score"] = float(chain.best_score)
        response["best_patch"] = json.loads(chain.best_patch.to_json())
        response["plan_hash"] = chain.best_patch.plan_hash
    # Baseline hash recorded for traceability even when nothing survived.
    response.setdefault("plan_hash", baseline_patch)

    _write_response(args.output, response)
    return 0


# ---------------------------------------------------------------------------
# Input builders
# ---------------------------------------------------------------------------


def _build_inputs(req: dict) -> tuple[DAGIR, LoadingState, Candidate]:
    """Synthesise a minimal baseline DAG, loading state and candidate.

    The Phase 4 build keeps the DAG absolutely minimal: every node is
    a leaf (no upstream edges) and every candidate is a single-field,
    single-node mutation.  As long as the JSON contract holds, the
    chain is well defined.
    """
    baseline_id = req.get("baseline_node_id", "node_baseline")
    candidate_id = req.get("candidate_node_id", baseline_id)
    mutation_key = req["mutation_key"]
    mutation_value = req.get("mutation_value")

    if mutation_key == "retry_edge" and isinstance(mutation_value, list):
        # Patch.retry_edge is a (from, to) tuple; coerce to a list of
        # two strings and let validate_candidate_mutation reject
        # malformed shapes via its own checks.
        mutation_value = tuple(mutation_value)

    baseline_node = DAGNode(node_id=baseline_id)
    nodes: list[DAGNode]
    if candidate_id != baseline_id:
        candidate_node = DAGNode(node_id=candidate_id)
        nodes = [baseline_node, candidate_node]
    else:
        candidate_node = baseline_node
        nodes = [baseline_node]
    dag = DAGIR(nodes=nodes, edges=[])

    candidate = Candidate(
        candidate_id=f"c1_{candidate_id}_{mutation_key}",
        target_node=candidate_id,
        key=mutation_key,
        value=mutation_value,
    )

    # Loading state: assume all sources are loaded when extra_payload
    # doesn't override.  Tests flip this to [] to exercise the
    # unready_read elimination path.
    loaded_sources: set[str] = {"source_default"}
    extra = req.get("extra_payload") or {}
    if isinstance(extra, dict) and extra.get("loaded_sources") == "empty":
        loaded_sources = set()
    state = LoadingState(
        loaded_sources=frozenset(loaded_sources),
        node_sources={baseline_id: frozenset({"source_default"}), candidate_id: frozenset({"source_default"})},
    )

    return dag, state, candidate


def _score_resolver(req: dict) -> "object":
    """Build a deterministic score resolver from the request body.

    The resolver returns a fixed :class:`ScoreInputs` per candidate id
    so the chain reports a stable score for the same input.  Phase 4
    does not compute the score from the corpus — T36 wires real
    measurements.
    """
    def resolver(candidate: Candidate) -> ScoreInputs:
        # Default values produce a non-zero keep-score so the chain
        # passes the candidate through.  Tests poke extra_payload to
        # drive U>0 (force discard) or P=0 (boundary check).
        extra = req.get("extra_payload") or {}
        if not isinstance(extra, dict):
            extra = {}
        unready_reads = int(extra.get("unready_reads", 0))
        punctuality = float(extra.get("punctuality", 0.95))
        scanned = float(extra.get("scanned_amount", 64_000))
        corpus = float(extra.get("corpus_amount", 1_280_000))
        return ScoreInputs(
            punctuality=punctuality,
            scanned_amount=scanned,
            corpus_amount=corpus,
            unready_reads=unready_reads,
        )

    return resolver


# ---------------------------------------------------------------------------
# Output writer
# ---------------------------------------------------------------------------


def _write_response(path: str, payload: dict) -> None:
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


# Silence an unused-import warning for apply_candidate.  T20 keeps the
# import alive for the chain wiring; cli.py intentionally re-uses
# plan_hash_for_candidate directly so the small CLI surface stays
# readable.
_ = apply_candidate
_ = make_default_evaluator
_ = ReplayCorpus


if __name__ == "__main__":
    raise SystemExit(main())
