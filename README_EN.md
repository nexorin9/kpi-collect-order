# Monthly KPI Collection & Replay Orchestrator

> When monthly-close source tables arrive late or scheduling fails, return a checkable minimal rerun plan; do not promote without both signatures, and generate only execution patches once both signatures are in place.

The Monthly KPI Collection & Replay Orchestrator targets performance-statistics staff in hospital operations offices and the scheduling-operations personnel of information-technology departments. It replaces three repetitive tasks—"manually checking each node, hand-arranging rerun order, copying the result into a ticket"—with a fixed historical-arrival replay corpus over which dry-run candidates are generated, hard-constraint failures are pruned in real time, a replayable decision log is written, and a statistician / ops dual-signature gate is enforced. The tool returns a minimal rerun plan with zero unready reads within 30 seconds; promote returns 403 unless both sides have signed.

## Applicable Scenarios / Target Roles

| Role | Trigger moment | What this tool provides |
|------|----------------|-------------------------|
| Operations-office KPI statistician | Monthly-close peak: source tables late or scheduled trigger fails | Minimal rerun plan in 30 seconds + a keep/discard summary that can be pasted into a ticket |
| IT-department scheduling operations | Receives a failure webhook and must decide whether to rerun | Candidate patch dry-run + hard-constraint prune stamp + dual-signature gate |
| Operations / IT joint review | After the statistician and ops engineer complete review | Plan-hash verification, OA approval attachment, WeCom short-card notification |
| Data-warehouse / BI on-call | Investigating the root cause of unready reads | First-divergence event log, replay hash, and baseline-comparison report |

## Capability Highlights

- Fixed replay corpus: replays only within the window slice, source-table whitelist, and max_events cap; verification slices do not enter candidate generation; the corpus is locked by SHA256.
- Single-change candidates: the baseline DAG and candidate DAG allow only one-key-per-change (`wait_seconds` / `retry_edge` / `skip_until`); multi-key or multi-node changes are rejected outright as unauthorized.
- Hard-constraint immediate pruning: any of the three hard constraints—unready read, dependency cycle, missing node—stops the run immediately and stamps a prune seal (reason + first_divergence_event + violation_count).
- Multi-objective scoring: `score = 0.5·on_time_rate − 0.3·scan_volume − 1e6·unready_reads`. If `U > 0` the candidate is forced to discard; hard constraints outrank the weighted score.
- Dual-signature gate: `draft → statistician_signed → ops_signed → approved`. If either signature is missing or the plan hash changes, promote returns 403.
- Replayable decision chain: `runs/<trial_id>/keep_discard.log` is written as JSON Lines containing the candidate key/value, score decomposition, decision rationale, first divergence, and progress. Identical inputs always yield the identical decision and plan hash.

## Quick Start

### One-Click Demo (recommended)

```bash
# Phase 4 will fill in scripts/demo.sh with real commands in a later task
bash scripts/demo.sh
```

### Step-by-Step Install → Configure → Run → Verify

```bash
# 1. Install Go (>=1.22), Python (>=3.11), Node (>=20)
# 2. Copy the configuration templates
cp .env.example .env
cp config.yaml.example config.yaml
# 3. Start the backend services (Go API + Python worker)
make build && make up
# 4. Verify
curl -sS http://127.0.0.1:8080/health
curl -sS http://127.0.0.1:8080/ready
# 5. Run one trial
curl -sS -X POST http://127.0.0.1:8080/v1/trials \
  -H "Content-Type: application/json" \
  -d @samples/trial_request.json
```

## Commands / API / Configuration

The full contract is available at `GET /openapi.json` (OpenAPI 3.0 JSON) and `GET /docs` (Swagger UI).

| Path / Command | Description |
|----------------|-------------|
| `GET /health` | Process-level health check (liveness) |
| `GET /ready` | Dependency readiness check (readiness, including scheduler-adapter resolution) |
| `POST /v1/trials` | Submit a candidate-generation trial |
| `GET /v1/trials/` | List + filter (state / trigger / gate / score range) + sort + pagination |
| `GET /v1/trials/{id}` | Query trial status and score |
| `GET /v1/trials/{id}/patch` | Query the dry-run patch and plan hash |
| `GET /v1/trials/{id}/log` | Read the keep/discard log (each line is valid JSON) |
| `GET /v1/trials/{id}/dryrun` | Render the dry-run view via the adapter |
| `POST /v1/trials/{id}/sign` | Record a single signature (statistician or ops; plan hash is required) |
| `POST /v1/trials/{id}/promote` | Generate the execution patch after the dual-signature gate passes (403 if a signature is missing) |
| `GET /v1/schedulers` | List all known schedulers (including unsupported stubs) |
| `GET /docs` | Swagger UI (OpenAPI 3 contract) |
| `GET /openapi.json` | OpenAPI 3 JSON document |

Configuration keys (`config.yaml`): `time_budget.default_seconds`, `max_candidates.default`, `hard_constraints.{unready_read,cycle,missing_node}`, `shared_volume.runs_dir`, `scheduler.target/base_url`, `promote_gate.required_signers`, `logging.level`, `auth.{api_key,statistician_api_key,ops_api_key}`.

Environment-variable overrides (`KCO_*` prefix, see `.env.example`): `KCO_API_PORT`, `KCO_RUNS_DIR`, `KCO_MOCK_MODE`, `KCO_LOG_LEVEL`, `KCO_API_KEY`, `KCO_API_KEY_STATISTICIAN`, `KCO_API_KEY_OPS`, `KCO_SCHEDULER_TARGET`, `KCO_WECOM_WEBHOOK_URL`.

CLI verification: `python -m worker.config [--config path.yaml]` loads and prints the normalized configuration. If the startup schema validation fails, the process exits with code **2** and writes the diagnostic message to stderr. If the Go API startup validation fails, the process exits with code **1** and writes `kco.api: config validation failed: ...` to stderr.

## Deployment & Configuration

### Local Step-by-Step Launch

```bash
# 1. Install Go (>=1.22), Python (>=3.11), Node (>=20)
# 2. Copy the configuration templates
cp .env.example .env
cp config.yaml.example config.yaml
# 3. Validate configuration (Python and Go share the same schema)
python -m worker.config
# 4. Start the Go API (default KCO_MOCK_MODE=true; the startup log explicitly prints mock=true)
go run ./cmd/api
# 5. Start the Vite dev server (optional, for browser inspection)
cd web && npm install && npm run dev
# 6. Verify
curl -sS http://127.0.0.1:8080/health
curl -sS http://127.0.0.1:8080/ready
curl -sS http://127.0.0.1:8080/openapi.json | head -20
curl -sS http://127.0.0.1:8080/docs | head -5
```

### Docker Compose Two-Process Deployment

```bash
# API only (the worker execs into the Python image; start it on demand)
docker compose build api
docker compose up -d api
docker compose ps

# Enable worker / web endpoints
docker compose --profile worker --profile web up -d
```

Image highlights:

- `Dockerfile.api` — multi-stage build: the builder compiles a static binary; the runtime uses `distroless/static` plus a non-root user (uid 65532). `/app/runs` is the shared volume mount point.
- `Dockerfile.worker` — the builder installs `requirements.txt` into `/opt/venv`; the runtime is a slim Python image with the venv. The Go API execs into this image via `python -m worker.cli run-trial`.
- `docker-compose.yml` — the `api` service declares a `/health` healthcheck (`wget -qO- http://127.0.0.1:8080/health`); `worker` / `web` are enabled explicitly via profiles; the `runs` volume is mounted into both `api` and `worker` containers, so `runs/<trial_id>/keep_discard.log` is readable from either side.
- Environment variables are injected via `.env`: `KCO_MOCK_MODE=true` for test mode; for production switch to `false` and fill in `KCO_API_KEY_STATISTICIAN` / `KCO_API_KEY_OPS`, otherwise startup `config.Validate()` rejects outright.

### Pre-Production Self-Check

```bash
# Configuration validation (startup is refused if any item fails)
python -m worker.config --config config.yaml
# Smoke checks after startup
curl -sS http://127.0.0.1:8080/health | jq .
curl -sS http://127.0.0.1:8080/ready  | jq .
curl -sS http://127.0.0.1:8080/openapi.json | jq '.paths | keys'
curl -sSI http://127.0.0.1:8080/docs      # Expect 200 text/html
# Run one trial
curl -sS -X POST http://127.0.0.1:8080/v1/trials \
  -H "Content-Type: application/json" \
  -d '{"target_scheduler":"airflow","op":"patch_dag_node","baseline_node_id":"n1","candidate_node_id":"n1","mutation_key":"wait_seconds","mutation_value":45}'
```

## Demo Walkthrough

Running `bash scripts/demo.sh` regenerates the desensitized replay corpus, executes the worker unit tests, runs end-to-end scenarios A–E, and smoke-verifies the Go API's health check and OpenAPI contract. The full output is written to `runs/demo/demo.log`. The most recent demo submitted an Airflow dry-run trial with a fixed replay corpus of 1,050 events and 12 nodes, returning `KEEP`, `unready_reads=0`, score `0.4600`, and a verifiable plan hash. The schematic report below (`docs/trial-detail.svg`) is consistent with that demo result and shows the key information a statistician can verify within 30 seconds:

![Trial detail schematic: replay metrics, dry-run patch, and dual-signature gate](docs/trial-detail.svg)

30-second demo storyline:

1. The statistician runs the demo script (or opens the SPA), filters `trigger=fail_webhook` in "TrialList", and picks the trial with the highest score;
2. They drill down into "TrialDetail" and see the keep/discard log, the first divergence, the score decomposition, and the candidate diff;
3. The statistician clicks "Statistician Sign" → the plan hash and signature status update in real time;
4. The ops engineer, on the other side, clicks "Ops Sign" → the status moves to `approved`;
5. If either side clicks "promote" before signing, a red 403 prompt appears immediately and points to the manual-review path;
6. Once both signatures are in place, only an execution patch is generated and written to the OA approval attachment and the WeCom short-card notification.

## Architecture & Data Flow

(Filled in by a later Phase 4 task)

```
┌──────────────┐  POST /v1/trials   ┌──────────────────┐
│  React SPA   │ ─────────────────► │   Go API (REST)  │
│ (statistician│ ◄───────────────── │   + dual-sig gate│
│   / ops)     │   GET /patch        └────────┬─────────┘
└──────────────┘                              │ thin CLI/REST
                                                ▼
                              ┌──────────────────────────────┐
                              │  Python worker                │
                              │  ┌──────────┐  ┌────────────┐ │
                              │  │ DAG IR   │→ │ constraints│ │
                              │  └──────────┘  └────────────┘ │
                              │  ┌──────────┐  ┌────────────┐ │
                              │  │ replay   │→ │ multi-obj  │ │
                              │  │ corpus   │  │  scoring   │ │
                              │  └──────────┘  └────────────┘ │
                              │  ┌──────────────────────────┐ │
                              │  │ dry-run patch + plan_hash│ │
                              │  └──────────────────────────┘ │
                              └─────────────┬────────────────┘
                                            ▼
                          runs/<trial_id>/keep_discard.log
                                            │
              ┌─────────────────────────────┼──────────────────────────────┐
              ▼                             ▼                              ▼
     Scheduler (Airflow / DS / TDS)   WeCom webhook                OA approval attachment
```

## Security & Compliance Boundaries

- **Never executes schedules directly**: every output defaults to a dry-run patch; the execution patch is generated only after both signatures pass the promote endpoint. Skipping the gate and writing directly to the scheduler is forbidden.
- **No diagnostic or treatment advice**: this tool only serves KPI statistics and monthly-close orchestration; it does not handle medical-record text, diagnoses, or treatment advice.
- **No patient-level fields**: the replay corpus and sample data contain only desensitized arrival events (node IDs, timestamps, source-table whitelist keys); no patient identifiers or clinical detail are included.
- **API-Key placeholder with an upgrade path**: the current middleware is an API-Key placeholder; the README documents how to upgrade to JWT/OAuth.
- **Audit trail**: the keep/discard log, promote operations, and signature actions are all persisted; flying inspections / internal audits can replay by `trial_id` and plan hash.
- **Local mock is explicitly labeled**: when keys are missing the service falls back to local mock mode; the startup log clearly marks `mock=true`, and silent fallback to production-executable state is forbidden.

## Extending Authentication to JWT / OAuth

> This section is intended for the hospital information-security group and IT-department engineers. It documents the extension points of the current auth stub; please follow the table below before going to production.

The current implementation is a **single-API-Key placeholder** (middleware + startup validation). No JWT/OAuth dependencies have been introduced, so internal deployments can first be validated in test environments. When extending, simply replace the middleware implementation under `cmd/api/internal/auth`; **business routes and the dual-signature gate need no changes**.

| Dimension | Current stub | JWT upgrade target | OAuth 2.0 upgrade target |
|-----------|--------------|---------------------|--------------------------|
| Auth credential | `X-API-Key: <issued key>` constant-time comparison | `Authorization: Bearer <jwt>` signature verification + expiry/issuer checks | `Authorization: Bearer <access_token>` issued by the internal IdP |
| Identity | Only "holds a key" vs. "does not" | `sub` claim mapped to a `User` (statistician / ops / read-only auditor) | scope → role mapping (`kpi:sign:statistician` / `kpi:sign:ops` / `kpi:audit`) |
| Key rotation | Read from `.env` at startup; rotation requires restart | Short-TTL access token + refresh token issued by the in-hospital KMS; hot reload supported | Depends on the IdP; this service acts only as a resource server |
| Dual-sig gate API | API key passed via header; statistician / ops hold different keys | JWT `sub` or `roles` claims drive `RoleStatistician` / `RoleOps` checks | OAuth scopes drive the signature action and promote call |
| Middleware extension point | `cmd/api/internal/auth` package: replace the `Middleware` implementation | Same as above; add a JWT decode + signature-verification middleware | Same as above; add a token-introspection middleware |
| Audit log | `runs/<trial_id>/audit.log` is still written by this service; auth changes do not affect the audit chain | Same as above | Same as above |

**Minimal rollout steps** (in this order when extending to JWT):

1. Add `jwt_middleware.go` and `jwt_verifier.go` under `cmd/api/internal/auth` (signature verification + `sub`/`roles` parsing), keeping the `Middleware` interface shape.
2. In `cmd/api/main.go`, decide at startup which middleware to load based on `KCO_AUTH_MODE=api_key|jwt`; synchronously add `KCO_JWT_*` to `.env.example` and `config.yaml.example`.
3. In `Sign` inside `internal/gate/gate.go`, change "find role by key" to "find role by `sub` or `roles` claims" while **keeping the state-machine direction unchanged**.
4. In `Promote`, retain plan-hash validation; API Key → JWT bearer is only a transport substitution; the 403 rejection text and the manual-confirmation hints do not need changes.
5. End-to-end verification: keep the existing 13-path curl smoke tests and add token issuance plus expiry/tampering tests in `KCO_AUTH_MODE=jwt`.

**OAuth 2.0**: we recommend reusing the hospital's existing IdP (e.g., an LDAP/SAML gateway or unified identity platform); this service acts only as a resource server. Recommended scope names: `kpi:sign:statistician` / `kpi:sign:ops` / `kpi:audit`, corresponding one-to-one to the three promote actions of this project.

**Audit-log fields and retention**:

| Field | Source | Required | Notes |
|-------|--------|----------|-------|
| `ts` | Injected clock | Yes | UTC ISO 8601 with millisecond precision; aligned with the log contract |
| `level` | DEBUG/INFO/WARNING/ERROR/CRITICAL | Yes | Shares the same whitelist as `worker.logging_setup` |
| `trial_id` | Route parameter or `runs/<id>/` path segment | Yes | Use `-` if missing |
| `round` | Trial round | Integer >= 0 | `-1` indicates "non-trial context" |
| `component` | `kco.api` / `kco.worker.trial` / `kco.api.gate`, etc. | Yes | First-level module name |
| `event` | Event name (`trial_started` / `gate_signed` / `promote` / `auth_failed`, etc.) | Yes | Short, verb-noun structure |
| `payload` | dict / list / str serialized | Yes | Do not write patient numbers / batch numbers / expiry dates; the payload itself forbids these too |

**Recommended retention** (given as the median convention for hospital archives and graded-protection requirements; the IT / medical-insurance office must verify against the actual rules of the hospital):

- `keep_discard.log` / `audit.log` / `first_divergence.json` / `wecom_card.json` / `oa.html` / `oa.md`: recommended **at least 180 days** online + cold archive ≥ 1 year (aligned with the hospital's interface-log retention policy).
- `runs/<trial_id>/input.json` and `worker_output.json` (containing plan_hash and payload): same as above.
- SQLite gate database (trial status, signers, plan_hash): recommended **at least 365 days** online, combined with the `KCO_GATE_RETENTION_DAYS` startup validation.
- Cleanup strategy: a cron job or `scripts/cleanup_runs.py` (filled in by a later Phase 4 task) rolls off trial directories and gate rows older than the retention period; before deletion, verify that the SQLite `gate` table has no active records.

## Project Structure

```
kpi-collect-order/
├── README.md
├── .gitignore
├── .env.example
├── config.yaml.example
├── Dockerfile.api            # Go API multi-stage image (distroless + non-root)
├── Dockerfile.worker         # Python worker image (venv copy)
├── docker-compose.yml        # Two processes / shared runs volume / healthcheck
├── cmd/                      # Go API entrypoint (main.go + adapters/ + internal/)
│   ├── adapters/             # Airflow / DolphinScheduler / TDS adapters
│   └── internal/             # server / auth / gate / notify / config sub-packages
├── internal/                 # Gate state machine + notify ticket rendering
├── worker/                   # Python worker: config / constraints / scoring / replay / dryrun / CLI
├── web/                      # React + Vite + TypeScript SPA (TrialList / TrialDetail / Promote)
├── tests/                    # pytest and go test cases + end-to-end scenarios + test_config.py
├── scripts/                  # demo.sh, seed_replay.py, etc.
├── runs/                     # Trial decision logs and baseline-comparison outputs (shared volume)
├── samples/                  # Desensitized samples: DAG, arrival events, trial requests
├── docs/                     # Demo screenshots and developer documentation
└── qrcode.jpg
```

## License

MIT

---

## Follow Us

Scan the QR code to follow our official account for updates and community access:

![Follow Us](qrcode.jpg)