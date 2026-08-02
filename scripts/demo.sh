#!/usr/bin/env bash
# scripts/demo.sh — 一键演示：seed → 全量回归 → e2e A–E → Go 服务 trial 提交/查询/dry-run → Web UI curl → 汇总
#
# 用法：
#   bash scripts/demo.sh
#
# 退出码约定：
#   0   — 全部场景通过、关键指标写入磁盘日志
#   2   — 运行环境缺失依赖
#   3   — worker 单测失败
#   4   — e2e 失败
#   5   — Go 服务启动失败
#   6   — trial 提交失败
#   7   — Web UI 构建/启动失败
#   8   — 清理阶段失败（不影响演示整体结果）

set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p runs/demo
LOG="$ROOT_DIR/runs/demo/demo.log"
: > "$LOG"

step() {
    printf '\n=== %s ===\n' "$1" | tee -a "$LOG"
}

ok() {
    printf '[ OK ] %s\n' "$1" | tee -a "$LOG"
}

warn() {
    printf '[WARN] %s\n' "$1" | tee -a "$LOG"
}

fail() {
    printf '[FAIL] %s\n' "$1" | tee -a "$LOG"
    exit "${2:-1}"
}

# 全局可覆盖：API_PORT / WEB_PORT / KCO_MOCK_MODE
API_PORT="${API_PORT:-18080}"
WEB_PORT="${WEB_PORT:-18081}"
KCO_MOCK_MODE="${KCO_MOCK_MODE:-true}"

API_PID=""
WEB_PID=""

cleanup() {
    # Trap runs with `set -u` so we guard every reference to a possibly-unset
    # variable name explicitly.  Background subshells may have already
    # backgrounded off, so we always test -n before kill.
    if [[ -n "${WEB_PID:-}" ]] && kill -0 "$WEB_PID" 2>/dev/null; then
        kill "$WEB_PID" 2>/dev/null || true
        wait "$WEB_PID" 2>/dev/null || true
    fi
    if [[ -n "${API_PID:-}" ]] && kill -0 "$API_PID" 2>/dev/null; then
        kill "$API_PID" 2>/dev/null || true
        wait "$API_PID" 2>/dev/null || true
    fi
    rm -rf /tmp/kco-demo-web-* 2>/dev/null || true
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
step "1) 校验运行环境（Python / Go / Node / npm）"

PYTHON_BIN="${PYTHON_BIN:-python}"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
    fail "python not on PATH; set PYTHON_BIN or install python" 2
fi
PY_VERSION="$("$PYTHON_BIN" -c 'import sys;print(sys.version.split()[0])')"
ok "python=${PY_VERSION:-unknown}"

if ! command -v go >/dev/null 2>&1; then
    fail "go not on PATH; demo requires go to build the API" 2
fi
ok "$(go version)"

if command -v node >/dev/null 2>&1; then
    ok "$(node --version)"
else
    warn "node not on PATH — Web UI curl 步骤将被跳过"
fi

if command -v npm >/dev/null 2>&1; then
    ok "npm $(npm --version)"
fi

# ---------------------------------------------------------------------------
step "2) 重新 seed 回放语料（保证 tests/replay/ 与最新 seed 同步）"

if ! "$PYTHON_BIN" scripts/seed_replay.py >>"$LOG" 2>&1; then
    fail "seed_replay.py 失败；详见 $LOG" 2
fi
ok "tests/replay/:$(ls tests/replay 2>/dev/null | tr '\n' ' ')"

# ---------------------------------------------------------------------------
step "3) Worker 全量回归（prepare / trial / constraints / dag_ir / score / keep-discard / config / seed_replay）"

if ! "$PYTHON_BIN" -m pytest tests/ -q --ignore=tests/e2e >>"$LOG" 2>&1; then
    fail "worker 单测失败；详见 $LOG" 3
fi
ok "worker 单测通过"

# ---------------------------------------------------------------------------
step "4) 端到端场景 A–E"

if ! "$PYTHON_BIN" -m pytest tests/e2e -v >>"$LOG" 2>&1; then
    fail "e2e 失败；详见 $LOG" 4
fi
ok "e2e A–E 全部通过"

# ---------------------------------------------------------------------------
step "5) 构建并启动 Go API（mock=true，端口 ${API_PORT}）"

go build -o /tmp/kco-demo-api ./cmd/api >>"$LOG" 2>&1 || fail "go build 失败；详见 $LOG" 5
ok "Go API 构建成功 → /tmp/kco-demo-api"

KCO_API_PORT="$API_PORT" \
KCO_MOCK_MODE="$KCO_MOCK_MODE" \
KCO_GATE_IN_MEMORY=true \
KCO_RUNS_DIR="$ROOT_DIR/runs/demo" \
/tmp/kco-demo-api >>"$LOG" 2>&1 &
API_PID=$!

# 等服务启动（最多 10 秒）
START_OK=0
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
    if curl -fsS "http://127.0.0.1:${API_PORT}/health" >/dev/null 2>&1; then
        START_OK=1
        break
    fi
    sleep 0.5
done

if [[ "$START_OK" -ne 1 ]]; then
    fail "API 在 ${API_PORT} 未在 10 秒内响应 /health；详见 $LOG" 5
fi
ok "API 已在 http://127.0.0.1:${API_PORT} 启动（PID=${API_PID}）"

curl -fsS "http://127.0.0.1:${API_PORT}/health" 2>&1 | tee -a "$LOG" >/dev/null
curl -fsS "http://127.0.0.1:${API_PORT}/ready"  2>&1 | tee -a "$LOG" >/dev/null
curl -fsS "http://127.0.0.1:${API_PORT}/v1/schedulers" 2>&1 | tee -a "$LOG" >/dev/null
curl -fsS "http://127.0.0.1:${API_PORT}/docs" -o /dev/null -w "HTTP %{http_code} %{content_type}\n" 2>&1 | tee -a "$LOG"
curl -fsS "http://127.0.0.1:${API_PORT}/openapi.json" -o /dev/null -w "HTTP %{http_code} %{content_type}\n" 2>&1 | tee -a "$LOG"

# ---------------------------------------------------------------------------
step "6) 提交真实 trial（POST /v1/trials airflow + wait_seconds=60）"

TRIAL_BODY=$(cat <<'EOF'
{
  "target_scheduler": "airflow",
  "op": "patch_dag_node",
  "baseline_node_id": "node_baseline",
  "candidate_node_id": "node_baseline",
  "mutation_key": "wait_seconds",
  "mutation_value": 60,
  "time_budget_sec": 15,
  "extra_payload": {
    "punctuality": 0.95,
    "scanned_amount": 64000,
    "corpus_amount": 1280000,
    "unready_reads": 0
  }
}
EOF
)

SUBMIT_RESP=$(curl -fsS -X POST \
    -H "Content-Type: application/json" \
    -d "$TRIAL_BODY" \
    "http://127.0.0.1:${API_PORT}/v1/trials" 2>>"$LOG") \
    || fail "trial 提交失败；详见 $LOG" 6

TRIAL_ID=$(printf '%s' "$SUBMIT_RESP" | "$PYTHON_BIN" -c 'import json,sys;print(json.load(sys.stdin)["trial"]["trial_id"])')
PLAN_HASH=$(printf '%s' "$SUBMIT_RESP" | "$PYTHON_BIN" -c 'import json,sys;d=json.load(sys.stdin);print(d.get("trial",{}).get("plan_hash") or d.get("plan_hash") or "")')

ok "trial_id=${TRIAL_ID}"
ok "plan_hash=${PLAN_HASH:0:16}… (${#PLAN_HASH} chars)"

printf '%s\n' "$SUBMIT_RESP" | tee -a "$LOG" >/dev/null

# ---------------------------------------------------------------------------
step "7) 查询 trial 状态（GET /v1/trials/{id}）"

GET_RESP=$(curl -fsS "http://127.0.0.1:${API_PORT}/v1/trials/${TRIAL_ID}" 2>>"$LOG") \
    || fail "trial 查询失败；详见 $LOG" 6

TRIAL_STATE=$(printf '%s' "$GET_RESP" | "$PYTHON_BIN" -c 'import json,sys;print(json.load(sys.stdin)["trial"]["state"])')
PATCH_AVAIL=$(printf '%s' "$GET_RESP" | "$PYTHON_BIN" -c 'import json,sys;print(json.load(sys.stdin)["patch_available"])')

ok "trial.state=${TRIAL_STATE}"
ok "patch_available=${PATCH_AVAIL}"

printf '%s\n' "$GET_RESP" | tee -a "$LOG" >/dev/null

# ---------------------------------------------------------------------------
step "8) 查询 dry-run 补丁（GET /v1/trials/{id}/patch）"

PATCH_RESP=$(curl -fsS "http://127.0.0.1:${API_PORT}/v1/trials/${TRIAL_ID}/patch" 2>>"$LOG") \
    || fail "patch 查询失败；详见 $LOG" 6

PATCH_TARGET=$(printf '%s' "$PATCH_RESP" | "$PYTHON_BIN" -c 'import json,sys;print(json.load(sys.stdin).get("target_scheduler",""))')
PATCH_OP=$(printf '%s' "$PATCH_RESP" | "$PYTHON_BIN" -c 'import json,sys;print(json.load(sys.stdin).get("op",""))')

ok "patch.target_scheduler=${PATCH_TARGET}"
ok "patch.op=${PATCH_OP}"

printf '%s\n' "$PATCH_RESP" | tee -a "$LOG" >/dev/null

# ---------------------------------------------------------------------------
step "9) 调度器 dry-run（GET /v1/trials/{id}/dryrun — 走 Airflow adapter）"

DRYRUN_RESP=$(curl -fsS "http://127.0.0.1:${API_PORT}/v1/trials/${TRIAL_ID}/dryrun" 2>>"$LOG") \
    || fail "dryrun 调用失败；详见 $LOG" 6

DRYRUN_ADAPTER=$(printf '%s' "$DRYRUN_RESP" | "$PYTHON_BIN" -c 'import json,sys;print(json.load(sys.stdin).get("adapter",""))')
DRYRUN_ACCEPTED=$(printf '%s' "$DRYRUN_RESP" | "$PYTHON_BIN" -c 'import json,sys;d=json.load(sys.stdin);r=d.get("result",{}) or {};print(r.get("accepted",""))')

ok "dryrun.adapter=${DRYRUN_ADAPTER}"
ok "dryrun.result.accepted=${DRYRUN_ACCEPTED}"

printf '%s\n' "$DRYRUN_RESP" | tee -a "$LOG" >/dev/null

# ---------------------------------------------------------------------------
step "10) Web UI 构建与 curl（npm run build → vite preview）"

if ! command -v node >/dev/null 2>&1 || ! command -v npm >/dev/null 2>&1; then
    warn "node/npm 缺失；跳过 Web UI curl 步骤"
else
    if [[ ! -d web/node_modules ]]; then
        warn "web/node_modules 缺失，先 npm install（CI/离线环境可能耗时）"
        npm --prefix web install >>"$LOG" 2>&1 || warn "npm install 失败；将跳过 Web UI"
    fi

    if [[ -d web/node_modules ]]; then
        if ! npm --prefix web run build >>"$LOG" 2>&1; then
            warn "npm run build 失败；Web UI curl 步骤跳过（详见 $LOG）"
        else
            ok "SPA 构建成功"

            # 用 python http.server 提供 dist/，避免 npm preview 在 CI 中的交互
            DIST_DIR="$ROOT_DIR/web/dist"
            if [[ -d "$DIST_DIR" ]]; then
                # http.server logs to stderr by default — we redirect both
                # stdout and stderr to the absolute LOG path so the trap
                # can later find it regardless of cwd.  Use a subshell
                # to keep $ROOT_DIR untouched.
                (cd "$DIST_DIR" && "$PYTHON_BIN" -m http.server "$WEB_PORT" >>"$LOG" 2>&1) &
                WEB_PID=$!

                WEB_OK=0
                for _ in 1 2 3 4 5 6 7 8 9 10; do
                    if curl -fsS "http://127.0.0.1:${WEB_PORT}/" >/dev/null 2>&1; then
                        WEB_OK=1
                        break
                    fi
                    sleep 0.3
                done

                if [[ "$WEB_OK" -eq 1 ]]; then
                    HTML_BODY=$(curl -fsS "http://127.0.0.1:${WEB_PORT}/" 2>/dev/null)
                    HTML_HEAD="${HTML_BODY:0:600}"
                    ok "SPA index.html 已通过 http://127.0.0.1:${WEB_PORT}/ 提供（${#HTML_BODY} 字节）"
                    printf '%s\n' "$HTML_HEAD" | tee -a "$LOG" >/dev/null

                    # 验证 vite 入口 js 也能取到（仅取路径，不强制新内容）
                    ENTRY_JS=$(printf '%s' "$HTML_BODY" | grep -oE '/assets/index-[A-Za-z0-9_-]+\.js' | head -1 || true)
                    if [[ -n "$ENTRY_JS" ]]; then
                        curl -fsS -o /dev/null -w "  entry=${ENTRY_JS} HTTP %{http_code} %{size_download}B\n" \
                            "http://127.0.0.1:${WEB_PORT}${ENTRY_JS}" 2>>"$LOG" | tee -a "$LOG"
                        ok "SPA 入口脚本可达"
                    else
                        warn "未识别 SPA 入口脚本路径（可能 Vite 资源命名约定已变）"
                    fi
                else
                    warn "SPA 服务未在 ${WEB_PORT} 启动；跳过（详见 $LOG）"
                fi
            else
                warn "web/dist 不存在；跳过 SPA 演示"
            fi
        fi
    fi
fi

# ---------------------------------------------------------------------------
step "11) 关闭演示服务（API + Web）"

cleanup
ok "演示服务已关闭"

# ---------------------------------------------------------------------------
step "12) 演示结果汇总"

CORPUS_SHA=$(
    "$PYTHON_BIN" - <<'PY' 2>/dev/null
import json
from pathlib import Path
p = Path("tests/replay/corpus.manifest.json")
if p.exists():
    print(json.loads(p.read_text())["corpus_sha256"])
else:
    print("missing")
PY
)
BEST_HASH=$(
    if [[ -f runs/scenario-e/metrics.json ]]; then
        "$PYTHON_BIN" -c 'import json;print(json.load(open("runs/scenario-e/metrics.json"))["best_plan_hash"])' 2>/dev/null
    else
        echo "missing"
    fi
)

{
    echo "demo.sh finished"
    echo "log: $LOG"
    echo "api_log_port: ${API_PORT}"
    echo "web_log_port: ${WEB_PORT}"
    echo "corpus_sha256: ${CORPUS_SHA}"
    echo "best_plan_hash (scenario-e): ${BEST_HASH}"
    echo "submitted_trial_id: ${TRIAL_ID}"
    echo "submitted_plan_hash: ${PLAN_HASH}"
    echo "trial_state: ${TRIAL_STATE}"
    echo "dryrun_adapter: ${DRYRUN_ADAPTER}"
} | tee -a "$LOG"

echo
ok "demo.sh 全部通过：日志写入 $LOG"
