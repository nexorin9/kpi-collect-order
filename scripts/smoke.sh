#!/usr/bin/env bash
# smoke.sh — curl /health /ready /openapi.json against a running api.
#
# Assumes the api service is already up on the given port.  Defaults
# match docker-compose.yml (api on :8080).  Used both manually and
# inside `make smoke` so CI has a single source of truth for the
# minimal green-path checks.
#
# Exit codes:
#   0  all checks pass
#   1  one or more checks failed
#   2  usage error

set -uo pipefail

PORT="${1:-8080}"
MOCK_MODE="${2:-true}"
BASE_URL="http://127.0.0.1:${PORT}"

pass=0
fail=0

check() {
    local label="$1"
    local url="$2"
    local expected_status="$3"
    local body_contains="${4:-}"

    local status
    status="$(curl -sS -o /tmp/kco-smoke-body -w '%{http_code}' "${url}" || echo "000")"
    if [[ "${status}" != "${expected_status}" ]]; then
        printf '\033[31m[FAIL]\033[0m %s — got %s, expected %s\n' "${label}" "${status}" "${expected_status}"
        fail=$((fail + 1))
        return
    fi
    if [[ -n "${body_contains}" ]]; then
        if ! grep -q -- "${body_contains}" /tmp/kco-smoke-body; then
            printf '\033[31m[FAIL]\033[0m %s — body missing %s\n' "${label}" "${body_contains}"
            fail=$((fail + 1))
            return
        fi
    fi
    printf '\033[32m[PASS]\033[0m %s (HTTP %s)\n' "${label}" "${status}"
    pass=$((pass + 1))
}

printf '\033[36m[kco-smoke]\033[0m base=%s mock=%s\n' "${BASE_URL}" "${MOCK_MODE}"

check "GET /health"          "${BASE_URL}/health"        200 '"status":"ok"'
check "GET /ready"           "${BASE_URL}/ready"         200 '"schedulers"'
check "GET /openapi.json"    "${BASE_URL}/openapi.json"  200 '"openapi"'
check "GET /v1/schedulers"   "${BASE_URL}/v1/schedulers" 200 'airflow'

# Cleanup the temp file.
rm -f /tmp/kco-smoke-body

printf '\033[36m[kco-smoke]\033[0m %d pass / %d fail\n' "${pass}" "${fail}"

if [[ "${fail}" -gt 0 ]]; then
    exit 1
fi
exit 0
