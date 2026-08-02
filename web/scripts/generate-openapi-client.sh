#!/usr/bin/env bash
# Generate TypeScript client from the Go API OpenAPI spec.
#
# Usage:
#   bash scripts/generate-openapi-client.sh
#
# Requires the Go API server to be running on http://127.0.0.1:8080 so that
# `/openapi.json` is reachable.  The generated file lands at
# `src/api/openapi.d.ts` and is ignored by ESLint and Prettier (it is mechanic
# output; hand-written types live in `src/api/types.ts`).
#
# This script intentionally exits non-zero if the API server is not reachable
# so CI jobs can catch spec drift.

set -euo pipefail

cd "$(dirname "$0")/.."

API_URL="${API_URL:-http://127.0.0.1:8080}"
OUT_FILE="${OUT_FILE:-src/api/openapi.d.ts}"

if ! curl -fsS "${API_URL}/openapi.json" > /tmp/openapi.json; then
  echo "[generate-openapi-client] API server not reachable at ${API_URL}" >&2
  echo "[generate-openapi-client] start the API server with 'make run-api' first" >&2
  exit 1
fi

npx --yes openapi-typescript /tmp/openapi.json --output "${OUT_FILE}"
echo "[generate-openapi-client] wrote ${OUT_FILE}"
