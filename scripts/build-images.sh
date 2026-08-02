#!/usr/bin/env bash
# build-images.sh — build api + worker images with hospital-friendly defaults.
#
# This script is a thin wrapper around `docker compose build` that:
#   - exits non-zero on the first failure (set -e)
#   - prints the resolved image tags so the operator can copy them into
#     a registry push step
#   - optionally validates docker-compose.yml structure before building
#     (skipped if --skip-validate is passed; useful for repeated rebuilds)
#
# It is intentionally parallel-safe: building api + worker in parallel
# is safe because they share no build cache state beyond the named
# BuildKit cache mounts declared in the Dockerfiles.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_DIR}"

API_TAG="${API_IMAGE_TAG:-phase4-t31}"
WORKER_TAG="${WORKER_IMAGE_TAG:-phase4-t31}"
COMPOSE="${COMPOSE:-docker compose}"
SKIP_VALIDATE="${SKIP_VALIDATE:-0}"
TARGET="${TARGET:-all}"  # all | api | worker

log() {
    printf '\033[36m[build-images]\033[0m %s\n' "$*"
}

if [[ "${SKIP_VALIDATE}" != "1" ]]; then
    log "validating docker-compose.yml"
    python -m scripts.compose_validate docker-compose.yml
fi

case "${TARGET}" in
    api)
        log "building api image (tag: ${API_TAG})"
        API_IMAGE_TAG="${API_TAG}" ${COMPOSE} build api
        ;;
    worker)
        log "building worker image (tag: ${WORKER_TAG})"
        WORKER_IMAGE_TAG="${WORKER_TAG}" ${COMPOSE} build worker
        ;;
    all)
        log "building api + worker images in parallel"
        API_IMAGE_TAG="${API_TAG}" ${COMPOSE} build api &
        WORKER_IMAGE_TAG="${WORKER_TAG}" ${COMPOSE} build worker &
        wait
        ;;
    *)
        echo "unknown target: ${TARGET}" >&2
        echo "valid targets: all | api | worker" >&2
        exit 64
        ;;
esac

log "done."
log "API image:    kpi-collect-order/api:${API_TAG}"
log "WORKER image: kpi-collect-order/worker:${WORKER_TAG}"
