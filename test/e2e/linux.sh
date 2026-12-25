#!/usr/bin/env bash
# Runs run.sh inside a disposable Linux container (golang:1.27-bookworm) next to a disposable
# Redis container on a private network, so the socket behaviour is checked on Linux too.
# Everything it creates (network, two containers) is removed by ID at exit. The backend-down
# check is skipped there (run.sh does not own the Redis container); run.sh on the host covers it.
#
# Usage: test/e2e/linux.sh       Env: SKELETON_DIR=/path (local laravel/go checkout, optional)

set -uo pipefail

GO_IMAGE=${GO_IMAGE:-golang:1.27-bookworm}
REDIS_IMAGE=${REDIS_IMAGE:-redis:7-alpine}
E2E_DIR=$(cd "$(dirname "$0")" && pwd)
MODULE_DIR=$(cd "$E2E_DIR/../.." && pwd)
TAG="${CONTAINER_PREFIX:-dqgo-e2e}-linux-$(date -u +%Y%m%dT%H%M%SZ)-$$"
NET="" REDIS=""

cleanup() {
  docker rm -f "$TAG-go" >/dev/null 2>&1
  [ -n "$REDIS" ] && docker rm -f "$REDIS" >/dev/null 2>&1
  [ -n "$NET" ] && docker network rm "$NET" >/dev/null 2>&1
}
trap cleanup EXIT

NET=$(docker network create "$TAG") || exit 1
REDIS=$(docker run -d --rm --network "$NET" --network-alias redis --name "$TAG-redis" "$REDIS_IMAGE") || exit 1

mounts=(-v "$MODULE_DIR:/src")
skeleton_env=()
if [ -n "${SKELETON_DIR:-}" ]; then
  mounts+=(-v "$SKELETON_DIR:/skeleton:ro")
  skeleton_env=(-e SKELETON_DIR=/skeleton)
fi

docker run --rm --network "$NET" --name "$TAG-go" "${mounts[@]}" ${skeleton_env[@]+"${skeleton_env[@]}"} \
  -e EXTERNAL_REDIS=redis:6379 -e GOFLAGS=-buildvcs=false "$GO_IMAGE" \
  bash -c 'apt-get update -qq >/dev/null && apt-get install -y -qq jq sqlite3 >/dev/null && /src/test/e2e/run.sh'
