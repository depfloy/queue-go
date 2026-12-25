#!/usr/bin/env bash
# End-to-end test for github.com/depfloy/queue-go.
#
# Builds a real Laravel Go app (the laravel/go application skeleton at a pinned commit, which is
# what `laravel new --go` scaffolds), adds this module through a `replace` directive and the one
# `Packages` line, and runs it against sqlite (database queue driver) and a disposable Redis
# container. Every check id below maps to a row in FAILURE-MODES.md.
#
# Usage: test/e2e/run.sh            (re-runnable; cleans up after itself)
# Env:   SKELETON_DIR=/path         use a local checkout of laravel/go instead of cloning
#        KEEP_WORKDIR=1             keep the temp dir for debugging
#        REDIS_IMAGE=redis:7-alpine
#        GOTOOLCHAIN=go1.27.4       Go release to build with
#        DATABASES="pgsql mysql"    engines for the failed jobs phase besides sqlite (empty skips)
#        ONLY=failed                run only the build and the failed jobs phase
#        EXTERNAL_REDIS=host:port   use an existing disposable Redis instead of starting a container
#                                   (used by linux.sh; the backend-down check is then skipped)
#
# Exit status: 0 when every check passed, 1 otherwise. Result log: test/e2e/results/<stamp>/.

set -uo pipefail

SKELETON_REPO=https://github.com/laravel/go.git
SKELETON_SHA=6dd8bd22b9d335e55b190aa16f3271e73c97cd25
REDIS_IMAGE=${REDIS_IMAGE:-redis:7-alpine}
GO=${GO:-$(command -v go || echo /opt/homebrew/bin/go)}
# Go 1.27.0 can hang forever in database/sql (a lost wakeup in closingMutex, fixed by 1.27.4).
export GOTOOLCHAIN=${GOTOOLCHAIN:-go1.27.4}

E2E_DIR=$(cd "$(dirname "$0")" && pwd)
MODULE_DIR=$(cd "$E2E_DIR/../.." && pwd)
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
RESULTS="$E2E_DIR/results/$STAMP"
mkdir -p "$RESULTS"
LOG="$RESULTS/result.log"

# Short path: macOS sun_path is 104 bytes and $TMPDIR is long.
WORK=$(mktemp -d /tmp/dqgo.XXXXXX)
APP="$WORK/app"
TOOLS="$WORK/tools"
REDIS_CID=""
RECEIVER_PID=""
DB_CIDS=()
PASSED=0
FAILED=0
MARKER="PAYLOAD-MARKER-$RANDOM$RANDOM"

log() { printf '%s\n' "$*" | tee -a "$LOG"; }
pass() { PASSED=$((PASSED + 1)); log "PASS [$1] $2"; }
fail() { FAILED=$((FAILED + 1)); log "FAIL [$1] $2"; }
# check <id> <description> <command...>: runs the command, PASS on exit 0.
check() {
  local id=$1 desc=$2; shift 2
  local out
  if out=$("$@" 2>&1); then pass "$id" "$desc"; else fail "$id" "$desc"; fi
  [ -n "$out" ] && printf '%s\n' "$out" | sed 's/^/    /' | tee -a "$LOG" >/dev/null
  return 0
}
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
skip() { log "SKIP [$1] $2"; }
die() { log "ABORT: $*"; FAILED=$((FAILED + 1)); finish; }

cleanup() {
  [ -n "$RECEIVER_PID" ] && kill "$RECEIVER_PID" 2>/dev/null
  [ -n "$REDIS_CID" ] && docker rm -f "$REDIS_CID" >/dev/null 2>&1
  [ ${#DB_CIDS[@]} -gt 0 ] && docker rm -f "${DB_CIDS[@]}" >/dev/null 2>&1
  if [ "${KEEP_WORKDIR:-0}" = 1 ]; then log "workdir kept: $WORK"; else rm -rf "$WORK"; fi
}
finish() {
  log ""
  log "SUMMARY: $PASSED passed, $FAILED failed"
  cleanup
  trap - EXIT
  [ "$FAILED" -eq 0 ] && exit 0
  exit 1
}
trap finish EXIT
trap 'die "interrupted"' INT TERM

# run_bounded <seconds> <stdout> <stderr> <cmd...>: runs cmd in the background, kills it after
# <seconds>. Sets RUN_PID, RUN_EXIT (124 on timeout) and RUN_MS.
run_bounded() {
  local limit=$1 out=$2 err=$3; shift 3
  local started; started=$(now_ms)
  (cd "$APP" && exec "$@") >"$out" 2>"$err" &
  RUN_PID=$!
  local waited=0
  while kill -0 "$RUN_PID" 2>/dev/null; do
    if [ "$waited" -ge $((limit * 10)) ]; then
      kill -9 "$RUN_PID" 2>/dev/null; wait "$RUN_PID" 2>/dev/null; RUN_EXIT=124
      RUN_MS=$(($(now_ms) - started)); return 0
    fi
    sleep 0.1; waited=$((waited + 1))
  done
  wait "$RUN_PID"; RUN_EXIT=$?
  RUN_MS=$(($(now_ms) - started))
}

start_receiver() { # <socket> <out> [extra flags]
  local sock=$1 out=$2; shift 2
  rm -f "$sock" "$out"
  "$TOOLS/receiver" -socket "$sock" -out "$out" "$@" >"$out.ready" 2>"$out.err" &
  RECEIVER_PID=$!
  for _ in $(seq 1 50); do grep -q ready "$out.ready" 2>/dev/null && return 0; sleep 0.1; done
  die "receiver did not start: $(cat "$out.err")"
}
stop_receiver() {
  [ -z "$RECEIVER_PID" ] && return 0
  kill -TERM "$RECEIVER_PID" 2>/dev/null; wait "$RECEIVER_PID" 2>/dev/null
  RECEIVER_PID=""
}

# app_env: the environment every app invocation gets on top of .env.
app() { (cd "$APP" && env "$@"); }
stats() { (cd "$APP" && ./app depfloy:queue-stats "$@"); }

log "depfloy-queue-go E2E $STAMP"
log "module: $MODULE_DIR"
log "workdir: $WORK"

# --- Preflight ---------------------------------------------------------------------------------
for bin in "$GO" git jq python3 sqlite3 perl; do
  command -v "$bin" >/dev/null 2>&1 || die "missing tool: $bin"
done
if [ -z "${EXTERNAL_REDIS:-}" ]; then
  command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1 || die "docker daemon not reachable"
fi
log "platform: $(uname -sm)"

# --- Schema --------------------------------------------------------------------------------------
SCHEMA="$MODULE_DIR/protocol/v1.schema.json"
[ -f "$SCHEMA" ] || die "schema missing: $SCHEMA"
log "schema: $SCHEMA ($(shasum -a 256 "$SCHEMA" | cut -c1-16))"

# --- Build ---------------------------------------------------------------------------------------
log ""
log "== build"
(cd "$E2E_DIR/tools" && "$GO" build -o "$TOOLS/receiver" ./receiver && "$GO" build -o "$TOOLS/check" ./check) \
  >"$RESULTS/build-tools.log" 2>&1 || die "tool build failed: $(tail -20 "$RESULTS/build-tools.log")"

if [ -n "${SKELETON_DIR:-}" ]; then
  cp -R "$SKELETON_DIR" "$APP" && rm -rf "$APP/.git"
else
  mkdir -p "$APP"
  (cd "$APP" && git init -q && git fetch -q --depth 1 "$SKELETON_REPO" "$SKELETON_SHA" && git checkout -q FETCH_HEAD && rm -rf .git) \
    || die "could not fetch laravel/go@$SKELETON_SHA"
fi
log "skeleton: laravel/go@$SKELETON_SHA"

# The only edits to the scaffold: the sqlite and mysql drivers next to postgres, the
# one registration line, a switch for discarding failed jobs, and the test's own jobs and dispatch command.
BOOT="$APP/bootstrap/app.go"
cp "$BOOT" "$BOOT.orig"
perl -0pi -e 's#"go.laravel.com/db/postgres"#"go.laravel.com/db/mysql"\n\t"go.laravel.com/db/postgres"\n\t"go.laravel.com/db/sqlite"#; s#postgres\.Driver#sqlite.Driver, postgres.Driver, mysql.Driver#; s#\n\tlaravel "go.laravel.com"\n#\n\tdepfloyqueue "github.com/depfloy/queue-go"\n\tlaravel "go.laravel.com"\n#; s#\treturn laravel.Options\{\n#\treturn laravel.Options{\n\t\tPackages: []laravel.Package{depfloyqueue.New()},\n\t\tConfigure: func(cfg *config.Config, env *config.Env) { cfg.Queue.Failed.Discard = env.String("E2E_DISCARD", "") != "" },\n#' "$BOOT"
diff -u "$BOOT.orig" "$BOOT" >"$RESULTS/bootstrap.diff"; rm -f "$BOOT.orig"
grep -q 'depfloyqueue.New()' "$BOOT" || die "registration line not inserted"
cp "$E2E_DIR/testdata/app/jobs/e2e.go" "$APP/jobs/e2e.go"
cp "$E2E_DIR/testdata/app/jobs/jobs.go" "$APP/jobs/jobs.go"
cp "$E2E_DIR/testdata/app/commands/e2e_dispatch.go" "$APP/commands/e2e_dispatch.go"
perl -0pi -e 's#\t&Inspire\{\},\n#\t&Inspire{},\n\t&E2EDispatch{},\n#' "$APP/commands/commands.go"
grep -q 'E2EDispatch' "$APP/commands/commands.go" || die "dispatch command not listed"

(cd "$APP" && "$GO" mod edit -require=github.com/depfloy/queue-go@v0.0.0 -replace=github.com/depfloy/queue-go="$MODULE_DIR" \
  && "$GO" mod tidy && "$GO" build -o app . && "$GO" build -race -o app-race .) >"$RESULTS/build-app.log" 2>&1
BUILD_OK=$?
GO_USED=$(cd "$APP" && "$GO" version)
FRAMEWORK_REQ=$(cd "$APP" && "$GO" list -m -f '{{.Version}}' go.laravel.com 2>/dev/null)
log "go: $GO_USED"
log "framework: go.laravel.com $FRAMEWORK_REQ"
if [ "$BUILD_OK" -eq 0 ]; then pass build "real app builds with the module (normal and -race)"; else
  fail build "real app build"; tail -30 "$RESULTS/build-app.log" | sed 's/^/    /' | tee -a "$LOG"; finish; fi
EXPECT_FV=${FRAMEWORK_REQ#v}

check build-xplat "module builds for linux and windows, vet clean" \
  bash -c "cd '$MODULE_DIR' && GOOS=linux GOARCH=amd64 '$GO' build ./... && GOOS=windows GOARCH=amd64 '$GO' build ./... && '$GO' vet ./..."

# --- Environment ---------------------------------------------------------------------------------
if [ -n "${EXTERNAL_REDIS:-}" ]; then
  REDIS_ADDR=$EXTERNAL_REDIS
  log "redis: external $REDIS_ADDR"
else
  REDIS_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
  REDIS_CID=$(docker run -d --rm --name "${CONTAINER_PREFIX:-dqgo-e2e}-$STAMP-$$" -p "127.0.0.1:$REDIS_PORT:6379" "$REDIS_IMAGE") \
    || die "could not start redis container"
  REDIS_ADDR=127.0.0.1:$REDIS_PORT
  log "redis: container ${REDIS_CID:0:12} on $REDIS_ADDR"
  for _ in $(seq 1 50); do docker exec "$REDIS_CID" redis-cli ping 2>/dev/null | grep -q PONG && break; sleep 0.2; done
fi

cat >"$APP/.env" <<EOF
APP_NAME=DepfloyQueueE2E
APP_ENV=local
APP_KEY=base64:$(head -c 32 /dev/urandom | base64)
APP_DEBUG=true
LOG_CHANNEL=stderr
LOG_LEVEL=info
DATABASE_URL=sqlite:storage/database.sqlite
CACHE_STORE=database
SESSION_DRIVER=database
QUEUE_CONNECTION=database
REDIS_URL=redis://$REDIS_ADDR
REDIS_DB=0
EOF
(cd "$APP" && ./app migrate --force) >"$RESULTS/migrate.log" 2>&1 || die "migrate failed: $(tail -5 "$RESULTS/migrate.log")"
DB="$APP/storage/database.sqlite"
failed_count() { sqlite3 "$DB" 'select count(*) from failed_jobs;'; }

SNAPS="$RESULTS/snapshots.jsonl"; : >"$SNAPS"
EVENTS_ALL="$RESULTS/events-all.jsonl"; : >"$EVENTS_ALL"
collect_snap() { cat "$1" >>"$SNAPS"; }

dispatch() { (cd "$APP" && ./app e2e:dispatch --secret "$MARKER" "$@") >>"$RESULTS/dispatch.log" 2>&1 || die "dispatch failed: $*"; }

. "$E2E_DIR/failed-jobs.sh"

if [ "${ONLY:-}" != failed ]; then
# --- §1 snapshot ---------------------------------------------------------------------------------
log ""
log "== snapshot (database + redis)"
O="$RESULTS/snap-empty.out"
stats --once >"$O" 2>"$O.err"; E=$?; collect_snap "$O"
check snap-default "no flags: one row, default connection's default queue, exit 0 (exit=$E)" \
  "$TOOLS/check" snapshot -file "$O" -exit "$E" -rows 1 -framework-version "$EXPECT_FV" -row database:default=0/0/0
check snap-empty "empty queue: oldest_pending_age_ms null/absent" \
  "$TOOLS/check" snapshot -file "$O" -age-null database:default

T0=$(now_ms)
dispatch --connection database --ok 7 --delayed 3
dispatch --connection database --queue emails --ok 2
dispatch --connection redis --queue snapq --ok 5 --delayed 4
sleep 3
O="$RESULTS/snap-counts.out"
stats --once --queues=redis:snapq,emails >"$O" 2>"$O.err"; E=$?; collect_snap "$O"
AGE_MAX=$(($(now_ms) - T0 + 2000))
check snap-db "database: pending=7 delayed=3 reserved=0, age in [2000,$AGE_MAX] ms, no approximate" \
  "$TOOLS/check" snapshot -file "$O" -exit "$E" -row database:default=7/3/0 -age database:default=2000:$AGE_MAX -no-approximate database:default
check snap-redis "redis: pending=5 delayed=4 reserved=0, age in [2000,$AGE_MAX] ms" \
  "$TOOLS/check" snapshot -file "$O" -row redis:snapq=5/4/0 -age redis:snapq=2000:$AGE_MAX -no-approximate redis:snapq
check snap-queues-flag "--queues: 'emails' resolves to default connection; 3 rows" \
  "$TOOLS/check" snapshot -file "$O" -rows 3 -row database:emails=2/0/0

O="$RESULTS/snap-watch.out"
(cd "$APP" && DEPFLOY_QUEUE_WATCH=' sync:default , nope:default,emails,database:' ./app depfloy:queue-stats --once --queues=emails,redis:snapq,redis:snapq) \
  >"$O" 2>"$O.err"; E=$?; collect_snap "$O"
check snap-watch "env+flag: duplicates collapse, sync/unknown are supported:false, exit 0" \
  "$TOOLS/check" snapshot -file "$O" -exit "$E" -rows 5 -row database:default=7/3/0 -row database:emails=2/0/0 \
  -row redis:snapq=5/4/0 -unsupported sync:default -unsupported nope:default

for sig in TERM INT; do
  O="$RESULTS/snap-interval-$sig.out"
  (cd "$APP" && exec ./app depfloy:queue-stats --interval=1) >"$O" 2>"$O.err" &
  P=$!; sleep 2.6; kill -"$sig" "$P"
  W=0; while kill -0 "$P" 2>/dev/null && [ $W -lt 100 ]; do sleep 0.1; W=$((W + 1)); done
  kill -9 "$P" 2>/dev/null; wait "$P"; E=$?; collect_snap "$O"
  check "snap-interval-$(echo $sig | tr A-Z a-z)" "--interval=1 repeats, exits 0 on SIG$sig (exit=$E)" \
    "$TOOLS/check" snapshot -file "$O" -exit "$E" -lines-min 2
done

# Clear what the snapshot phase queued so the worker phases start from empty queues.
(cd "$APP" && ./app queue:clear database && ./app queue:clear --queue emails database && ./app queue:clear --queue snapq redis) \
  >>"$RESULTS/dispatch.log" 2>&1 || true

# --- §2 job datagrams ----------------------------------------------------------------------------
SOCK="$WORK/q.sock"

# events_run <id> <connection> <queue> <concurrency> <okN> <okSleepMs> <dotenv|process>
# dotenv: DEPFLOY_QUEUE_SOCKET is only in the app's .env; process: only in the process env.
events_run() {
  local id=$1 conn=$2 queue=$3 conc=$4 okn=$5 sleepms=$6 via=$7
  local out="$RESULTS/$id.events.jsonl"
  start_receiver "$SOCK" "$out" -rcvbuf 4194304
  dispatch --connection "$conn" --queue "$queue" --ok "$okn" --ok-sleep "$sleepms" --flaky 3 --doomed 2 --releaser 2 --deleter 2
  local fbefore; fbefore=$(failed_count)
  local tsmin; tsmin=$(($(now_ms) / 1000))
  local args=(queue:work --queue "$queue" --stop-when-empty)
  [ "$conc" != 1 ] && args+=(--concurrency="$conc")
  args+=("$conn")
  local envs=(GORACE=halt_on_error=1)
  if [ "$via" = dotenv ]; then
    cp "$APP/.env" "$APP/.env.before"; echo "DEPFLOY_QUEUE_SOCKET=$SOCK" >>"$APP/.env"
  else
    envs+=(DEPFLOY_QUEUE_SOCKET="$SOCK")
  fi
  run_bounded 180 "$RESULTS/$id.worker.out" "$RESULTS/$id.worker.err" \
    env -u DEPFLOY_QUEUE_SOCKET "${envs[@]}" ./app-race "${args[@]}"
  [ "$via" = dotenv ] && mv "$APP/.env.before" "$APP/.env"
  local tsmax=$(($(now_ms) / 1000 + 1))
  sleep 0.3; stop_receiver
  cat "$out" >>"$EVENTS_ALL"
  local fafter; fafter=$(failed_count)
  log "  $id: worker pid=$RUN_PID exit=$RUN_EXIT ${RUN_MS}ms, failed_jobs +$((fafter - fbefore))"
  check "$id" "socket via $via: exact (job,attempt,outcome) multiset, fields, pid, exception type, no payload" \
    "$TOOLS/check" events -file "$out" -connection "$conn" -queue "$queue" -pid "$RUN_PID" \
    -ok "$okn" -ok-sleep "$sleepms" -flaky 3 -doomed 2 -releaser 2 -deleter 2 \
    -ts-min "$tsmin" -ts-max "$tsmax" -marker "$MARKER" -marker ERRMSG-MARKER
  check "$id-worker" "worker exit 0, doomed jobs in failed_jobs (+2), no DATA RACE" \
    bash -c "[ $RUN_EXIT -eq 0 ] && [ $((fafter - fbefore)) -eq 2 ] && ! grep -q 'DATA RACE' '$RESULTS/$id.worker.err'"
  LAST_RUN_MS=$RUN_MS
}

log ""
log "== events: database, default concurrency"
events_run ev-db-c1 database evdb 1 20 20 dotenv

log ""
log "== events: redis, --concurrency=4 (-race build)"
events_run ev-redis-c4 redis evq 4 200 40 process
SERIAL_MS=$((200 * 40))
check ev-redis-c4-concurrent "jobs actually overlapped: ${LAST_RUN_MS}ms < 60% of serial ${SERIAL_MS}ms" \
  test "$LAST_RUN_MS" -lt $((SERIAL_MS * 6 / 10))
check race "no DATA RACE reported in any -race worker run" \
  bash -c "! grep -l 'DATA RACE' '$RESULTS'/*.worker.err"

# --- Never delay / fail / panic a job ------------------------------------------------------------
# quiet_run <id> <description> <socket-env-value|UNSET> <jobs> <concurrency>
quiet_run() {
  local id=$1 desc=$2 sockval=$3 n=$4 conc=$5
  dispatch --connection redis --queue quiet --ok "$n"
  local fbefore; fbefore=$(failed_count)
  local envs=(GORACE=halt_on_error=1)
  [ "$sockval" != UNSET ] && envs+=(DEPFLOY_QUEUE_SOCKET="$sockval")
  run_bounded 120 "$RESULTS/$id.worker.out" "$RESULTS/$id.worker.err" \
    env -u DEPFLOY_QUEUE_SOCKET "${envs[@]}" ./app-race queue:work --queue quiet --stop-when-empty --concurrency="$conc" redis
  local fafter; fafter=$(failed_count)
  local left; left=$(cd "$APP" && ./app depfloy:queue-stats --once --queues=redis:quiet 2>/dev/null | tee -a "$SNAPS" | jq -r '.queues[] | select(.queue=="quiet") | (.pending+.delayed+.reserved)')
  log "  $id: exit=$RUN_EXIT ${RUN_MS}ms left=$left failed_jobs +$((fafter - fbefore))"
  check "$id" "$desc: worker exit 0, $n jobs done, none failed, no depfloy/socket noise on stderr" \
    bash -c "[ $RUN_EXIT -eq 0 ] && [ '$left' = 0 ] && [ $((fafter - fbefore)) -eq 0 ] && ! grep -qiE 'depfloy|sendto|q\.sock|DATA RACE' '$RESULTS/$id.worker.err'"
  QUIET_MS=$RUN_MS
}

log ""
log "== never delay, fail or panic a job"
quiet_run baseline "no socket configured (baseline)" UNSET 300 4
BASE_MS=$QUIET_MS

UNSET_OUT="$RESULTS/env-unset.events.jsonl"
start_receiver "$SOCK" "$UNSET_OUT" -rcvbuf 4194304
quiet_run env-unset "DEPFLOY_QUEUE_SOCKET unset, receiver listening" UNSET 20 1
sleep 0.3; stop_receiver
check env-unset-silent "env unset: receiver got 0 datagrams" bash -c "[ ! -s '$UNSET_OUT' ]"

quiet_run sock-missing "socket path does not exist" "$WORK/missing.sock" 50 4
: >"$WORK/plain-file"
quiet_run sock-file "socket path is a regular file" "$WORK/plain-file" 50 4
LONG="$WORK/$(printf 'x%.0s' $(seq 1 150)).sock"
quiet_run sock-long "socket path longer than sun_path" "$LONG" 50 4

FULL_OUT="$RESULTS/sock-full.events.jsonl"
start_receiver "$SOCK" "$FULL_OUT" -no-read -rcvbuf 2048
quiet_run sock-full "receiver bound but never reads (buffer full)" "$SOCK" 300 4
FULL_MS=$QUIET_MS
stop_receiver
cat "$FULL_OUT" >>"$EVENTS_ALL"
QUEUED=$(grep -c . "$FULL_OUT" 2>/dev/null || echo 0)
check sock-full-filled "buffer really filled: receiver held $QUEUED of 300 datagrams (< 300)" test "$QUEUED" -lt 300
check sock-full-timing "full buffer did not delay jobs: ${FULL_MS}ms <= 2x baseline ${BASE_MS}ms + 5000" \
  test "$FULL_MS" -le $((BASE_MS * 2 + 5000))

# --- Backend down --------------------------------------------------------------------------------
log ""
log "== backend down"
if [ -n "$REDIS_CID" ]; then
  docker stop -t 1 "$REDIS_CID" >/dev/null 2>&1; REDIS_CID=""
  O="$RESULTS/snap-dead.out"
  run_bounded 30 "$O" "$O.err" env ./app depfloy:queue-stats --once --queues=redis:snapq
  collect_snap "$O"
  check snap-dead "redis stopped: row supported:false, database row intact, exit 0 in ${RUN_MS}ms (<30s)" \
    "$TOOLS/check" snapshot -file "$O" -exit "$RUN_EXIT" -unsupported redis:snapq -supported database:default
  check snap-dead-reason "reason carries the error type only; the driver message (address) goes to stderr" \
    bash -c "jq -e '[.queues[] | select(.connection==\"redis\") | .reason] | all(test(\"127[.]0[.]0[.]1|refused\") | not)' '$O' >/dev/null && grep -q 'refused' '$O.err'"
else
  skip snap-dead "external redis is not ours to stop"
fi

# --- Schema --------------------------------------------------------------------------------------
log ""
log "== schema"
check schema "every snapshot line and datagram validates against v1.schema.json" \
  "$TOOLS/check" schema -schema "$SCHEMA" "$SNAPS" "$EVENTS_ALL"
check schema-nonempty "schema check saw both kinds" \
  bash -c "[ -s '$SNAPS' ] && [ -s '$EVENTS_ALL' ]"
fi

finish
