# Sourced by run.sh: the depfloy:queue-failed phases (FAILURE-MODES.md section F). Uses run.sh's
# app, helpers and Redis container.
# shellcheck shell=bash

log ""
log "== failed jobs"
FAILED_SCHEMA="$MODULE_DIR/protocol/failed-v1.schema.json"
F_ALL="$RESULTS/failed-all.jsonl"; : >"$F_ALL"     # every stdout line of the command
F_LIST="$RESULTS/failed-list.jsonl"; : >"$F_LIST"  # the lines printed by list
OUT="$WORK/f.out"; ERR="$WORK/f.err"; RC=0
FENV=(TZ=Asia/Tokyo)                               # which database, for every app call below

fapp() { (cd "$APP" && env "${FENV[@]}" ./app "$@"); }
fq() { # runs the command: output in $OUT, status in $RC
  fapp depfloy:queue-failed "$@" >"$OUT" 2>"$ERR"; RC=$?
  cat "$OUT" >>"$F_ALL"
  if [ "${1:-}" = list ]; then cat "$OUT" >>"$F_LIST"; fi
}
jqt() { jq -e "$@" "$OUT" >/dev/null || { echo "rc=$RC out=$(cut -c1-600 "$OUT") err=$(head -c 300 "$ERR")"; return 1; }; }
all_of() { local e; for e in "$@"; do jqt "$e" || { echo "false: $e"; return 1; }; done; }
fdispatch() { fapp e2e:dispatch --secret "$MARKER" "$@" >>"$RESULTS/dispatch.log" 2>&1 || die "dispatch failed: $*"; }
fwork() { fapp queue:work --queue "$2" --stop-when-empty "$1" >>"$RESULTS/failed-worker.log" 2>&1; } # <connection> <queue>
row() { fapp depfloy:queue-failed list --job="$J$1" | jq -r '.jobs[0].id // empty'; }
ran() { grep -cx "$1" "$APP/storage/e2e-ran.log" 2>/dev/null; }
fix() { touch "$APP/storage/e2e-fixed"; }
unfix() { rm -f "$APP/storage/e2e-fixed" "$APP/storage/e2e-ran.log"; }
size() { fapp depfloy:queue-stats --once --queues="$1" 2>/dev/null | jq -r --arg q "${1#*:}" --arg c "${1%%:*}" '.queues[]|select(.queue==$q and .connection==$c)|.pending'; }
is() { [ "$1" = "$2" ] || { echo "got '$1', want '$2'"; return 1; }; }

fdispatch --connection redis --queue probe --fixable 1; fwork redis probe
fq list
JOB=$(jq -r '.jobs[0].job' "$OUT"); J=${JOB%FixableJob}
log "  job name prefix: '$J'"
fapp queue:flush >/dev/null 2>&1

failed_core() { # <label>
  local l=$1 t0 t1 id cursor ids page newest
  unfix; fapp queue:flush >/dev/null 2>&1
  fq list
  check "$l-empty" "empty store: supported, no jobs, next null" jqt '.supported and .jobs==[] and .next==null'
  t0=$(date +%s)
  fdispatch --connection redis --queue reports --fixable 3
  fdispatch --connection redis --queue reports --fixable-two 1
  fwork redis reports
  fdispatch --connection database --doomed 2 --big 1
  fwork database default
  t1=$(date +%s)
  fq list
  check "$l-list" "seven failures newest first, exception null, failed_at in the window, one line, exit 0" all_of \
    "$RC==0 and $(grep -c . "$OUT")==1" \
    "[.jobs[].job|ltrimstr(\"$J\")] == [\"BigJob\",\"DoomedJob\",\"DoomedJob\",\"FixableJobTwo\",\"FixableJob\",\"FixableJob\",\"FixableJob\"]" \
    'all(.jobs[]; .exception==null) and .next==null' "all(.jobs[]; .failed_at>=$t0 and .failed_at<=$t1)" \
    '.jobs[0].connection=="database" and .jobs[0].queue=="default" and .jobs[6].connection=="redis" and .jobs[6].queue=="reports"'
  newest=$(jq '.jobs[0].failed_at' "$OUT")
  filters() {
    fq list --job="${J}FixableJob"; jqt '(.jobs|length)==3' || return 1
    fq list --job="${J}Fixable"; jqt '.jobs==[] and .next==null' || return 1
    fq list --job="$MARKER"; jqt '.jobs==[]' || return 1
    fq list --queue=reports; jqt '(.jobs|length)==4' || return 1
    fq list --connection=database; jqt '(.jobs|length)==3' || return 1
    fq list --connection=none; jqt '.jobs==[]' || return 1
    fq list --since=$((t1 + 1)); jqt '.jobs==[]' || return 1
    fq list --until=$((t0 - 1)); jqt '.jobs==[]' || return 1
    fq list --since="$newest" --until="$newest" --job="${J}BigJob"; jqt '(.jobs|length)==1' || return 1
    fq list --job="${J}FixableJob" --queue=reports --connection=redis --since="$t0" --until="$t1" --limit=2
    jqt '(.jobs|length)==2 and .next!=null' || return 1
    fq list --job="${J}FixableJob" --queue=reports --limit=2 --before="$(jq -r .next "$OUT")"
    jqt '(.jobs|length)==1 and .next==null'
  }
  check "$l-filters" "job (exact), queue, connection, since, until (inclusive), all together with paging" filters

  ids="$WORK/ids"; : >"$ids"
  fq list --limit=3; cursor=$(jq -r .next "$OUT"); jq -r '.jobs[].id' "$OUT" >>"$ids"
  fq forget "$(tail -1 "$ids")"
  check "$l-forget" "forget one id" jqt '.=={"v":1,"type":"result","action":"forget","done":1,"missing":[],"failed":[]}'
  fdispatch --connection redis --queue late --fixable-two 1; fwork redis late
  page=1
  while [ "$cursor" != null ] && [ $page -lt 10 ]; do
    fq list --limit=3 --before="$cursor"; cursor=$(jq -r .next "$OUT"); jq -r '.jobs[].id' "$OUT" >>"$ids"; page=$((page + 1))
  done
  check "$l-pages" "all 7 once over 3 pages, although a job was added and one deleted meanwhile" \
    is "$(grep -c . "$ids")/$(sort -u "$ids" | grep -c .)/$page" 7/7/3

  id=$(row FixableJobTwo)
  fq show "$id"
  check "$l-show" "message, no payload key, trace null" all_of ".job.id==\"$id\" and (.job|has(\"payload\")|not) and .job.trace==null" \
    ".job.message==\"ERRMSG-MARKER not fixed yet $MARKER\""
  fq show "$id" --payload
  check "$l-show-payload" "--payload prints the stored payload" jqt --arg m "$MARKER" '.job.payload|contains($m)'
  fq show "$(row BigJob)" --payload
  check "$l-show-big" "message <= 4096 and payload <= 65536 bytes, cut on a character" all_of \
    '(.job.message|utf8bytelength) as $n | $n<=4096 and $n>=4093' '(.job.payload|utf8bytelength) as $n | $n<=65536 and $n>=65533' \
    '(.job.message+.job.payload|contains("\ufffd")|not)'
  fq show no-such-id
  check "$l-show-missing" "unknown id: not found, exit 1" all_of "$RC==1" '.=={"v":1,"type":"error","error":"not found"}'

  fix
  fq retry "$id" no-such-id "$id"
  check "$l-retry" "one queued, unknown id in missing, a repeated id counts once, exit 0" all_of "$RC==0" \
    '.=={"v":1,"type":"result","action":"retry","done":1,"missing":["no-such-id"],"failed":[]}'
  check "$l-retry-queued" "it is on redis:late again, once" is "$(size redis:late)" 1
  fq show "$id"; check "$l-retry-gone" "its record is deleted" jqt '.error=="not found"'
  fwork redis late
  check "$l-retry-succeeds" "and it succeeds" is "$(ran FixableJobTwo)/$(fapp depfloy:queue-failed show "$id" | jq -r .error)" "1/not found"
  fq retry --job="${J}FixableJob"
  check "$l-retry-job" "retry --job takes exactly its three jobs, no more key" jqt '.done==3 and .missing==[] and .failed==[] and (has("more")|not)'
  fwork redis reports
  check "$l-retry-job-succeeds" "all three succeed" is "$(ran FixableJob)" 3
  fq forget --job="${J}BigJob" ; check "$l-forget-job" "forget --job" jqt '.action=="forget" and .done==1'
  fq forget no-such-id; check "$l-forget-missing" "unknown id in missing" jqt '.done==0 and .missing==["no-such-id"]'
  id=$(row FixableJobTwo)
  fapp queue:retry "$id" >"$WORK/qr.out" 2>&1
  check "$l-queue-retry" "queue:retry accepts the listed id" bash -c "grep -q 'retried' '$WORK/qr.out'"
  fwork redis reports; fapp queue:flush >/dev/null 2>&1
}

failed_core sqlite

# --- a retry that cannot be queued keeps the record
unfix; fdispatch --connection redis --queue kept --fixable 5; fwork redis kept
fq list; # shellcheck disable=SC2046
set -- $(jq -r '.jobs[].id' "$OUT")
sqlite3 "$DB" "update failed_jobs set connection='sync' where job_id='$1'; update failed_jobs set connection='gone' where job_id='$2';
  update failed_jobs set payload='not json' where job_id='$3'; update failed_jobs set payload=replace(payload,'\"version\":1','\"version\":99') where job_id='$4';"
kept() {
  fq retry "$1" "$2" "$3" "$4" "$5"
  all_of "$RC==0 and .done==1 and .missing==[]" "[.failed[].id]==[\"$1\",\"$2\",\"$3\",\"$4\"]" \
    '[.failed[0:3][].error]==["connection keeps no jobs","connection is not configured","payload cannot be read"]' \
    '.failed[3].error|startswith("retry failed: ")' || return 1
  fq list; jqt --arg id "$3" '(.jobs|length)==4 and (.jobs[]|select(.id==$id)|.job==null)'
}
check failed-kept "sync, undefined connection, unreadable payloads: each in failed, record kept, the good one queued" kept "$@"
fwork redis kept; fapp queue:flush >/dev/null 2>&1
fdispatch --connection redis --queue kept --fixable 1; fwork redis kept; kept_id=$(row FixableJob)
redis_down() {
  FENV=(TZ=Asia/Tokyo REDIS_URL=redis://127.0.0.1:1); fq retry "$kept_id"; FENV=(TZ=Asia/Tokyo)
  jqt '.done==0 and (.failed[0].error|test("^retry failed: [*A-Za-z./]+$"))' || return 1
  fq show "$kept_id"; jqt --arg i "$kept_id" '.job.id==$i'
}
check failed-kept-redis "Redis unreachable: type name only, record kept" redis_down

# --- arguments
bad_arguments() {
  local n; fq list; n=$(jq '.jobs|length' "$OUT"); [ "$n" -gt 0 ] || return 1
  while read -r line; do
    eval "set -- $line"
    fq "$@"
    [ "$RC" -eq 1 ] && [ "$(cat "$OUT")" = '{"v":1,"type":"error","error":"invalid arguments"}' ] || { echo "$line: rc=$RC $(cat "$OUT")"; return 1; }
  done <<ARGS

purge
list extra
list --limit=0
list --limit=201
list --limit=x
list --since=x
list --until=-5
list --before=garbage
list --before=cg
list --payload
show
show a b
show a --job=x
retry
forget
retry --job=
forget --job=
forget $kept_id --job=x
retry $kept_id --queue=default
forget ''
ARGS
  fq retry all; jqt '.done==0 and .missing==["all"]' || return 1
  fq forget all; jqt '.done==0 and .missing==["all"]' || return 1
  fq list --limit=200 --job= --queue= --connection= --before=; jqt "(.jobs|length)==$n"
}
check failed-args "21 wrong calls: JSON invalid arguments, exit 1; 'all' is an unknown id; nothing removed" bad_arguments
framework_refuses() { local a; for a in --nope --limit; do fq list $a; [ "$RC" -eq 2 ] && [ ! -s "$OUT" ] || { echo "$a rc=$RC"; return 1; }; done; }
check failed-args-framework "unknown option / option without a value: refused by the framework, exit 2, nothing on stdout" framework_refuses

# --- store down
down() {
  FENV=(TZ=Asia/Tokyo DB_QUEUE_FAILED_TABLE=missing_table); fq list; jqt '.supported==false and .reason=="store unavailable" and .jobs==[] and .next==null' || return 1
  head -c 8192 /dev/urandom >"$WORK/$MARKER.sqlite"; : >"$WORK/down.err"
  FENV=(TZ=Asia/Tokyo DATABASE_URL="sqlite:$WORK/$MARKER.sqlite"); fq list; jqt '.reason=="store unavailable"' || return 1; [ "$RC" -eq 0 ] || return 1
  cat "$ERR" "$OUT" >>"$WORK/down.err"
  local a; for a in "show x" "retry x" "forget x" "retry --job=x"; do
    # shellcheck disable=SC2086
    fq $a; cat "$ERR" "$OUT" >>"$WORK/down.err"
    [ "$RC" -eq 1 ] && jqt '.error=="store unavailable"' || return 1
  done
  ! grep -q "$MARKER" "$WORK/down.err"
}
check failed-down "missing table / corrupt database: store unavailable, exit codes, no path in the output" down
FENV=(TZ=Asia/Tokyo)

# --- bulk limit and size
unfix; fapp queue:flush >/dev/null 2>&1; fdispatch --connection redis --queue bulk --fixable 1; fwork redis bulk
multiply() { # <db> <copies> <extra payload bytes>
  sqlite3 "$1" "with recursive n(i) as (select 1 union all select i+1 from n where i<$2)
    insert into failed_jobs(job_id,connection,queue,payload,error,failed_at)
    select printf('00000000-0000-7000-8000-%012d',i), connection, queue,
      replace(substr(payload,1,length(payload)-1),(select job_id from failed_jobs order by id limit 1),printf('00000000-0000-7000-8000-%012d',i))||',\"pad\":\"'||hex(zeroblob($3/2))||'\"}', error, failed_at
    from n, (select * from failed_jobs order by id limit 1);"
}
bulk() {
  multiply "$DB" 1000 0
  fq retry --job="${J}FixableJob"; jqt '.done==1000 and .more==true and .failed==[]' || return 1
  is "$(size redis:bulk)" 1000 || return 1
  fq list; jqt '(.jobs|length)==1 and (.jobs[0].id|endswith("1000"))' || return 1
  fq retry --job="${J}FixableJob"; jqt '.done==1 and (has("more")|not)'
}
check failed-bulk "1,001 jobs: 1000 with more:true (oldest first), then 1 without" bulk
fapp queue:clear --queue bulk redis >/dev/null 2>&1
fdispatch --connection redis --queue bulk --fixable 1; fwork redis bulk
cp "$DB" "$WORK/big.sqlite"; [ -f "$DB-wal" ] && sqlite3 "$DB" ".backup '$WORK/big.sqlite'"
multiply "$WORK/big.sqlite" 20000 20000
large() {
  FENV=(TZ=Asia/Tokyo DATABASE_URL="sqlite:$WORK/big.sqlite")
  peak() { # <args...>: runs the command, peak resident MB in $PEAK
    PEAK=$(cd "$APP" && env "${FENV[@]}" python3 -c 'import resource,subprocess,sys
r=subprocess.run(sys.argv[2:],stdout=open(sys.argv[1],"wb"))
m=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(m//(1048576 if sys.platform=="darwin" else 1024))' "$OUT" ./app depfloy:queue-failed "$@")
    cat "$OUT" >>"$F_ALL"; echo "$* : peak ${PEAK} MB"; [ "$PEAK" -lt 150 ]
  }
  peak list --limit=200 && jqt '(.jobs|length)==200 and .next!=null' || return 1
  peak list --limit=200 --job=nothing && jqt '.jobs==[]' || return 1
  peak forget --job="${J}FixableJob" && jqt '.done==1000 and .more==true'
}
check failed-large "20,000 rows, $(du -m "$WORK/big.sqlite" | cut -f1) MB: list, filter without match, bulk forget under 150 MB" large
rm -f "$WORK"/big.sqlite*; FENV=(TZ=Asia/Tokyo); fapp queue:flush >/dev/null 2>&1

# --- failed jobs not kept
discard() {
  FENV=(TZ=Asia/Tokyo E2E_DISCARD=1)
  fq list; jqt '.=={"v":1,"type":"failed_jobs","supported":false,"reason":"not kept","jobs":[],"next":null}' || return 1; [ "$RC" -eq 0 ] || return 1
  fq show x; jqt '.error=="not found"' || return 1
  fq retry x; jqt '.done==0 and .missing==["x"]' || return 1
  fq forget --job=x; jqt '.done==0 and .missing==[] and .failed==[]'
}
check failed-discard "app with Queue.Failed.Discard: not kept; ids are missing" discard
FENV=(TZ=Asia/Tokyo)

# --- other databases
for engine in ${DATABASES-pgsql mysql}; do
  if [ -n "${EXTERNAL_REDIS:-}" ]; then skip "$engine" "no docker inside the container"; continue; fi
  port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
  if [ "$engine" = pgsql ]; then
    cid=$(docker run -d --name "dq-failed-go-pgsql-$STAMP-$$" -p "127.0.0.1:$port:5432" -e POSTGRES_PASSWORD=e2e -e POSTGRES_DB=e2e "${POSTGRES_IMAGE:-postgres:16}")
    url="postgres://postgres:e2e@127.0.0.1:$port/e2e?sslmode=disable"
  else
    cid=$(docker run -d --name "dq-failed-go-mysql-$STAMP-$$" -p "127.0.0.1:$port:3306" -e MYSQL_ROOT_PASSWORD=e2e -e MYSQL_DATABASE=e2e "${MYSQL_IMAGE:-mysql:8.4}")
    url="mysql://root:e2e@127.0.0.1:$port/e2e"
  fi
  DB_CIDS+=("$cid"); FENV=(TZ=Asia/Tokyo DATABASE_URL="$url"); up=1
  for _ in $(seq 1 90); do fapp migrate --force >"$RESULTS/migrate-$engine.log" 2>&1 && { up=0; break; }; sleep 1; done
  check "$engine-up" "container migrated" test $up -eq 0
  [ $up -eq 0 ] && failed_core "$engine"
  docker rm -f "$cid" >/dev/null
done
FENV=(TZ=Asia/Tokyo); unfix

check failed-schema "$(grep -c . "$F_ALL") lines validate against failed-v1.schema.json" "$TOOLS/check" schema -schema "$FAILED_SCHEMA" "$F_ALL"
check failed-leak "$(grep -c . "$F_LIST") list lines: no payload marker, no error text" \
  bash -c "[ -s '$F_LIST' ] && ! grep -qE '$MARKER|ERRMSG-MARKER|\"data\"' '$F_LIST'"
