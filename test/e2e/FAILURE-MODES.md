# Failure modes — github.com/depfloy/queue-go

Written before `run.sh` and before the code. Every row names how the module can go wrong and the
E2E check (`run.sh`, check id in brackets) that would catch it. Rows marked **not covered** are
known gaps; they are listed so nobody mistakes silence for a pass.

Contract: `.context/queues-wire-protocol.md` §1 (snapshot) and §2 (job datagram), schema
`protocol/v1.schema.json` (copied read-only from `depfloy-queue-php/protocol/v1.schema.json`).

## A. Integration with the framework (go.laravel.com, pre-1.0)

| # | Failure | Check |
|---|---|---|
| A1 | The module does not compile against the pinned framework version (API renamed, moved, changed signature). | [build] the real app is built with the module through a `replace`; build failure fails the run. |
| A2 | The framework needs a newer Go than the one installed; build silently uses a different toolchain. | [build] `go version` actually used is written to the result log. |
| A3 | Registration takes more than the one `Packages` line (e.g. the command is not found, listeners not called). | [build] the only change to the scaffolded `bootstrap/app.go` besides the DB driver is the `Packages` line; [snap-db] runs the command; [ev-db-c1] receives events. |
| A4 | An app command with the same name shadows ours, or ours shadows a framework command. | not covered (app wins by framework design; name is namespaced `depfloy:`). |
| A5 | `queue.From(ctx)` / config lookup panics inside the command's ctx (no app scope). | [snap-db] command exits 0 and prints a line. |
| A6 | `framework_version` is wrong (`laravel.Version` constant lags the module tag). | [snap-default] asserts `framework_version` equals the version in the app's `go.mod`. |
| A7 | Our listener is skipped because an earlier listener on the same event errors. | not covered (packages register before the app, so ours runs first; noted, not tested). |
| A8 | Events are dispatched inside a DB transaction and a normal listener is deferred to commit, delaying or losing the datagram. | design: listeners are registered with `ListenAtDispatch`; [ev-*] counts would show losses. |
| A9 | Framework adds a new `Outcome` value; mapping panics (array index) or emits an unknown outcome string. | design: an unknown outcome is not sent (no guessing, no panic), so the receiver never sees a value outside the enum. Not exercisable without a new framework. |

## B. Snapshot command (§1)

| # | Failure | Check |
|---|---|---|
| B1 | Counts wrong: delayed counted as pending, reserved included in pending. | [snap-db] N immediate + M delayed dispatched → `pending=N, delayed=M, reserved=0`; [snap-redis] same on Redis. |
| B2 | `oldest_pending_age_ms` missing, negative, or off by timezone (sqlite `created_at` stored local vs UTC; host is not UTC). | [snap-db], [snap-redis] lower bound = sleep after dispatch, upper bound = wall time since first dispatch + 2 s slack. |
| B3 | `oldest_pending_age_ms` present on an empty queue. | [snap-empty] empty queue → `null` or absent. |
| B4 | Default watch list wrong (probes every configured connection, or misses the default one). | [snap-default] without flags/env exactly one row: default connection + its default queue. |
| B5 | `--queues` / `DEPFLOY_QUEUE_WATCH` parsing: `emails` without connection, `conn:` with empty queue, duplicates, whitespace. | [snap-watch] env + flag combined, duplicates collapse to one row each, `emails` resolves to the default connection. |
| B6 | Driver without a depth query (`sync`) kills the command or emits counts. | [snap-watch] `sync:default` row is `supported:false` with a reason, no counts. |
| B7 | Unknown connection kills the command. | [snap-watch] `nope:default` row is `supported:false`, command exits 0, other rows intact. |
| B8 | Backend down (Redis stopped) hangs the command or kills it. | [snap-dead] Redis container stopped → `redis` row `supported:false`, command exits 0 within a time bound. |
| B9 | `--interval` does not repeat, or exits non-zero (130) on SIGTERM/SIGINT. | [snap-interval-term], [snap-interval-int] ≥2 lines, exit 0. |
| B10 | Non-protocol bytes on stdout (banner, logs, partial line). | [snap-*] every stdout line parses as a JSON snapshot object (LOG_CHANNEL=stderr). |
| B11 | A line is split across writes so a reader sees half a line when the process is killed. | design: one `Write` per line. Not observable reliably; not covered. |
| B12 | `approximate` missing on SQS / present on others. | [snap-db] `approximate` absent for database/redis. SQS **not covered** (no SQS in E2E). `cloud` is `supported:false` by driver name (revision 3 item 7), not run. |
| B13 | Driver error text in `reason` leaks hosts/credentials or exceeds 255 chars. | [snap-dead-reason] `reason` carries the error's type name only, the message goes to stderr; [schema]. |
| B14 | Schema violation (extra field, wrong type, missing required). | [schema] every stdout line and every received datagram (incl. the full-buffer run) validated against `v1.schema.json`. |

## C. Job datagrams (§2)

| # | Failure | Check |
|---|---|---|
| C0 | `DEPFLOY_QUEUE_SOCKET` only in `.env` (not the process env) is ignored, or only in the process env is ignored. | [ev-db-c1] socket set in `.env` only; [ev-redis-c4] process env only. |
| C1 | No datagram per finished attempt, or more than one (duplicate listener registration, both `JobFailed` and `JobProcessed` sent). | [ev-db-c1], [ev-redis-c4] exact multiset of (job, attempt, outcome) equals the ledger the test derives from the dispatched jobs. |
| C2 | Outcome mapping wrong: Retrying sent as `failed`, Failed sent as `released`, self-release not `released`, Delete not `discarded`. | [ev-*] Flaky job (fails twice, succeeds third), Doomed job (fails every try), Releaser (releases itself once), Deleter (returns `queue.Delete()`). |
| C3 | `attempt` 0-based or constant. | [ev-*] Flaky job yields attempts 1,2 (`released`) and 3 (`succeeded`). |
| C4 | `exception` carries the error *message*, or `fmt`'s wrapper type (`*fmt.wrapError`) instead of the job's error type. | [ev-*] Doomed job returns `fmt.Errorf("...: %w", &DoomedError{...})`; final `failed` datagram has `exception == "*app/jobs.DoomedError"`; message marker absent. |
| C5 | Exception from attempt N attached to the wrong job/attempt under concurrency (stash keyed wrongly). | [ev-redis-c4] only `failed` Doomed datagrams carry an exception; every other datagram has none/null. |
| C6 | Payload/arguments/error message leak (`data`, `payload`, field values, message text). | [ev-*] marker strings put in job fields and error messages never appear in any raw datagram; keys ⊆ allowed set. |
| C7 | `wait_ms` / `memory_peak_bytes` present (Go must omit). | [ev-*] key-allowlist check + schema. |
| C8 | `duration_ms` not the attempt's wall time. | [ev-*] Ok job sleeps S ms → `duration_ms >= S` and < S + 5 s. |
| C9 | `pid` not the worker's pid. | [ev-*] equals the pid of the `queue:work` process the script started. |
| C10 | Lost or duplicated events under `--concurrency=4` (incl. darwin: a non-blocking `sendto` on a socket another thread is sending on returns EAGAIN). | [ev-redis-c4] exact multiset comparison; receiver raises `SO_RCVBUF` and drains continuously (macOS `net.local.dgram.recvspace` is 4096). |
| C11 | Data race in the sender (shared buffer, unsynchronised stash). | [race] the app is built with `-race`, run with `GORACE=halt_on_error=1` at `--concurrency=4`; exit 0 and no `DATA RACE` in stderr. |
| C12 | A lock held across the socket write serialises workers. | design: no lock around `sendto`; the stash lock covers only map access. Not separately measured. |
| C13 | Datagram larger than the limit, or names over the revision 3 limits (connection 64, driver 32, queue/job/exception 255, versions 64). | design: truncation by code points; [schema] enforces the limits. Long names **not exercised** by a job. |
| C14 | Concurrency is not actually concurrent in the test, so C10/C11 pass vacuously. | [ev-redis-c4-concurrent] wall time of the run < 60 % of the serial sum of job sleeps. |

## D. Never delay, fail, or panic a job

| # | Failure | Check |
|---|---|---|
| D1 | `DEPFLOY_QUEUE_SOCKET` unset: the layer still sends, logs per job, or errors. | [env-unset] receiver bound at a path, env unset → 0 datagrams, all jobs done, stderr has no depfloy lines. |
| D2 | Socket path does not exist: send errors surface, job fails, worker logs per job. | [sock-missing] all jobs done, none failed, exit 0. |
| D3 | Path exists but is not a socket (regular file) → ECONNREFUSED/ENOTSOCK. | [sock-file] same assertions as D2. |
| D4 | Path longer than `sun_path` → EINVAL / panic. | [sock-long] same assertions as D2. |
| D5 | Receiver bound but not reading; buffer full → `sendto` blocks the job goroutine. | [sock-full] receiver never reads, small buffer, more datagrams than fit (≥ 300 jobs); run finishes within a bound relative to the no-socket baseline, no failed jobs. |
| D6 | Manager restarts and recreates the socket; a connected socket would go stale. | design: unconnected `sendto` per event resolves the path each time. **Not covered** by E2E. |
| D7 | Sender panics (nil, closed fd). | design: recover in listener; any panic would surface as failed jobs in D2–D5. |
| D8 | Worker exit loses the tail because sends were queued to a goroutine. | design: send is inline; [ev-*] exact counts include the last jobs before `--stop-when-empty` exits. |

## E. Platform / environment

| # | Failure | Check |
|---|---|---|
| E1 | Behaviour differs on Linux (EAGAIN vs ENOBUFS when full, socket locking). | `linux.sh` runs the same `run.sh` in `golang:1.27-bookworm` next to a Redis container (all checks except [snap-dead]). |
| E2 | macOS `net.local.dgram.maxdgram=2048` drops datagrams > 2048 bytes even though the contract allows 4096. | **not covered**; normal datagrams are ~400 bytes. Noted in README. |
| E3 | Non-unix build (Windows) fails to compile. | design: `//go:build unix` sender + no-op stub; [build-xplat] builds the module for linux and windows and runs `go vet`. |
| E4 | E2E leaves containers, temp dirs or sockets behind, or touches someone else's. | design: the exit trap removes only the container ID / network it created and its own temp dir. Not asserted by the script; checked by hand after the runs (no `dqgo` containers, networks or temp dirs left). |
| E5 | Go 1.27.0: a query hangs forever in `database/sql` (`closingMutex.Lock` sleeps after a lost compare-and-swap). Seen in the framework's worker without this module (6 of 50 runs of 300 jobs) and in `forget --job`; 0 of 50 with Go 1.27.4. | run.sh builds with `GOTOOLCHAIN=go1.27.4`; README names the version. |

## F. Failed jobs command (`depfloy:queue-failed`)

Laravel Go stores one text per failed job, `err.Error()`. There is no type name and no stack trace
in the table, so `exception` and `trace` are always `null` and the text is `message`.

| # | Failure | Check |
|---|---|---|
| F1 | The error text or the payload leaks into `list`, for example by filling `exception` from the text. | [failed-leak] payload and message markers are in every failed job and in no `list` line; [failed-schema] forbids extra keys. |
| F2 | Paging skips or repeats a job when rows are added or removed between pages. | [*-pages] a new failure and a delete (of the cursor's own job) between two pages; ids unique, `next:null` at the end. |
| F3 | A filter is ignored, applied after paging, or `--job` matches a prefix or text inside the job's data. | [*-filters] every filter alone and all together; a prefix; the marker stored in the payload. |
| F4 | `list` reads every payload; a large table exhausts memory. | [failed-large] 20,000 rows with 20 KB payloads with peak RSS < 150 MB. |
| F5 | `failed_at` / `--since` / `--until` shifted by a timezone, or the boundaries exclusive. | [*-list], [*-filters] process runs with `TZ=Asia/Tokyo`; window and boundary checks. |
| F6 | `id` is the row number, which `queue:retry` does not accept. | [*-queue-retry] an id from `list` is given to `queue:retry`. |
| F7 | `show` prints the payload without `--payload`; long values cut inside a character. | [*-show], [*-show-big] |
| F8 | Retry deletes the record although the push failed. | [failed-kept] Redis unreachable, undefined connection, unreadable payload: in `failed`, record kept. |
| F9 | Retry on `sync` runs the job inside this command, on `discard`/`null` drops it; the record is deleted either way. | [failed-kept] refused, record kept. |
| F10 | Retry goes to the default connection or queue, or the same id twice queues it twice. | [*-retry] job of `redis:reports` while the default is `database`; `retry <id> <id>` gives one queued job, which then succeeds. |
| F11 | Unknown ids reported as done. | [*-retry], [*-forget] in `missing`. |
| F12 | Bulk is unbounded, or retries a job that failed again during the bulk. | [failed-bulk] 1,001 rows: `done:1000, more:true`, then `done:1`. Ids are read first, oldest first. |
| F13 | No target, `--job=` or `all` acts on everything. | [failed-args] errors or `missing`; row count unchanged. |
| F14 | Bad arguments answered with text and exit 2 by the framework's parser. | [failed-args] JSON for everything the command can see. An option it does not have, and an option without a value, are refused by the framework before the command runs: **not JSON**, exit 2 ([failed-args-framework] pins this). |
| F15 | Failed jobs are not kept (`Discard`, or no database): panic on the nil store, or "empty". | [failed-discard] an app built with `Discard: true`: `supported:false`, `not kept`. |
| F16 | Store down: driver text with host or path reaches the output, or an empty list. | [failed-down] missing table and a corrupt database at a path holding a marker: `store unavailable`; marker on neither stream. |
| F17 | SQL differs per database (`instr` / `strpos`, casts, timestamps). | [pgsql-*], [mysql-*] the same checks on PostgreSQL and MySQL containers. MariaDB **not covered**. |
| F18 | A job that fails again before its old record is deleted loses the new record. | **not covered**: `Queue.Retry` pushes and then deletes by job id, as `queue:retry` does. |

## Found by the E2E while building (both fixed)

1. **Data race in the sender** ([race], run `20261205T163424Z`): one `*syscall.SockaddrUnix` was
   shared between goroutines; `syscall.Sendto` writes into its internal buffer. Fix: a new
   sockaddr per send.
2. **Events dropped at `--concurrency=4` on darwin** ([ev-redis-c4], run `20261205T163601Z`:
   38 of 40 OkJob events): concurrent non-blocking `sendto` on one shared fd returns EAGAIN while
   another thread holds the socket's send lock. Fix: a small pool of sockets, one per concurrent
   send (max 32 idle). Reproduced outside the app: 4 goroutines on one fd lost ~30 % of 1000
   datagrams; one fd each lost none.
