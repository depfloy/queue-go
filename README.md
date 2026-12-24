# depfloy-queue-go

A Laravel Go package that lets Depfloy see the queues of your application: how many jobs are
waiting, and how each job attempt ended.

Requires `go.laravel.com` v0.2.0 or later (the version it is tested with) and Go 1.27. Build the app
with Go 1.27.4 or later: in Go 1.27.0 a database query can wait forever (`database/sql`), in the
queue worker as well as in the commands below. A `toolchain go1.27.4` line in the app's `go.mod`
selects it.

## Install

```shell
go get github.com/depfloy/queue-go
```

Add the package in `bootstrap/app.go`:

```go
import depfloyqueue "github.com/depfloy/queue-go"

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{depfloyqueue.New()},
		// ...
	}
}
```

Rebuild and deploy. `./app depfloy:queue-stats --once` should print one JSON line.

## What it adds

`depfloy:queue-stats` prints the size of your queues as one JSON line (`--once`) or one line every
N seconds (`--interval=N`). It watches the default connection's default queue, plus any queue in
`DEPFLOY_QUEUE_WATCH` or `--queues` (`conn:queue,conn:queue`; a bare `emails` means the default
connection). Per queue it reports pending, delayed and reserved counts and the age of the oldest
pending job. Drivers that cannot count (`sync`, `null`, `discard`, `cloud`, custom drivers) are
reported as unsupported, with a fixed short reason; the driver's error text goes to stderr only.
Names are cut to the protocol's limits: connection 64 characters, driver 32, queue and job 255,
version strings 64 (wire protocol v1, revision 3). The JSON Schema in `protocol/` is a copy of the
canonical one in `depfloy-queue-php`.

When `DEPFLOY_QUEUE_SOCKET` is set, the worker sends one datagram to that unix socket after every
job attempt. When it is not set, nothing is sent and nothing is registered.

## The failed jobs command

```shell
./app depfloy:queue-failed list --limit=50 --job=app/jobs.SendInvoice --since=1764950400
./app depfloy:queue-failed show <id> [--payload]
./app depfloy:queue-failed retry <id> <id>
./app depfloy:queue-failed forget --job=app/jobs.SendInvoice
```

It runs only when someone calls it, and prints one JSON line
(`protocol/failed-v1.schema.json`).

- `list` is newest first and takes `--limit` (1-200, default 50), `--before` (the `next` value of
  the previous page), `--job`, `--queue`, `--connection`, `--since` and `--until` (unix seconds,
  inclusive). It never prints the error text or the payload.
- `show` adds the error text as `message` (up to 4 KB). The payload (up to 64 KB) comes only with
  `--payload`.
- `exception` and `trace` are always `null`: Laravel Go stores only the error's text with a failed
  job, not its type or a stack trace.
- `retry` calls the framework's `Queue.Retry`, as `queue:retry` does: the job goes to its own
  connection and queue, then the record is deleted. A job that cannot be queued keeps its record
  and is reported in `failed`. Connections that hold no jobs (`sync`, `null`, `discard`) are refused.
- `--job` with `retry` or `forget` handles up to 1000 jobs per call, oldest first; `"more": true`
  means some are left.
- Ids that do not exist are returned in `missing`. Wrong arguments, an unknown id in `show` and an
  unreachable database print `{"type":"error"}` and exit with 1. An option the command does not
  have, or an option without its value, is refused by the framework itself: a message on stderr
  and exit status 2.

When the application discards failed jobs or has no database, `list` answers
`"supported": false`.

## What is sent

Per finished job attempt: connection, queue, job name, outcome (`succeeded`, `failed`,
`released`, `discarded`), attempt number, duration in milliseconds, process id, and on a
permanent failure the error's type name (such as `*app/jobs.ChargeError`).

## What is never sent

Job payloads, job fields or arguments, and error messages. The error is reduced to its type
name. This is about snapshots and datagrams; `depfloy:queue-failed show` prints one job's error
text, and its payload with `--payload`, to whoever runs it.

## Behaviour when Depfloy is not listening

Sending never waits and never fails a job. A missing socket, a refused send or a full buffer
drops the datagram.

On macOS a unix datagram is limited to 2048 bytes (`net.local.dgram.maxdgram`); job datagrams are
normally a few hundred bytes. Windows builds compile but send nothing.

## Tests

`test/e2e/run.sh` builds a real Laravel Go application with this package and runs it against
sqlite, a Redis container, and PostgreSQL and MySQL containers for the failed jobs command; `test/e2e/linux.sh` runs the same test inside a Linux container.
`test/e2e/FAILURE-MODES.md` lists what each check covers.

## License

MIT
