# depfloy-queue-go

A Laravel Go package that lets Depfloy see the queues of your application: how many jobs are
waiting, and how each job attempt ended.

Requires `go.laravel.com` v0.2.0 or later (the version it is tested with) and Go 1.27.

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

## What is sent

Per finished job attempt: connection, queue, job name, outcome (`succeeded`, `failed`,
`released`, `discarded`), attempt number, duration in milliseconds, process id, and on a
permanent failure the error's type name (such as `*app/jobs.ChargeError`).

## What is never sent

Job payloads, job fields or arguments, and error messages. The error is reduced to its type
name.

## Behaviour when Depfloy is not listening

Sending never waits and never fails a job. A missing socket, a refused send or a full buffer
drops the datagram.

On macOS a unix datagram is limited to 2048 bytes (`net.local.dgram.maxdgram`); job datagrams are
normally a few hundred bytes. Windows builds compile but send nothing.

## Tests

`test/e2e/run.sh` builds a real Laravel Go application with this package and runs it against
sqlite and a Redis container; `test/e2e/linux.sh` runs the same test inside a Linux container.
`test/e2e/FAILURE-MODES.md` lists what each check covers.

## License

MIT
