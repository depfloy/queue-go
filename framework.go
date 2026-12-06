package depfloyqueue

// Every name this module takes from go.laravel.com is in this file. The framework is pre-1.0;
// when it changes, this is the file to edit. Tested against go.laravel.com v0.2.0.

import (
	"context"
	"flag"
	"os"
	"runtime/debug"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/queue"
)

const frameworkModule = "go.laravel.com"

// approximateDrivers are the framework's drivers whose counts are estimates.
var approximateDrivers = map[string]bool{"sqs": true}

// uncountableDrivers keep no countable queue: always supported:false (revision 3 item 7),
// whatever their size query says (a zero would read as "empty").
var uncountableDrivers = map[string]bool{"sync": true, "null": true, "discard": true, "cloud": true}

// Package is the Laravel package. Install it with laravel.Options.Packages.
type Package struct{}

// New returns the package for laravel.Options.Packages:
//
//	Packages: []laravel.Package{depfloyqueue.New()},
func New() *Package { return &Package{} }

var _ laravel.Package = (*Package)(nil)

// Register adds the stats command and, when DEPFLOY_QUEUE_SOCKET is set, the job listeners.
// Settings are read from app.Env(), which includes .env (the process environment only gets
// .env later, in App.Run).
func (*Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	drivers := map[string]string{}
	if cfg := app.Config(); cfg != nil {
		for name, conn := range cfg.Queue.Connections {
			drivers[name] = conn.Driver
		}
	}
	app.Commands(&statsCommand{watch: env.String(EnvWatch, ""), drivers: drivers})

	if path := env.String(EnvSocket, ""); path != "" {
		l := &listener{sender: newSender(path), pid: os.Getpid()}
		app.Listeners(laravel.ListenAtDispatch(l.onFailed), laravel.ListenAtDispatch(l.onProcessed))
	}

	return nil
}

// frameworkVersion reads the go.laravel.com module version from the binary's build info,
// because laravel.Version is "0.1.0" in every tag up to v0.2.0. The constant is the fallback.
func frameworkVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path != frameworkModule {
				continue
			}
			version := dep.Version
			if dep.Replace != nil && dep.Replace.Version != "" {
				version = dep.Replace.Version
			}
			if version != "" && version != "(devel)" {
				return strings.TrimPrefix(version, "v")
			}
		}
	}

	return laravel.Version
}

// ---- depfloy:queue-stats --------------------------------------------------------------------

type statsCommand struct {
	watch   string
	drivers map[string]string

	once     bool
	interval int
	queues   string
}

func (*statsCommand) Name() string { return CommandName }

func (*statsCommand) Description() string {
	return "Print queue sizes for Depfloy as JSON lines"
}

// LongRunning keeps the framework from opening one trace span for the life of --interval.
func (*statsCommand) LongRunning() bool { return true }

func (c *statsCommand) Flags(flags *flag.FlagSet) {
	flags.BoolVar(&c.once, "once", false, "Print one line and exit")
	flags.IntVar(&c.interval, "interval", 0, "Print one line every `seconds` until stopped")
	flags.StringVar(&c.queues, "queues", "", "Extra `queues` to watch, as conn:queue,conn:queue")
}

// Run writes to os.Stdout directly: the console's Stdout is io.Discard under --quiet.
// SIGINT/SIGTERM cancel ctx; returning nil then exits 0.
func (c *statsCommand) Run(ctx context.Context, _ *console.Console) error {
	b := queueBackend{q: queue.From(ctx), drivers: c.drivers}
	refs := resolveWatch(b, parseWatch(c.watch), parseWatch(c.queues))
	interval := time.Duration(c.interval) * time.Second
	if c.once {
		interval = 0
	}

	return runStats(ctx, b, os.Stdout, refs, interval, frameworkVersion())
}

// queueBackend adapts *queue.Queue to the backend the snapshot code uses.
type queueBackend struct {
	q       *queue.Queue
	drivers map[string]string
}

func (b queueBackend) DefaultConnection() string { return b.q.DefaultConnection() }

func (b queueBackend) QueueOf(connection string) (string, bool) { return b.q.QueueOf(connection) }

func (b queueBackend) DriverOf(connection string) string {
	if d, ok := b.drivers[connection]; ok && d != "" {
		return d
	}
	if _, ok := b.q.QueueOf(connection); ok {
		// Added through Options.QueueConnections or a package, so not in config.
		return driverCustom
	}

	return driverUnknown
}

func (b queueBackend) Sizes(ctx context.Context, connection, name string) (sizes, bool, error) {
	s, ok, err := b.q.Sizes(ctx, connection, name)

	return sizes{Pending: s.Pending, Delayed: s.Delayed, Reserved: s.Reserved, OldestPending: s.OldestPending}, ok, err
}

// ---- job events -----------------------------------------------------------------------------

// outcomes maps the framework's outcomes to the protocol's. An outcome missing here (added by
// a newer framework) is not sent.
var outcomes = map[queue.Outcome]string{
	queue.Succeeded:     outcomeSucceeded,
	queue.Failed:        outcomeFailed,
	queue.Released:      outcomeReleased,
	queue.Retrying:      outcomeReleased,
	queue.Deleted:       outcomeDiscarded,
	queue.Debounced:     outcomeDiscarded,
	queue.MissingModels: outcomeDiscarded,
}

type listener struct {
	sender *sender
	pid    int
	stash  exceptionStash
}

func keyOf(job queue.JobInfo) attemptKey {
	return attemptKey{id: string(job.ID), attempt: job.Attempt}
}

// onFailed runs before the JobProcessed{Outcome: Failed} of the same attempt and keeps only the
// error's type name for it.
func (l *listener) onFailed(_ context.Context, e queue.JobFailed) error {
	defer func() { _ = recover() }()
	l.stash.put(keyOf(e.Job), errorTypeName(e.Err))

	return nil
}

// onProcessed sends one datagram per finished attempt. It always returns nil and never panics,
// so it cannot fail or delay the job.
func (l *listener) onProcessed(_ context.Context, e queue.JobProcessed) error {
	defer func() { _ = recover() }()
	exception := l.stash.take(keyOf(e.Job))
	outcome, known := outcomes[e.Outcome]
	if !known {
		return nil
	}
	if outcome != outcomeFailed {
		exception = ""
	}
	datagram, ok := encodeEvent(attemptInfo{
		Connection: e.Job.Connection, Queue: e.Job.Queue, Job: e.Job.Name,
		Outcome: outcome, Attempt: e.Job.Attempt, Duration: e.Duration, Exception: exception,
	}, time.Now(), l.pid)
	if ok {
		l.sender.send(datagram)
	}

	return nil
}
