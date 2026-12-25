package depfloyqueue

// Every name this module takes from go.laravel.com is in this file. The framework is pre-1.0;
// when it changes, this is the file to edit. Tested against go.laravel.com v0.2.0.

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"regexp"
	"runtime/debug"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/db"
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

// Register adds the two commands and, when DEPFLOY_QUEUE_SOCKET is set, the job listeners.
// Settings are read from app.Env(), which includes .env (the process environment only gets
// .env later, in App.Run).
func (*Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	drivers := map[string]string{}
	failed := &failedCommand{drivers: drivers}
	if cfg := app.Config(); cfg != nil {
		failed.table, failed.connection = cfg.Queue.Failed.Table, cfg.Queue.Failed.Connection
		for name, conn := range cfg.Queue.Connections {
			drivers[name] = conn.Driver
		}
	}
	app.Commands(&statsCommand{watch: env.String(EnvWatch, ""), drivers: drivers}, failed)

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

// ---- depfloy:queue-failed -------------------------------------------------------------------

type failedCommand struct {
	table, connection string
	drivers           map[string]string

	given map[string]string
}

func (*failedCommand) Name() string { return FailedCommandName }

func (*failedCommand) Description() string {
	return "List, show, retry or forget failed jobs for Depfloy, as JSON"
}

// Arguments are all optional here so that a missing one is answered with JSON too.
func (*failedCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{
		{Name: "ACTION", Description: "list, show, retry or forget"},
		{Name: "ID", Description: "Failed job IDs for show, retry and forget", Many: true},
	}
}

// Flags takes every value as text; failed.go checks them, so a bad value is answered with JSON.
func (c *failedCommand) Flags(flags *flag.FlagSet) {
	c.given = map[string]string{}
	given := c.given
	for _, option := range []struct{ name, usage string }{
		{"limit", "list: `jobs` per page, 1-200 (default 50)"},
		{"before", "list: the next `cursor` of the previous page"},
		{"job", "list, retry, forget: only jobs with exactly this `name`"},
		{"queue", "list: only this `queue`"},
		{"connection", "list: only this `connection`"},
		{"since", "list: failed at or after this unix `time`"},
		{"until", "list: failed at or before this unix `time`"},
	} {
		flags.Func(option.name, option.usage, func(value string) error {
			given[option.name] = value

			return nil
		})
	}
	flags.BoolFunc("payload", "show: include the job payload", func(value string) error {
		given["payload"] = value

		return nil
	})
}

// Run writes to os.Stdout directly, as the stats command does.
func (c *failedCommand) Run(ctx context.Context, line *console.Console) error {
	store := frameworkFailedStore{q: queue.From(ctx), table: c.table, connection: c.connection, drivers: c.drivers}
	if !runFailed(ctx, store, failedInput{Args: line.Args, Options: c.given}, os.Stdout) {
		return console.Exit(1)
	}

	return nil
}

// frameworkFailedStore reads the failed jobs table. queue.FailedJobs finds, retries and forgets
// by id, but its only listing loads every payload, so lists query the table directly.
type frameworkFailedStore struct {
	q                 *queue.Queue
	table, connection string
	drivers           map[string]string
}

// Kept is false with config.Queue.Failed.Discard and in an application without a database.
func (s frameworkFailedStore) Kept() bool { return s.q.Failed() != nil }

// failedHead covers the start of a payload: {"version":1,"id":"<uuid>","job":"<name>", …
const failedHead = 1024

var failedHeadJob = regexp.MustCompile(`^\{"version":\d+,"id":"[^"]*","job":("(?:[^"\\]|\\.)*")`)

func (s frameworkFailedStore) Scan(ctx context.Context, f failedFilter, before int64, desc bool, limit int) ([]failedRow, error) {
	if s.connection != "" {
		ctx = db.Connection(ctx, s.connection)
	}
	conn := db.From(ctx).Writer()
	head, contains := "substr(payload, 1, ?)", "instr(payload, ?) > 0"
	if conn.Dialect() == db.Postgres {
		head, contains = "substr(payload::text, 1, ?)", "strpos(payload::text, ?) > 0"
	}
	q := db.Table(s.table).On(conn).Select("id", "job_id", "connection", "queue", "failed_at").
		SelectRaw(head+" as payload_head", failedHead).Limit(limit)
	if desc {
		q = q.OrderByDesc("id")
	} else {
		q = q.OrderBy("id")
	}
	switch {
	case before > 0 && desc:
		q = q.Where("id", "<", before)
	case before > 0:
		q = q.Where("id", ">", before)
	}
	if f.Queue != "" {
		q = q.Where("queue", "=", f.Queue)
	}
	if f.Connection != "" {
		q = q.Where("connection", "=", f.Connection)
	}
	if !f.Since.IsZero() {
		q = q.Where("failed_at", ">=", f.Since)
	}
	if !f.Until.IsZero() {
		// failed_at can hold fractions of the last second.
		q = q.Where("failed_at", "<", f.Until.Add(time.Second))
	}
	if f.Job != "" {
		// Without the closing quote, because a listed name may be a cut one.
		q = q.WhereRaw(contains, strings.TrimSuffix(jsonText(f.Job), `"`))
	}
	rows, err := q.Get[struct {
		ID                       int64
		JobID, Connection, Queue string
		FailedAt                 time.Time
		PayloadHead              string
	}](ctx)
	if err != nil {
		return nil, err
	}
	out := make([]failedRow, 0, len(rows))
	for _, r := range rows {
		row := failedRow{RowID: r.ID, ID: r.JobID, Connection: r.Connection, Queue: r.Queue, FailedAt: r.FailedAt}
		if m := failedHeadJob.FindStringSubmatch(r.PayloadHead); m != nil && json.Unmarshal([]byte(m[1]), &row.Job) == nil {
			out = append(out, row)
			continue
		}
		// Another key order (a payload written by something else): read this one payload.
		payload := r.PayloadHead
		if len(payload) >= failedHead {
			if payload, err = db.Table(s.table).On(conn).Where("id", "=", r.ID).Value[string](ctx, "payload"); err != nil {
				return nil, err
			}
		}
		row.Job = payloadJob(payload)
		out = append(out, row)
	}

	return out, nil
}

func (s frameworkFailedStore) find(ctx context.Context, id string) (queue.FailedJob, bool, error) {
	job, found, err := s.q.Failed().Find(ctx, queue.JobID(id))
	// Some databases compare text without case or trailing spaces.
	return job, found && string(job.ID) == id, err
}

func (s frameworkFailedStore) Find(ctx context.Context, id string) (failedRecord, bool, error) {
	job, found, err := s.find(ctx, id)

	return failedRecord{
		ID: string(job.ID), Connection: job.Connection, Queue: job.Queue,
		Payload: string(job.Payload), Error: job.Error, FailedAt: job.FailedAt,
	}, found, err
}

func (s frameworkFailedStore) Forget(ctx context.Context, id string) (bool, error) {
	return s.q.Failed().Forget(ctx, queue.JobID(id))
}

// Retry calls what queue:retry calls: Queue.Retry pushes the job to its own connection and queue
// and then deletes the record. It would run a sync job right here and drop a discarded one, so
// those connections are refused.
func (s frameworkFailedStore) Retry(ctx context.Context, id string) string {
	job, found, err := s.find(ctx, id)
	if err != nil || !found {
		diagnoseFailed(err)
		return errorUnavailable
	}
	if _, configured := s.q.QueueOf(job.Connection); !configured {
		return reasonUnknownConn
	}
	switch s.drivers[job.Connection] {
	case "sync", "null", "discard":
		return "connection keeps no jobs"
	}
	if job.Name() == "" {
		return "payload cannot be read"
	}
	if err := s.q.Retry(ctx, job); err != nil {
		return truncate("retry failed: " + errorTypeName(err))
	}

	return ""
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
