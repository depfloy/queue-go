package commands

import (
	"context"
	"flag"
	"strings"
	"time"

	"go.laravel.com/console"
	"go.laravel.com/queue"

	"app/jobs"
)

// E2EDispatch pushes a known set of jobs for the depfloy-queue-go E2E.
type E2EDispatch struct {
	connection string
	queue      string
	secret     string
	ok         int
	okSleep    int
	delayed    int
	flaky      int
	doomed     int
	releaser   int
	deleter    int
	fixable    int
	fixableTwo int
	big        int
}

func (*E2EDispatch) Name() string        { return "e2e:dispatch" }
func (*E2EDispatch) Description() string { return "Dispatch the E2E test jobs" }

func (d *E2EDispatch) Flags(flags *flag.FlagSet) {
	flags.StringVar(&d.connection, "connection", "", "connection")
	flags.StringVar(&d.queue, "queue", "", "queue")
	flags.StringVar(&d.secret, "secret", "", "marker stored in every job's payload")
	flags.IntVar(&d.ok, "ok", 0, "OkJob count")
	flags.IntVar(&d.okSleep, "ok-sleep", 0, "OkJob sleep in ms")
	flags.IntVar(&d.delayed, "delayed", 0, "OkJob count delayed by one hour")
	flags.IntVar(&d.flaky, "flaky", 0, "FlakyJob count")
	flags.IntVar(&d.doomed, "doomed", 0, "DoomedJob count")
	flags.IntVar(&d.releaser, "releaser", 0, "ReleaserJob count")
	flags.IntVar(&d.deleter, "deleter", 0, "DeleterJob count")
	flags.IntVar(&d.fixable, "fixable", 0, "FixableJob count")
	flags.IntVar(&d.fixableTwo, "fixable-two", 0, "FixableJobTwo count")
	flags.IntVar(&d.big, "big", 0, "BigJob count")
}

func (d *E2EDispatch) Run(ctx context.Context, c *console.Console) error {
	pending := queue.OnConnection(d.connection)
	if d.queue != "" {
		pending = pending.OnQueue(d.queue)
	}
	push := func(p *queue.PendingDispatch, n int, job any) error {
		for range n {
			if _, err := p.Dispatch(ctx, job); err != nil {
				return err
			}
		}

		return nil
	}
	steps := []struct {
		p   *queue.PendingDispatch
		n   int
		job any
	}{
		{pending, d.ok, jobs.OkJob{Secret: d.secret, SleepMs: d.okSleep}},
		{pending.Delay(time.Hour), d.delayed, jobs.OkJob{Secret: d.secret}},
		{pending, d.flaky, jobs.FlakyJob{Secret: d.secret}},
		{pending, d.doomed, jobs.DoomedJob{Secret: d.secret}},
		{pending, d.releaser, jobs.ReleaserJob{Secret: d.secret}},
		{pending, d.deleter, jobs.DeleterJob{Secret: d.secret}},
		{pending, d.fixable, jobs.FixableJob{Secret: d.secret}},
		{pending, d.fixableTwo, jobs.FixableJobTwo{Secret: d.secret}},
		{pending, d.big, jobs.BigJob{Secret: d.secret, Padding: strings.Repeat("a\u00e9", 70_000)}},
	}
	for _, s := range steps {
		if err := push(s.p, s.n, s.job); err != nil {
			return err
		}
	}
	c.Infof("dispatched on %q/%q", d.connection, d.queue)

	return nil
}
