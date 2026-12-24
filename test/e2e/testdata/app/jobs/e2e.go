package jobs

// Jobs used by the depfloy-queue-go E2E. Each carries a Secret field holding a marker string;
// the E2E asserts the marker never appears in a datagram (payload must not leak). Error
// messages carry ERRMSG-MARKER for the same reason.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"go.laravel.com/queue"
)

// OkJob sleeps SleepMs and succeeds.
type OkJob struct {
	Secret  string
	SleepMs int
}

func (j OkJob) Handle(ctx context.Context) error {
	if j.SleepMs > 0 {
		time.Sleep(time.Duration(j.SleepMs) * time.Millisecond)
	}

	return nil
}

// FlakyError is the error FlakyJob returns on its first two attempts.
type FlakyError struct{ Secret string }

func (e *FlakyError) Error() string { return "ERRMSG-MARKER flaky " + e.Secret }

// FlakyJob fails attempts 1 and 2 and succeeds on attempt 3.
type FlakyJob struct{ Secret string }

func (FlakyJob) JobOptions() queue.Options { return queue.Options{Tries: 3} }

func (j FlakyJob) Handle(ctx context.Context) error {
	if queue.AttemptOf(ctx).Number() < 3 {
		return &FlakyError{Secret: j.Secret}
	}

	return nil
}

// DoomedError is the error DoomedJob always returns, wrapped by fmt.
type DoomedError struct{ Code int }

func (e *DoomedError) Error() string { return fmt.Sprintf("doomed code %d", e.Code) }

// DoomedJob fails every attempt; with Tries 2 it goes to failed_jobs after attempt 2.
type DoomedJob struct{ Secret string }

func (DoomedJob) JobOptions() queue.Options { return queue.Options{Tries: 2} }

func (j DoomedJob) Handle(ctx context.Context) error {
	return fmt.Errorf("ERRMSG-MARKER %s: %w", j.Secret, &DoomedError{Code: 7})
}

// ReleaserJob releases itself on attempt 1 and succeeds on attempt 2.
type ReleaserJob struct{ Secret string }

func (ReleaserJob) JobOptions() queue.Options { return queue.Options{Tries: 2} }

func (j ReleaserJob) Handle(ctx context.Context) error {
	if queue.AttemptOf(ctx).Number() < 2 {
		return queue.Release(0)
	}

	return nil
}

// DeleterJob deletes itself without completing.
type DeleterJob struct{ Secret string }

func (j DeleterJob) Handle(ctx context.Context) error {
	return queue.Delete()
}

// fixed reports whether the test has "fixed" the cause of the failures below.
func fixed() bool {
	_, err := os.Stat("storage/e2e-fixed")

	return err == nil
}

func ran(name string) error {
	f, err := os.OpenFile("storage/e2e-ran.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(name + "\n")

	return err
}

// FixableJob fails until storage/e2e-fixed exists, then records that it ran.
type FixableJob struct{ Secret string }

func (FixableJob) JobOptions() queue.Options { return queue.Options{Tries: 1} }

func (j FixableJob) Handle(ctx context.Context) error {
	if !fixed() {
		return errors.New("ERRMSG-MARKER not fixed yet " + j.Secret)
	}

	return ran("FixableJob")
}

// FixableJobTwo has a name that starts with another job's name.
type FixableJobTwo struct{ Secret string }

func (FixableJobTwo) JobOptions() queue.Options { return queue.Options{Tries: 1} }

func (j FixableJobTwo) Handle(ctx context.Context) error {
	if !fixed() {
		return errors.New("ERRMSG-MARKER not fixed yet " + j.Secret)
	}

	return ran("FixableJobTwo")
}

// BigJob has an error text and a payload over the show limits, with multibyte characters.
type BigJob struct{ Secret, Padding string }

func (BigJob) JobOptions() queue.Options { return queue.Options{Tries: 1} }

func (j BigJob) Handle(ctx context.Context) error {
	return errors.New(strings.Repeat("a\u00e9", 15_000) + j.Secret)
}
