package depfloyqueue

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The depfloy:queue-failed command: one JSON line on stdout (protocol/failed-v1.schema.json).
// Error texts of the store go to neither stream, because they can carry hosts and file paths;
// stderr gets the error's type name.

// failedFilter limits a list or a bulk action. Zero values mean "any"; Since and Until are both
// included.
type failedFilter struct {
	Job, Queue, Connection string
	Since, Until           time.Time
}

// failedRow is one stored failure without its payload and error text.
type failedRow struct {
	RowID                      int64
	ID, Job, Connection, Queue string
	FailedAt                   time.Time
}

// failedRecord is one stored failure in full.
type failedRecord struct {
	ID, Connection, Queue string
	Payload, Error        string
	FailedAt              time.Time
}

// failedStore is what the command needs from the framework (implemented in framework.go).
type failedStore interface {
	// Kept reports whether the application records failed jobs at all.
	Kept() bool
	// Scan returns up to limit rows in row order, newest first when desc, that come after the
	// row before (0: from the start). Job may match too much; the caller checks the name.
	Scan(ctx context.Context, f failedFilter, before int64, desc bool, limit int) ([]failedRow, error)
	Find(ctx context.Context, id string) (failedRecord, bool, error)
	// Retry queues the job again and then deletes its record. reason says why it did not.
	Retry(ctx context.Context, id string) (reason string)
	Forget(ctx context.Context, id string) (bool, error)
}

type failedJobEntry struct {
	ID         string  `json:"id"`
	Job        *string `json:"job"`
	Connection string  `json:"connection"`
	Queue      string  `json:"queue"`
	// Exception is always null: Laravel Go stores an error's text, not its type, and the text
	// must not appear in a list.
	Exception *string `json:"exception"`
	FailedAt  int64   `json:"failed_at"`
}

type failedJobDetail struct {
	failedJobEntry
	Message string `json:"message"`
	// Trace is always null: Laravel Go stores none.
	Trace   *string `json:"trace"`
	Payload *string `json:"payload,omitempty"`
}

type failedListLine struct {
	V         int              `json:"v"`
	Type      string           `json:"type"`
	Supported bool             `json:"supported"`
	Reason    string           `json:"reason,omitempty"`
	Jobs      []failedJobEntry `json:"jobs"`
	Next      *string          `json:"next"`
}

type failedShowLine struct {
	V    int             `json:"v"`
	Type string          `json:"type"`
	Job  failedJobDetail `json:"job"`
}

type failedItem struct {
	ID    string `json:"id"`
	Error string `json:"error"`
}

type failedResultLine struct {
	V       int          `json:"v"`
	Type    string       `json:"type"`
	Action  string       `json:"action"`
	Done    int          `json:"done"`
	Missing []string     `json:"missing"`
	Failed  []failedItem `json:"failed"`
	More    bool         `json:"more,omitempty"`
}

type failedErrorLine struct {
	V     int    `json:"v"`
	Type  string `json:"type"`
	Error string `json:"error"`
}

// failedInput is the command line: the positional arguments, and the options that were given.
type failedInput struct {
	Args    []string
	Options map[string]string
}

// failedOptions lists the options each action takes.
var failedOptions = map[string][]string{
	actionList:   {"limit", "before", "job", "queue", "connection", "since", "until"},
	actionShow:   {"payload"},
	actionRetry:  {"job"},
	actionForget: {"job"},
}

// runFailed runs one action and prints its line. ok is false when the exit status must be 1.
func runFailed(ctx context.Context, s failedStore, in failedInput, out io.Writer) (ok bool) {
	line, ok := failedAction(ctx, s, in)
	encoder := json.NewEncoder(out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(line); err != nil {
		return false
	}

	return ok
}

func failedAction(ctx context.Context, s failedStore, in failedInput) (line any, ok bool) {
	if len(in.Args) == 0 {
		return failedError(errorArguments)
	}
	action, ids := in.Args[0], unique(in.Args[1:])
	allowed, known := failedOptions[action]
	if !known || slices.Contains(ids, "") {
		return failedError(errorArguments)
	}
	for name := range in.Options {
		if !slices.Contains(allowed, name) {
			return failedError(errorArguments)
		}
	}
	switch {
	case action == actionList && len(ids) == 0:
		return listFailed(ctx, s, in.Options)
	case action == actionShow && len(ids) == 1:
		return showFailed(ctx, s, ids[0], in.Options["payload"] == "true")
	case action == actionRetry || action == actionForget:
		return changeFailed(ctx, s, action, ids, in.Options)
	}

	return failedError(errorArguments)
}

func listFailed(ctx context.Context, s failedStore, options map[string]string) (line any, ok bool) {
	numbers := map[string]int64{"limit": failedListDefault}
	for _, name := range []string{"limit", "since", "until"} {
		value, given := options[name]
		if !given {
			continue
		}
		n, err := strconv.ParseUint(value, 10, 40)
		if err != nil {
			return failedError(errorArguments)
		}
		numbers[name] = int64(n)
	}
	limit := int(numbers["limit"])
	before, valid := decodeCursor(options["before"])
	if limit < 1 || limit > failedListMax || !valid {
		return failedError(errorArguments)
	}
	filter := failedFilter{Job: options["job"], Queue: options["queue"], Connection: options["connection"]}
	if _, given := options["since"]; given {
		filter.Since = time.Unix(numbers["since"], 0)
	}
	if _, given := options["until"]; given {
		filter.Until = time.Unix(numbers["until"], 0)
	}
	if !s.Kept() {
		return unsupportedList(reasonNotKept), true
	}
	rows, err := scanFailed(ctx, s, filter, before, true, limit+1)
	if err != nil {
		diagnoseFailed(err)
		return unsupportedList(errorUnavailable), true
	}
	list := failedListLine{V: protocolVersion, Type: typeFailedJobs, Supported: true, Jobs: []failedJobEntry{}}
	if len(rows) > limit {
		rows = rows[:limit]
		next := encodeCursor(rows[limit-1].RowID)
		list.Next = &next
	}
	for _, r := range rows {
		list.Jobs = append(list.Jobs, entry(r.ID, r.Job, r.Connection, r.Queue, r.FailedAt))
	}

	return list, true
}

func showFailed(ctx context.Context, s failedStore, id string, withPayload bool) (line any, ok bool) {
	if !s.Kept() {
		return failedError(errorNotFound)
	}
	record, found, err := s.Find(ctx, id)
	switch {
	case err != nil:
		diagnoseFailed(err)
		return failedError(errorUnavailable)
	case !found:
		return failedError(errorNotFound)
	}
	detail := failedJobDetail{
		failedJobEntry: entry(record.ID, payloadJob(record.Payload), record.Connection, record.Queue, record.FailedAt),
		Message:        cutBytes(record.Error, failedMessageBytes),
	}
	if withPayload {
		payload := cutBytes(record.Payload, failedPayloadBytes)
		detail.Payload = &payload
	}

	return failedShowLine{V: protocolVersion, Type: typeFailedJob, Job: detail}, true
}

// changeFailed retries or forgets the given ids, or every job with the name in --job.
func changeFailed(ctx context.Context, s failedStore, action string, ids []string, options map[string]string) (line any, ok bool) {
	job, byJob := options["job"]
	// Exactly one kind of target, and an empty --job is not "every job".
	if byJob == (len(ids) > 0) || byJob && job == "" {
		return failedError(errorArguments)
	}
	result := failedResultLine{V: protocolVersion, Type: typeResult, Action: action, Missing: []string{}, Failed: []failedItem{}}
	if !s.Kept() {
		result.Missing = append(result.Missing, ids...)
		return result, true
	}
	if byJob {
		// Read before the first retry, so a job that fails again meanwhile is not retried twice.
		rows, err := scanFailed(ctx, s, failedFilter{Job: job}, 0, false, failedBulkMax+1)
		if err != nil {
			diagnoseFailed(err)
			return failedError(errorUnavailable)
		}
		if len(rows) > failedBulkMax {
			rows, result.More = rows[:failedBulkMax], true
		}
		for _, r := range rows {
			ids = append(ids, r.ID)
		}
	}
	unavailable := 0
	for _, id := range ids {
		found, reason := changeOne(ctx, s, action, id)
		switch {
		case reason != "":
			result.Failed = append(result.Failed, failedItem{ID: id, Error: reason})
			if reason == errorUnavailable {
				unavailable++
			}
		case !found:
			result.Missing = append(result.Missing, id)
		default:
			result.Done++
		}
	}
	if unavailable > 0 && unavailable == len(ids) {
		return failedError(errorUnavailable)
	}

	return result, true
}

func changeOne(ctx context.Context, s failedStore, action, id string) (found bool, reason string) {
	_, found, err := s.Find(ctx, id)
	if err == nil && found {
		if action == actionRetry {
			return true, s.Retry(ctx, id)
		}
		found, err = s.Forget(ctx, id)
	}
	if err != nil {
		diagnoseFailed(err)
		return false, errorUnavailable
	}

	return found, ""
}

// scanFailed reads rows until limit of them match the filter's job name exactly.
func scanFailed(ctx context.Context, s failedStore, f failedFilter, before int64, desc bool, limit int) ([]failedRow, error) {
	var found []failedRow
	for {
		batch := limit - len(found)
		if f.Job != "" {
			batch = failedScanRows
		}
		rows, err := s.Scan(ctx, f, before, desc, batch)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			before = r.RowID
			if f.Job != "" && truncate(r.Job) != f.Job {
				continue
			}
			if found = append(found, r); len(found) == limit {
				return found, nil
			}
		}
		if len(rows) < batch {
			return found, nil
		}
	}
}

func entry(id, job, connection, queue string, failedAt time.Time) failedJobEntry {
	e := failedJobEntry{ID: id, Connection: truncateTo(connection, maxConnection), Queue: truncate(queue), FailedAt: max(failedAt.Unix(), 0)}
	if job != "" {
		job = truncate(job)
		e.Job = &job
	}

	return e
}

// payloadJob returns the job name in a stored payload, or "" when it cannot be read.
func payloadJob(payload string) string {
	var p struct {
		Job string `json:"job"`
	}
	if json.Unmarshal([]byte(payload), &p) != nil {
		return ""
	}

	return p.Job
}

// jsonText returns s as a JSON string the way the framework writes payloads: < > & stay as is.
func jsonText(s string) string {
	var b strings.Builder
	encoder := json.NewEncoder(&b)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(s)

	return strings.TrimSuffix(b.String(), "\n")
}

func unsupportedList(reason string) failedListLine {
	return failedListLine{V: protocolVersion, Type: typeFailedJobs, Reason: reason, Jobs: []failedJobEntry{}}
}

func failedError(text string) (line any, ok bool) {
	return failedErrorLine{V: protocolVersion, Type: typeError, Error: text}, false
}

func diagnoseFailed(err error) {
	fmt.Fprintf(diagnostics, "%s: %s\n", FailedCommandName, errorTypeName(err))
}

func encodeCursor(row int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte("r" + strconv.FormatInt(row, 10)))
}

// decodeCursor reads a cursor of encodeCursor. "" is the first page.
func decodeCursor(cursor string) (row int64, ok bool) {
	if cursor == "" {
		return 0, true
	}
	text, err := base64.RawURLEncoding.DecodeString(cursor)
	digits, prefixed := strings.CutPrefix(string(text), "r")
	if err != nil || !prefixed {
		return 0, false
	}
	row, err = strconv.ParseInt(digits, 10, 64)

	return row, err == nil && row > 0
}

// cutBytes cuts s to at most n bytes of valid UTF-8 without splitting a character.
func cutBytes(s string, n int) string {
	s = strings.ToValidUTF8(s, "?")
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}

	return s[:n]
}

func unique(ids []string) []string {
	var out []string
	for _, id := range ids {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}

	return out
}
