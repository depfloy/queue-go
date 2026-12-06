package depfloyqueue

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// diagnostics receives the full text of size-query errors. Only the error's type name goes into
// the snapshot row, because driver messages can carry hosts or credentials.
var diagnostics io.Writer = os.Stderr

// queueRef names one queue on one connection. An empty Connection means the default
// connection; an empty Queue means that connection's default queue.
type queueRef struct {
	Connection string
	Queue      string
}

// sizes is the framework's queue size answer, copied into a type this file owns.
type sizes struct {
	Pending, Delayed, Reserved int64
	OldestPending              time.Time
}

// backend is what the snapshot needs from the framework (implemented in framework.go).
type backend interface {
	DefaultConnection() string
	// QueueOf returns the connection's default queue and whether the connection exists.
	QueueOf(connection string) (string, bool)
	// DriverOf returns the configured driver name of the connection.
	DriverOf(connection string) string
	// Sizes returns ok=false with a nil error when the driver cannot count.
	Sizes(ctx context.Context, connection, queue string) (sizes, bool, error)
}

// parseWatch reads "conn:queue,queue,conn:" into refs. Blank entries are skipped.
func parseWatch(spec string) []queueRef {
	var refs []queueRef
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		conn, queue, found := strings.Cut(part, ":")
		if !found {
			conn, queue = "", part
		}
		refs = append(refs, queueRef{Connection: strings.TrimSpace(conn), Queue: strings.TrimSpace(queue)})
	}

	return refs
}

// resolveWatch returns the default connection's default queue followed by every ref in lists,
// with connection and queue filled in and duplicates removed, in first-seen order.
func resolveWatch(b backend, lists ...[]queueRef) []queueRef {
	resolve := func(r queueRef) queueRef {
		if r.Connection == "" {
			r.Connection = b.DefaultConnection()
		}
		if r.Queue == "" {
			r.Queue, _ = b.QueueOf(r.Connection)
		}
		if r.Queue == "" {
			r.Queue = "default"
		}

		return r
	}
	seen := map[queueRef]bool{}
	out := []queueRef{}
	add := func(r queueRef) {
		r = resolve(r)
		if !seen[r] {
			seen[r] = true
			out = append(out, r)
		}
	}
	add(queueRef{})
	for _, list := range lists {
		for _, r := range list {
			add(r)
		}
	}

	return out
}

type supportedRow struct {
	Connection         string `json:"connection"`
	Driver             string `json:"driver"`
	Queue              string `json:"queue"`
	Pending            int64  `json:"pending"`
	Delayed            int64  `json:"delayed"`
	Reserved           int64  `json:"reserved"`
	OldestPendingAgeMs *int64 `json:"oldest_pending_age_ms"`
	Approximate        bool   `json:"approximate,omitempty"`
	Supported          bool   `json:"supported"`
}

type unsupportedRow struct {
	Connection string `json:"connection"`
	Driver     string `json:"driver"`
	Queue      string `json:"queue"`
	Supported  bool   `json:"supported"`
	Reason     string `json:"reason"`
}

type snapshotLine struct {
	V                int    `json:"v"`
	Type             string `json:"type"`
	Ts               int64  `json:"ts"`
	Runtime          string `json:"runtime"`
	LayerVersion     string `json:"layer_version"`
	FrameworkVersion string `json:"framework_version"`
	Queues           []any  `json:"queues"`
}

// row measures one queue. It never fails: problems become a supported:false row.
func row(ctx context.Context, b backend, r queueRef, now func() time.Time) any {
	driver := b.DriverOf(r.Connection)
	unsupported := func(reason string) any {
		return unsupportedRow{
			Connection: truncateTo(r.Connection, maxConnection), Driver: truncateTo(driver, maxDriver), Queue: truncate(r.Queue),
			Reason: truncate(reason),
		}
	}
	if _, exists := b.QueueOf(r.Connection); !exists {
		return unsupported(reasonUnknownConn)
	}
	if uncountableDrivers[driver] {
		return unsupported(reasonNoDepth)
	}
	rowCtx, cancel := context.WithTimeout(ctx, rowTimeout)
	defer cancel()
	s, ok, err := b.Sizes(rowCtx, r.Connection, r.Queue)
	switch {
	case err != nil:
		fmt.Fprintf(diagnostics, "%s: %s:%s: %v\n", CommandName, r.Connection, r.Queue, err)
		return unsupported("size query failed: " + errorTypeName(err))
	case !ok:
		return unsupported(reasonNoDepth)
	}
	out := supportedRow{
		Connection: truncateTo(r.Connection, maxConnection), Driver: truncateTo(driver, maxDriver), Queue: truncate(r.Queue),
		Pending: max(s.Pending, 0), Delayed: max(s.Delayed, 0), Reserved: max(s.Reserved, 0),
		Approximate: approximateDrivers[driver], Supported: true,
	}
	if !s.OldestPending.IsZero() && s.Pending > 0 {
		age := max(now().Sub(s.OldestPending).Milliseconds(), 0)
		out.OldestPendingAgeMs = &age
	}

	return out
}

// snapshot builds one protocol line, newline included. ok is false when ctx ended while
// measuring, so a half-measured line is never printed.
func snapshot(ctx context.Context, b backend, refs []queueRef, frameworkVersion string, now func() time.Time) (line []byte, ok bool) {
	rows := make([]any, 0, len(refs))
	for _, r := range refs {
		rows = append(rows, row(ctx, b, r, now))
		if ctx.Err() != nil {
			return nil, false
		}
	}
	line, err := json.Marshal(snapshotLine{
		V: protocolVersion, Type: typeSnapshot, Ts: now().Unix(), Runtime: runtimeName,
		LayerVersion: LayerVersion, FrameworkVersion: truncateTo(frameworkVersion, maxVersion), Queues: rows,
	})
	if err != nil {
		return nil, false
	}

	return append(line, '\n'), true
}

// runStats prints one snapshot, or one every interval until ctx ends. Each line is a single
// Write so a reader never sees half a line from us.
func runStats(ctx context.Context, b backend, out io.Writer, refs []queueRef, interval time.Duration, frameworkVersion string) error {
	emit := func() error {
		line, ok := snapshot(ctx, b, refs, frameworkVersion, time.Now)
		if !ok {
			return nil
		}
		_, err := out.Write(line)

		return err
	}
	if interval <= 0 {
		return emit()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := emit(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
