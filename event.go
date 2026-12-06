package depfloyqueue

import (
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"time"
	"unicode/utf8"
)

// jobEvent is one §2 datagram. There is deliberately no field that could carry a payload,
// an argument or an error message.
type jobEvent struct {
	V          int     `json:"v"`
	Type       string  `json:"type"`
	Ts         int64   `json:"ts"`
	Runtime    string  `json:"runtime"`
	Connection string  `json:"connection"`
	Queue      string  `json:"queue"`
	Job        string  `json:"job"`
	Outcome    string  `json:"outcome"`
	DurationMs int64   `json:"duration_ms"`
	Attempt    int     `json:"attempt"`
	Exception  *string `json:"exception"`
	Pid        int     `json:"pid"`
}

// attemptInfo is a finished attempt, copied out of the framework's event.
type attemptInfo struct {
	Connection, Queue, Job string
	Outcome                string
	Attempt                int
	Duration               time.Duration
	Exception              string
}

// encodeEvent returns the datagram for a, or ok=false if it cannot fit.
func encodeEvent(a attemptInfo, now time.Time, pid int) (datagram []byte, ok bool) {
	for _, limit := range []int{maxName, 64} {
		e := jobEvent{
			V: protocolVersion, Type: typeJob, Ts: now.Unix(), Runtime: runtimeName,
			Connection: nonEmpty(truncateTo(a.Connection, min(limit, maxConnection))),
			Queue:      nonEmpty(truncateTo(a.Queue, limit)),
			Job:        nonEmpty(truncateTo(a.Job, limit)),
			Outcome:    a.Outcome,
			DurationMs: max(a.Duration.Milliseconds(), 0),
			Attempt:    max(a.Attempt, 1),
			Pid:        pid,
		}
		if a.Exception != "" {
			name := truncateTo(a.Exception, limit)
			e.Exception = &name
		}
		b, err := json.Marshal(e)
		if err != nil {
			return nil, false
		}
		if len(b) <= maxDatagram {
			return b, true
		}
	}

	return nil, false
}

func truncate(s string) string { return truncateTo(s, maxName) }

// truncateTo cuts s to at most n characters (code points), as the schema counts them.
func truncateTo(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}

	return s
}

func nonEmpty(s string) string {
	if s == "" {
		return driverUnknown
	}

	return s
}

// genericWrappers are error types that only add context; the type name the customer wants to
// see is underneath them.
var genericWrappers = map[string]bool{
	"*fmt.wrapError":    true,
	"*fmt.wrapErrors":   true,
	"*errors.joinError": true,
}

// errorTypeName returns the type name of the first error in err's chain that is not a generic
// wrapper, such as *app/jobs.DoomedError. It never looks at the message.
func errorTypeName(err error) string {
	for e := err; e != nil; {
		name := typeName(reflect.TypeOf(e))
		if !genericWrappers[name] {
			return name
		}
		next := errors.Unwrap(e)
		if next == nil {
			if joined, ok := e.(interface{ Unwrap() []error }); ok {
				for _, inner := range joined.Unwrap() {
					if inner != nil {
						next = inner
						break
					}
				}
			}
		}
		if next == nil {
			return name
		}
		e = next
	}

	return ""
}

// typeName is t with its full package path, such as *app/jobs.DoomedError.
func typeName(t reflect.Type) string {
	prefix := ""
	for t.Kind() == reflect.Pointer {
		prefix += "*"
		t = t.Elem()
	}
	if t.PkgPath() == "" || t.Name() == "" {
		return prefix + t.String()
	}

	return prefix + t.PkgPath() + "." + t.Name()
}

// attemptKey identifies one attempt of one job.
type attemptKey struct {
	id      string
	attempt int
}

// exceptionStash keeps the error type from a JobFailed until the JobProcessed of the same
// attempt picks it up. The lock covers map access only, never a socket write.
type exceptionStash struct {
	mu sync.Mutex
	m  map[attemptKey]string
}

func (s *exceptionStash) put(k attemptKey, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil || len(s.m) >= stashLimit {
		// Entries whose JobProcessed never came (settling failed) would otherwise pile up.
		s.m = make(map[attemptKey]string)
	}
	s.m[k] = name
}

func (s *exceptionStash) take(k attemptKey) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := s.m[k]
	delete(s.m, k)

	return name
}
