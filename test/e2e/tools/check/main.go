// Command check asserts on the output the E2E collected. Subcommands:
//
//	check snapshot -file stdout.txt [assertions]   every line is a §1 snapshot; per-row assertions
//	check events   -file datagrams.jsonl [...]      exact multiset of §2 job events + field rules
//	check schema   -schema v1.schema.json files...  every line validates against the schema
//
// It prints one line per failed assertion and exits 1 if any failed.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

var failures []string

func failf(format string, args ...any) { failures = append(failures, fmt.Sprintf(format, args...)) }

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: check snapshot|events|schema ...")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "snapshot":
		snapshot(os.Args[2:])
	case "events":
		events(os.Args[2:])
	case "schema":
		schema(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "unknown subcommand", os.Args[1])
		os.Exit(2)
	}
	for _, f := range failures {
		fmt.Println(f)
	}
	if len(failures) > 0 {
		os.Exit(1)
	}
}

func lines(path string) [][]byte {
	data, err := os.ReadFile(path)
	if err != nil {
		failf("read %s: %v", path, err)
		return nil
	}
	var out [][]byte
	for _, l := range bytes.Split(data, []byte("\n")) {
		if len(bytes.TrimSpace(l)) > 0 {
			out = append(out, l)
		}
	}

	return out
}

// ---- snapshot -----------------------------------------------------------------------------

func snapshot(args []string) {
	fs := flag.NewFlagSet("snapshot", flag.ExitOnError)
	file := fs.String("file", "", "captured stdout")
	exit := fs.Int("exit", -1, "expected exit status 0 when >= 0 is given (the actual status)")
	rows := fs.Int("rows", -1, "exact row count per line")
	linesMin := fs.Int("lines-min", 1, "minimum number of lines")
	fv := fs.String("framework-version", "", "expected framework_version")
	var row, unsupported, supported, age, ageNull, noApprox multi
	fs.Var(&row, "row", "conn:queue=pending/delayed/reserved")
	fs.Var(&unsupported, "unsupported", "conn:queue that must be supported:false with a reason")
	fs.Var(&supported, "supported", "conn:queue that must be supported:true")
	fs.Var(&age, "age", "conn:queue=min:max for oldest_pending_age_ms")
	fs.Var(&ageNull, "age-null", "conn:queue whose oldest_pending_age_ms is null or absent")
	fs.Var(&noApprox, "no-approximate", "conn:queue that must not carry approximate")
	_ = fs.Parse(args)

	if *exit > 0 {
		failf("command exit status %d, want 0", *exit)
	}
	ls := lines(*file)
	if len(ls) < *linesMin {
		failf("%d stdout lines, want >= %d", len(ls), *linesMin)
	}
	now := time.Now().Unix()
	for i, l := range ls {
		var snap map[string]any
		if err := json.Unmarshal(l, &snap); err != nil {
			failf("line %d is not JSON: %q", i+1, l)
			continue
		}
		if snap["v"] != float64(1) || snap["type"] != "snapshot" || snap["runtime"] != "go" {
			failf("line %d: v/type/runtime = %v/%v/%v", i+1, snap["v"], snap["type"], snap["runtime"])
		}
		if s, _ := snap["layer_version"].(string); s == "" {
			failf("line %d: empty layer_version", i+1)
		}
		if *fv != "" && snap["framework_version"] != *fv {
			failf("line %d: framework_version %v, want %s", i+1, snap["framework_version"], *fv)
		}
		if ts, _ := snap["ts"].(float64); int64(ts) < now-300 || int64(ts) > now+5 {
			failf("line %d: ts %v not near now %d", i+1, snap["ts"], now)
		}
		queues, _ := snap["queues"].([]any)
		if *rows >= 0 && len(queues) != *rows {
			failf("line %d: %d rows, want %d", i+1, len(queues), *rows)
		}
		byKey := map[string]map[string]any{}
		for _, q := range queues {
			r, _ := q.(map[string]any)
			key := fmt.Sprintf("%v:%v", r["connection"], r["queue"])
			if _, dup := byKey[key]; dup {
				failf("line %d: duplicate row %s", i+1, key)
			}
			byKey[key] = r
		}
		get := func(key string) map[string]any {
			r, ok := byKey[key]
			if !ok {
				failf("line %d: no row %s (rows: %v)", i+1, key, keys(byKey))
			}
			return r
		}
		for _, spec := range row {
			key, want, _ := strings.Cut(spec, "=")
			r := get(key)
			if r == nil {
				continue
			}
			if r["supported"] != true {
				failf("line %d: %s supported=%v reason=%v", i+1, key, r["supported"], r["reason"])
				continue
			}
			got := fmt.Sprintf("%v/%v/%v", r["pending"], r["delayed"], r["reserved"])
			if got != want {
				failf("line %d: %s pending/delayed/reserved = %s, want %s", i+1, key, got, want)
			}
		}
		for _, key := range unsupported {
			if r := get(key); r != nil {
				reason, _ := r["reason"].(string)
				if r["supported"] != false || reason == "" {
					failf("line %d: %s want supported:false with reason, got %v", i+1, key, r)
				}
				for _, f := range []string{"pending", "delayed", "reserved", "oldest_pending_age_ms"} {
					if _, ok := r[f]; ok {
						failf("line %d: unsupported %s carries %s", i+1, key, f)
					}
				}
			}
		}
		for _, key := range supported {
			if r := get(key); r != nil && r["supported"] != true {
				failf("line %d: %s want supported:true, got %v", i+1, key, r)
			}
		}
		for _, spec := range age {
			key, bounds, _ := strings.Cut(spec, "=")
			lo, hi, _ := strings.Cut(bounds, ":")
			minMs, _ := strconv.ParseFloat(lo, 64)
			maxMs, _ := strconv.ParseFloat(hi, 64)
			if r := get(key); r != nil {
				a, ok := r["oldest_pending_age_ms"].(float64)
				if !ok || a < minMs || a > maxMs {
					failf("line %d: %s oldest_pending_age_ms = %v, want [%v,%v]", i+1, key, r["oldest_pending_age_ms"], minMs, maxMs)
				}
			}
		}
		for _, key := range ageNull {
			if r := get(key); r != nil && r["oldest_pending_age_ms"] != nil {
				failf("line %d: %s oldest_pending_age_ms = %v, want null/absent", i+1, key, r["oldest_pending_age_ms"])
			}
		}
		for _, key := range noApprox {
			if r := get(key); r != nil {
				if _, ok := r["approximate"]; ok {
					failf("line %d: %s carries approximate", i+1, key)
				}
			}
		}
	}
}

func keys(m map[string]map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)

	return out
}

// ---- events -------------------------------------------------------------------------------

var allowedEventKeys = []string{"v", "type", "ts", "runtime", "connection", "queue", "job", "outcome", "duration_ms", "attempt", "exception", "pid"}

func events(args []string) {
	fs := flag.NewFlagSet("events", flag.ExitOnError)
	file := fs.String("file", "", "datagrams, one per line")
	connection := fs.String("connection", "", "expected connection")
	queue := fs.String("queue", "", "expected queue")
	pid := fs.Int("pid", 0, "expected worker pid")
	ok := fs.Int("ok", 0, "OkJob count")
	okSleep := fs.Int("ok-sleep", 0, "OkJob sleep ms")
	flaky := fs.Int("flaky", 0, "FlakyJob count")
	doomed := fs.Int("doomed", 0, "DoomedJob count")
	releaser := fs.Int("releaser", 0, "ReleaserJob count")
	deleter := fs.Int("deleter", 0, "DeleterJob count")
	tsMin := fs.Int64("ts-min", 0, "earliest ts")
	tsMax := fs.Int64("ts-max", 1<<62, "latest ts")
	var markers multi
	fs.Var(&markers, "marker", "string that must never appear in a datagram")
	_ = fs.Parse(args)

	const pkg = "app/jobs."
	want := map[string]int{}
	add := func(job string, attempt int, outcome string, n int) {
		if n > 0 {
			want[fmt.Sprintf("%s%s #%d %s", pkg, job, attempt, outcome)] += n
		}
	}
	add("OkJob", 1, "succeeded", *ok)
	add("FlakyJob", 1, "released", *flaky)
	add("FlakyJob", 2, "released", *flaky)
	add("FlakyJob", 3, "succeeded", *flaky)
	add("DoomedJob", 1, "released", *doomed)
	add("DoomedJob", 2, "failed", *doomed)
	add("ReleaserJob", 1, "released", *releaser)
	add("ReleaserJob", 2, "succeeded", *releaser)
	add("DeleterJob", 1, "discarded", *deleter)

	got := map[string]int{}
	for i, l := range lines(*file) {
		for _, m := range markers {
			if bytes.Contains(l, []byte(m)) {
				failf("datagram %d leaks marker %q", i+1, m)
			}
		}
		if len(l) > 4096 {
			failf("datagram %d is %d bytes (> 4096)", i+1, len(l))
		}
		var e map[string]any
		if err := json.Unmarshal(l, &e); err != nil {
			failf("datagram %d is not JSON: %q", i+1, l)
			continue
		}
		for k := range e {
			if !slices.Contains(allowedEventKeys, k) {
				failf("datagram %d has key %q outside the allowed set", i+1, k)
			}
		}
		if e["v"] != float64(1) || e["type"] != "job" || e["runtime"] != "go" {
			failf("datagram %d: v/type/runtime = %v/%v/%v", i+1, e["v"], e["type"], e["runtime"])
		}
		if e["connection"] != *connection || e["queue"] != *queue {
			failf("datagram %d: connection/queue = %v/%v, want %s/%s", i+1, e["connection"], e["queue"], *connection, *queue)
		}
		if *pid != 0 && e["pid"] != float64(*pid) {
			failf("datagram %d: pid %v, want %d", i+1, e["pid"], *pid)
		}
		if ts, _ := e["ts"].(float64); int64(ts) < *tsMin || int64(ts) > *tsMax {
			failf("datagram %d: ts %v outside [%d,%d]", i+1, e["ts"], *tsMin, *tsMax)
		}
		job, _ := e["job"].(string)
		outcome, _ := e["outcome"].(string)
		attempt, _ := e["attempt"].(float64)
		got[fmt.Sprintf("%s #%d %s", job, int(attempt), outcome)]++

		exception := e["exception"]
		if job == pkg+"DoomedJob" && outcome == "failed" {
			if exception != "*app/jobs.DoomedError" {
				failf("datagram %d: failed DoomedJob exception = %v, want *app/jobs.DoomedError", i+1, exception)
			}
		} else if exception != nil {
			failf("datagram %d: %s %s carries exception %v", i+1, job, outcome, exception)
		}
		duration, _ := e["duration_ms"].(float64)
		if job == pkg+"OkJob" && (duration < float64(*okSleep) || duration > float64(*okSleep+5000)) {
			failf("datagram %d: OkJob duration_ms %v, want [%d,%d]", i+1, duration, *okSleep, *okSleep+5000)
		}
	}

	all := map[string]bool{}
	for k := range want {
		all[k] = true
	}
	for k := range got {
		all[k] = true
	}
	var sorted []string
	for k := range all {
		sorted = append(sorted, k)
	}
	slices.Sort(sorted)
	total := 0
	for _, k := range sorted {
		total += got[k]
		if got[k] != want[k] {
			failf("%s: got %d, want %d", k, got[k], want[k])
		}
	}
	if len(failures) == 0 {
		fmt.Printf("%d datagrams, multiset matches (%d distinct)\n", total, len(sorted))
	}
}

// ---- schema -------------------------------------------------------------------------------

func schema(args []string) {
	fs := flag.NewFlagSet("schema", flag.ExitOnError)
	path := fs.String("schema", "", "schema file")
	_ = fs.Parse(args)

	sch, err := jsonschema.NewCompiler().Compile(*path)
	if err != nil {
		failf("compile schema: %v", err)
		return
	}
	n := 0
	for _, file := range fs.Args() {
		f, err := os.Open(file)
		if err != nil {
			failf("open %s: %v", file, err)
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		ln := 0
		for sc.Scan() {
			ln++
			if len(bytes.TrimSpace(sc.Bytes())) == 0 {
				continue
			}
			inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(sc.Bytes()))
			if err != nil {
				failf("%s:%d not JSON: %v", file, ln, err)
				continue
			}
			if err := sch.Validate(inst); err != nil {
				failf("%s:%d invalid: %v", file, ln, err)
			}
			n++
		}
		f.Close()
	}
	if len(failures) == 0 {
		fmt.Printf("%d documents valid\n", n)
	}
}
