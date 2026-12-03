// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo && trace

package mongo

// A diagnostic run of the step-down scenario with tracing, to explain a call that returns
// well after its deadline with no stall measured (an Insert once returned 2.96 s after
// its 5 s deadline). Not part of make mongo-test. Run alone, for example:
//
//	NWDAF_OI1_DIR=/path/to/dir go test -race -count=1 -tags 'mongo trace' \
//	    -run TestOI1StepDownTrace -v ./internal/store/mongo/
//
// It records, per call: start, deadline, every write attempt, end, error and the latency
// verdict; the driver's command, server-selection, connection and topology logs
// (MONGODB_LOG_*, timestamps in ns); and a Go runtime trace of the whole run. For every
// call slower than slowCall it writes the driver log lines of its time window. The
// assertion is the scenario's own: an overrun fails.

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime/trace"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const slowCall = 4 * time.Second

var oi1Run atomic.Int64

type tracedCall struct {
	Op, ID     string
	Start, End time.Time
	Deadline   time.Time
	Attempts   []time.Time
	Err        string
	Verdict    string
}

func TestOI1StepDownTrace(t *testing.T) {
	dir := os.Getenv("NWDAF_OI1_DIR")
	if dir == "" {
		t.Fatal("set NWDAF_OI1_DIR to a directory for the trace files")
	}
	run := oi1Run.Add(1)
	driverLog := filepath.Join(dir, fmt.Sprintf("driver-%d.jsonl", run))
	for _, v := range []string{"MONGODB_LOG_COMMAND", "MONGODB_LOG_SERVER_SELECTION", "MONGODB_LOG_CONNECTION", "MONGODB_LOG_TOPOLOGY"} {
		t.Setenv(v, "debug")
	}
	t.Setenv("MONGODB_LOG_PATH", driverLog)
	t.Setenv("MONGODB_LOG_MAX_DOCUMENT_LENGTH", "200")

	rs := failoverSet(t, fmt.Sprintf("rs-oi1-%d", run))
	s := openOn(t, rs.uri(), nil)
	ctx := ctxFor(t, 5*time.Minute)

	var mu sync.Mutex
	attempts := map[string][]time.Time{}
	s.beforeWrite = func(op string) error {
		mu.Lock()
		attempts[op] = append(attempts[op], time.Now())
		mu.Unlock()
		return nil
	}

	tf, err := os.Create(filepath.Join(dir, fmt.Sprintf("runtime-%d.trace", run)))
	if err != nil {
		t.Fatal(err)
	}
	if err := trace.Start(tf); err != nil {
		t.Fatal(err)
	}

	var calls []tracedCall
	var cmu sync.Mutex
	record := func(op, id, attemptKey string, start time.Time, j judgement, cerr error) {
		mu.Lock()
		at := append([]time.Time(nil), attempts[attemptKey]...)
		mu.Unlock()
		c := tracedCall{
			Op: op, ID: id, Start: start, End: start.Add(j.Elapsed),
			Deadline: start.Add(requestBound.Deadline), Attempts: at, Verdict: j.String(),
		}
		if cerr != nil {
			c.Err = cerr.Error()
		}
		cmu.Lock()
		calls = append(calls, c)
		cmu.Unlock()
		if j.Verdict == overrun {
			t.Errorf("%s %s: %s; attempts %d; returned %v", op, id, j, len(at), cerr)
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("g%d-%d", g, i)
				start := time.Now()
				c := createCall(s, requestBound, testSub(id))
				record("create", id, "create subscription", start, c.j, c.err)
				n := testNotif(t, id, i)
				start = time.Now()
				ic := insertCall(s, requestBound, n)
				record("insert", n.ID, "insert notification "+n.ID, start, ic.j, ic.err)
			}
		}()
	}
	time.Sleep(3 * time.Second)
	old, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stepAt := time.Now()
	err = adminCommand(ctx, old, bson.D{{Key: "replSetStepDown", Value: 30}, {Key: "secondaryCatchUpPeriodSecs", Value: 15}}, nil)
	t.Logf("run %d: step-down at %s: %v", run, stepAt.UTC().Format("15:04:05.000"), err)
	time.Sleep(10 * time.Second)
	close(stop)
	wg.Wait()
	trace.Stop()
	if err := tf.Close(); err != nil {
		t.Error(err)
	}

	sort.Slice(calls, func(a, b int) bool { return calls[a].Start.Before(calls[b].Start) })
	var slow []tracedCall
	for _, c := range calls {
		if c.End.Sub(c.Start) >= slowCall {
			slow = append(slow, c)
		}
	}
	t.Logf("run %d: %d calls, %d slower than %s", run, len(calls), len(slow), slowCall)
	out, err := os.Create(filepath.Join(dir, fmt.Sprintf("slow-%d.txt", run)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close() }()
	for _, c := range slow {
		b, _ := json.Marshal(c)
		fmt.Fprintf(out, "CALL %s\n", b)
		writeDriverWindow(t, out, driverLog, c.Start.Add(-time.Second), c.End.Add(time.Second))
	}
}

// writeDriverWindow copies the driver log lines whose timestamp lies in [from, to].
func writeDriverWindow(t *testing.T, out *os.File, path string, from, to time.Time) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Logf("driver log: %v", err)
		return
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	n := 0
	for sc.Scan() {
		var line struct {
			TS int64 `json:"timestamp"`
		}
		if json.Unmarshal(sc.Bytes(), &line) != nil {
			continue
		}
		ts := time.Unix(0, line.TS)
		if ts.Before(from) || ts.After(to) {
			continue
		}
		fmt.Fprintf(out, "  %s %s\n", ts.UTC().Format("15:04:05.000000"), sc.Text())
		n++
	}
	fmt.Fprintf(out, "  (%d driver lines)\n", n)
}
