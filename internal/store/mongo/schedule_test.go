// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// The manager's timing (schedule.go) on virtual time: no MongoDB, no host-load effects.

var schedOpts = Options{ProbeInterval: 2 * time.Second, IndexCheckInterval: 30 * time.Second, RecoverAfter: 30 * time.Second}

// sim drives a schedule as the manager's loop does: it jumps to the next event, applies the
// requests that arrived before it, and runs the due probe and check.
type sim struct {
	sc       *schedule
	now      time.Time
	probes   int
	checks   int
	replaced time.Time
}

func newSim(first checkResult) *sim {
	t0 := time.Date(2026, 10, 17, 0, 0, 0, 0, time.UTC)
	return &sim{sc: newSchedule(schedOpts, t0, first), now: t0}
}

// run advances to end. requestEvery > 0 sends an index-check request at that interval;
// probe and check give the outcome of each probe and check at a time.
func (m *sim) run(end time.Time, requestEvery time.Duration, probe func(time.Time) bool,
	check func(time.Time) (checkResult, time.Duration),
) {
	nextRequest := m.now.Add(requestEvery)
	for m.replaced.IsZero() {
		at := m.sc.next()
		for requestEvery > 0 && !nextRequest.After(at) {
			m.now = nextRequest
			m.sc.request()
			nextRequest = nextRequest.Add(requestEvery)
			at = m.sc.next()
		}
		if at.After(end) {
			m.now = end
			return
		}
		if at.After(m.now) {
			m.now = at
		}
		if m.sc.probeDue(m.now) {
			m.probes++
			if replace, _ := m.sc.probed(m.now, probe(m.now)); replace {
				m.replaced = m.now
				return
			}
		}
		if m.sc.checkDue(m.now) {
			m.checks++
			r, took := check(m.now)
			m.now = m.now.Add(took)
			m.sc.checked(m.now, r)
		}
	}
}

func always(ok bool) func(time.Time) bool { return func(time.Time) bool { return ok } }

func checkReturns(r checkResult, took time.Duration) func(time.Time) (checkResult, time.Duration) {
	return func(time.Time) (checkResult, time.Duration) { return r, took }
}

// Index-check requests every 100 ms must not delay the probes, so an outage is
// still detected within RecoverAfter (plus one probe interval).
func TestScheduleRequestsDoNotStarveProbes(t *testing.T) {
	m := newSim(checkDuplicates)
	start := m.now
	m.run(start.Add(5*time.Minute), 100*time.Millisecond, always(false), checkReturns(checkDuplicates, 0))
	if m.replaced.IsZero() {
		t.Fatalf("no replacement in 5 min of failing probes under steady requests (%d probes)", m.probes)
	}
	if limit := schedOpts.RecoverAfter + 2*schedOpts.ProbeInterval; m.replaced.Sub(start) > limit {
		t.Errorf("replaced after %s, want within %s", m.replaced.Sub(start), limit)
	}
}

// While duplicates block the unique index, requests do not shorten the back-off:
// at most one check per IndexCheckInterval.
func TestScheduleDuplicatesBackOffUnderRequests(t *testing.T) {
	m := newSim(checkDuplicates)
	start := m.now
	m.run(start.Add(10*time.Minute), 100*time.Millisecond, always(true), checkReturns(checkDuplicates, 0))
	if want := int(10*time.Minute/schedOpts.IndexCheckInterval) + 1; m.checks > want {
		t.Errorf("%d index checks in 10 min with duplicates, want at most %d", m.checks, want)
	}
	if m.probes < int(10*time.Minute/schedOpts.ProbeInterval)-1 {
		t.Errorf("only %d probes in 10 min", m.probes)
	}
}

// Other failures are retried at the next probe, and requests after a success run at once.
func TestScheduleRetryAndRequests(t *testing.T) {
	m := newSim(checkOK)
	start := m.now
	m.run(start.Add(time.Minute), 0, always(true), checkReturns(checkFailed, 0))
	// The regular check at 30 s fails and is retried every probe interval until 60 s.
	if m.checks < 10 {
		t.Errorf("%d checks after failures in 1 min, want a retry every probe interval", m.checks)
	}
	m = newSim(checkOK)
	m.sc.request()
	if !m.sc.checkDue(m.now) {
		t.Error("a request after a successful check is not due at once")
	}
}

// A long index check is not counted as an outage. One failed probe after a 25 s
// check does not replace the client; failures for RecoverAfter do.
func TestScheduleLongCheckIsNotOutage(t *testing.T) {
	sc := newSchedule(schedOpts, time.Unix(0, 0), checkOK)
	now := time.Unix(0, 0).Add(30 * time.Second)
	sc.request()
	if !sc.checkDue(now) {
		t.Fatal("check not due")
	}
	now = now.Add(25 * time.Second) // the check took 25 s and failed
	sc.checked(now, checkFailed)
	if replace, down := sc.probed(now, false); replace {
		t.Fatalf("one failed probe after a long check replaced the client (down %s)", down)
	}
	replace := false
	for i := 0; i < 20 && !replace; i++ {
		now = now.Add(schedOpts.ProbeInterval)
		replace, _ = sc.probed(now, false)
	}
	if !replace {
		t.Error("30 s of failed probes did not replace the client")
	}
}

// The run of failures is ended only by a confirmed primary: a success in the middle resets
// it, a success elsewhere (a check) does too.
func TestScheduleOutageTimerReset(t *testing.T) {
	sc := newSchedule(schedOpts, time.Unix(0, 0), checkOK)
	now := time.Unix(0, 0)
	step := func(ok bool) (bool, time.Duration) {
		now = now.Add(schedOpts.ProbeInterval)
		return sc.probed(now, ok)
	}
	for range 10 { // 20 s of failures
		if r, _ := step(false); r {
			t.Fatal("replaced before RecoverAfter")
		}
	}
	step(true) // the primary answers: the run ends and a check is requested
	if !sc.checkDue(now) {
		t.Error("no index check requested when the primary came back")
	}
	for range 10 {
		if r, d := step(false); r {
			t.Fatalf("replaced after %s of failures; the earlier run should not count", d)
		}
	}
	sc.checked(now, checkOK) // a successful check also confirms the primary
	if r, d := step(false); r || d != 0 {
		t.Errorf("after a successful check: replace %t, down %s; want a new run", r, d)
	}
}

// The duplicate-key listing is bounded by OperationTimeout even if the server never
// answers.
func TestDuplicateListingIsBounded(t *testing.T) {
	s := &Store{opts: Options{OperationTimeout: 200 * time.Millisecond}, unique: newIndexGate()}
	s.duplicateKeysHook = func(ctx context.Context, _ *mongodriver.Collection) ([]string, error) {
		<-ctx.Done() // a server that never answers
		return nil, ctx.Err()
	}
	dup := mongodriver.CommandError{Code: 11000, Message: "E11000 duplicate key"}
	start := time.Now()
	err := s.explainIndexError(context.Background(), nil, dup)
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("listing took %s", took)
	}
	if !mongodriver.IsDuplicateKeyError(err) || !strings.Contains(err.Error(), "deadline") {
		t.Errorf("got %v; want the duplicate error with the listing's deadline", err)
	}
}

// While duplicates block the gate, Create refuses at once (no wait for its deadline).
func TestCreateRefusedAtOnceOnDuplicates(t *testing.T) {
	s := &Store{opts: Options{OperationTimeout: time.Second}, unique: newIndexGate(), indexKick: make(chan struct{}, 1)}
	s.unique.invalidate(mongodriver.CommandError{Code: 11000, Message: "E11000 duplicate key: dup-key"})
	cols := &collections{}
	cols.ctx, cols.cancel = context.WithCancel(context.Background())
	defer cols.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	err := s.confirmUniqueKey(ctx, cols)
	if !errors.Is(err, store.ErrUnavailable) || !strings.Contains(err.Error(), "dup-key") {
		t.Errorf("got %v; want ErrUnavailable naming the duplicates", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("Create waited %s", took)
	}
	if ok, why := s.UniqueKeyConfirmed(); ok || why == nil {
		t.Errorf("UniqueKeyConfirmed = %t, %v", ok, why)
	}
}
