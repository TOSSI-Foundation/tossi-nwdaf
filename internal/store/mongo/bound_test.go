// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// A heavily loaded host can stall for seconds at a time: no process on it runs for that
// time. A latency bound checked there would fail on the host, not on the store. The
// helpers below measure the stalls separately and judge a call's duration so that:
//   - without a stall the bound is exactly deadline + margin;
//   - only stall time after the deadline, which delayed the return itself, can excuse an
//     overrun, and never more than a fixed cap;
//   - an overrun the stalls do not cover fails;
//   - an overrun that would need more than the cap is inconclusive, never a pass.

// interval is a stretch of wall-clock time.
type interval struct{ from, to time.Time }

// stallMeter records the stretches in which this process was not scheduled, as the
// overshoots of short sleeps in a goroutine of its own.
type stallMeter struct {
	quit, done chan struct{}
	mu         sync.Mutex
	stalls     []interval
}

const (
	stallStep = 10 * time.Millisecond
	// stallFloor ignores overshoots of ordinary timer and -race jitter.
	stallFloor = 20 * time.Millisecond
)

func startStallMeter() *stallMeter {
	m := &stallMeter{quit: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(m.done)
		for {
			begin := time.Now()
			select {
			case <-m.quit:
				return
			case <-time.After(stallStep):
			}
			end := time.Now()
			if end.Sub(begin)-stallStep > stallFloor {
				m.mu.Lock()
				m.stalls = append(m.stalls, interval{begin.Add(stallStep), end})
				m.mu.Unlock()
			}
		}
	}()
	return m
}

// stop ends the measurement and returns the stalls seen.
func (m *stallMeter) stop() []interval {
	close(m.quit)
	<-m.done
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stalls
}

// overlap is the time stalls cover within w.
func overlap(stalls []interval, w interval) time.Duration {
	var d time.Duration
	for _, s := range stalls {
		from, to := s.from, s.to
		if from.Before(w.from) {
			from = w.from
		}
		if to.After(w.to) {
			to = w.to
		}
		if to.After(from) {
			d += to.Sub(from)
		}
	}
	return d
}

type verdict int

const (
	withinBound verdict = iota
	overrun
	inconclusive
)

func (v verdict) String() string {
	return [...]string{"within bound", "OVERRUN", "INCONCLUSIVE"}[v]
}

// latencyBound is the limit for one call: it must return within Deadline + Margin, and
// at most MaxAllowance of measured stall time after the deadline may extend that.
type latencyBound struct {
	Deadline, Margin, MaxAllowance time.Duration
}

// judgement is the outcome of a check, with the measured values kept apart.
type judgement struct {
	Verdict verdict
	Elapsed time.Duration
	// StallAfterDeadline is the stall time measured between the deadline and the
	// return; StallTotal is all stall time during the call.
	StallAfterDeadline, StallTotal time.Duration
	// Allowance is how much of the stall time the verdict used (at most MaxAllowance).
	Allowance time.Duration
}

func (j judgement) String() string {
	return fmt.Sprintf("%s: elapsed %s, stalls %s (%s after the deadline), allowance used %s",
		j.Verdict, j.Elapsed.Round(time.Millisecond), j.StallTotal.Round(time.Millisecond),
		j.StallAfterDeadline.Round(time.Millisecond), j.Allowance.Round(time.Millisecond))
}

// judge decides a call that started at start and took elapsed.
func (b latencyBound) judge(start time.Time, elapsed time.Duration, stalls []interval) judgement {
	j := judgement{
		Elapsed:            elapsed,
		StallTotal:         overlap(stalls, interval{start, start.Add(elapsed)}),
		StallAfterDeadline: overlap(stalls, interval{start.Add(b.Deadline), start.Add(elapsed)}),
	}
	over := elapsed - b.Deadline - b.Margin
	switch {
	case over <= 0:
		j.Verdict = withinBound
	case over > j.StallAfterDeadline:
		j.Verdict = overrun
	case over > b.MaxAllowance:
		j.Verdict = inconclusive
	default:
		j.Verdict, j.Allowance = withinBound, over
	}
	return j
}

// timeCall runs call with a context bounded by b.Deadline and judges its duration. An
// inconclusive measurement is repeated, up to attempts times in all; the last judgement
// and error are returned.
func timeCall(b latencyBound, attempts int, call func(context.Context) error) (judgement, error) {
	var j judgement
	var err error
	for range attempts {
		ctx, cancel := context.WithTimeout(context.Background(), b.Deadline)
		meter := startStallMeter()
		start := time.Now()
		err = call(ctx)
		elapsed := time.Since(start)
		stalls := meter.stop()
		cancel()
		if j = b.judge(start, elapsed, stalls); j.Verdict != inconclusive {
			break
		}
	}
	return j, err
}

// checkBound reports a judgement on t: an overrun fails, an inconclusive one is returned
// for the caller to report as a skip once its other checks have run.
func checkBound(t *testing.T, name string, j judgement) (inconclusiveResult bool) {
	t.Helper()
	switch j.Verdict {
	case overrun:
		t.Errorf("%s: %s", name, j)
	case inconclusive:
		t.Logf("%s: %s", name, j)
		return true
	default:
		t.Logf("%s: %s", name, j)
	}
	return false
}

func TestJudge(t *testing.T) {
	t0 := time.Date(2026, 10, 16, 12, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	b := latencyBound{Deadline: ms(2000), Margin: ms(500), MaxAllowance: ms(1000)}
	cases := []struct {
		name    string
		elapsed int
		stalls  []interval
		want    verdict
	}{
		{"no stall, at the original limit", 2500, nil, withinBound},
		{"no stall, just over the original limit", 2501, nil, overrun},
		{"no stall, hang", 60000, nil, overrun},
		{"stall before the deadline does not excuse", 3000, []interval{{at(0), at(1900)}}, overrun},
		{"stall after the deadline covers the overrun", 3000, []interval{{at(2100), at(2700)}}, withinBound},
		{"stall after the deadline covers only part", 3000, []interval{{at(2100), at(2300)}}, overrun},
		{"stall straddling the deadline counts only after it", 3000, []interval{{at(1000), at(2400)}}, overrun},
		{"overrun beyond the cap is inconclusive", 4000, []interval{{at(2000), at(4000)}}, inconclusive},
		{"hang with a long stall is never a pass", 60000, []interval{{at(2000), at(60000)}}, inconclusive},
		{"hang with a short stall fails", 60000, []interval{{at(2000), at(5000)}}, overrun},
	}
	for _, tc := range cases {
		j := b.judge(t0, ms(tc.elapsed), tc.stalls)
		if j.Verdict != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, j, tc.want)
		}
		if j.Allowance > b.MaxAllowance {
			t.Errorf("%s: allowance %s above the cap", tc.name, j.Allowance)
		}
	}
}

// TestTimeCallCatchesHang: a call that ignores its context and runs far past the deadline
// is never judged within bound, whatever the host does meanwhile: passing would need an
// allowance above the cap.
func TestTimeCallCatchesHang(t *testing.T) {
	b := latencyBound{Deadline: 100 * time.Millisecond, Margin: 50 * time.Millisecond, MaxAllowance: 100 * time.Millisecond}
	j, err := timeCall(b, 1, func(context.Context) error { time.Sleep(600 * time.Millisecond); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if j.Verdict == withinBound {
		t.Fatalf("a 600 ms hang was judged within a 100 ms deadline: %s", j)
	}
	t.Log(j)
}
