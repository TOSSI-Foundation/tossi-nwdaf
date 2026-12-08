// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ueprivate

// Reconciliation harness: ueprivate.Frequency
// and sessionrecon.Reconciler end to end against a simulated SMF. The SMF generates events at
// NWDAF times (gen) and counts them there; their timeStamp is gen + skew; delivery may be lost,
// delayed or duplicated; the counter is scraped every 15 s at a chosen phase, some scrapes failing.
// trustReconciliation is set (package tests only) to show what a trusted match would release.

import (
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sessionrecon"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

type rEvent struct {
	ue      int
	gen     time.Duration // offset from t0 (NWDAF clock) at which the SMF generates and counts it
	smf     string
	counted bool // the SMF counted it (false: a replayed/duplicated delivery)
	deliver bool
	delay   time.Duration
	ts      time.Duration // the SMF timeStamp, offset from t0
}

type rScenario struct {
	phase     time.Duration      // scrapes at t0 + phase + k*15s
	fail      [][2]time.Duration // scrape failures in [from, to)
	scraped   map[string]bool    // SMFs whose counter is scraped
	restartAt *time.Duration     // the SMF (smf-1) restarts: its counter starts from 0
	newID     bool               // with a new instance ID (as the SMF does: uuid.New per process)
	events    []rEvent
	base      float64 // counter value before the scenario (pre-history)
}

type rOutcome struct {
	released         FrequencyCounts
	stats            sessionrecon.Stats
	trueObs, trueAff int
	pending          int
	reconciledAtAll  bool
}

// pop: six UEs with two establishments 4 min apart (affected for T = 10 min), eight with one.
func pop(skew time.Duration) []rEvent {
	var out []rEvent
	add := func(ue int, gen time.Duration) {
		out = append(out, rEvent{ue: ue, gen: gen, smf: smf1, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: gen + skew})
	}
	for i := range 6 {
		add(i, 2*time.Minute+time.Duration(i)*time.Second)
		add(i, 6*time.Minute+time.Duration(i)*time.Second)
	}
	for i := 6; i < 14; i++ {
		add(i, 3*time.Minute+time.Duration(i)*time.Second)
	}
	return out
}

func runRecon(t *testing.T, sc rScenario) rOutcome {
	t.Helper()
	t0 := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	now := t0.Add(-time.Minute)
	f := NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, Now: func() time.Time { return now }})
	f.o.trustReconciliation = true
	if reconScenario {
		f.o.PastSkew = 5 * time.Second
	}
	f.CollectionState(true, t0.Add(-2*time.Minute))
	if _, err := f.Activate(dnnA, tenMin); err != nil {
		t.Fatal(err)
	}
	rec := sessionrecon.New(sessionrecon.Options{Grace: f.Grace()})
	if sc.scraped == nil {
		sc.scraped = map[string]bool{smf1: true}
	}
	if sc.base == 0 {
		sc.base = 100
	}
	type action struct {
		at time.Duration
		do func()
	}
	var acts []action
	for _, e := range sc.events {
		if !e.deliver {
			continue
		}
		e := e
		acts = append(acts, action{e.gen + e.delay, func() {
			f.ObserveEstablishment(Establishment{
				Subscription: "corr-" + e.smf, Producer: e.smf, SUPI: testids.SUPI(e.ue),
				DNN: dnnA, PDUSessionID: &pdu5, At: t0.Add(e.ts),
			})
		}})
	}
	failed := func(at time.Duration) bool {
		for _, w := range sc.fail {
			if at >= w[0] && at < w[1] {
				return true
			}
		}
		return false
	}
	values := func(at time.Duration) []sessionrecon.Sample {
		v := map[string]float64{}
		for smf := range sc.scraped {
			v[smf] = sc.base
		}
		restarted := sc.restartAt != nil && at >= *sc.restartAt
		if restarted {
			delete(v, smf1)
			id := smf1
			if sc.newID {
				id = "smf-1-new"
			}
			v[id] = 0
		}
		for _, e := range sc.events {
			if !e.counted || e.gen > at || !sc.scraped[e.smf] {
				continue
			}
			id := e.smf
			if e.smf == smf1 && restarted {
				if e.gen < *sc.restartAt {
					continue // counted by the previous process
				}
				if sc.newID {
					id = "smf-1-new"
				}
			}
			v[id]++
		}
		var out []sessionrecon.Sample
		for id, n := range v {
			out = append(out, sessionrecon.Sample{SMF: id, DNN: dnnA, Value: n})
		}
		return out
	}
	end := quarter + 10*time.Minute
	for at := -2*time.Minute + sc.phase; at <= end; at += 15 * time.Second {
		at := at
		acts = append(acts, action{at, func() {
			if failed(at) {
				rec.ObserveScrape(t0.Add(at), false, nil)
				return
			}
			rec.ObserveScrape(t0.Add(at), true, values(at))
		}})
	}
	var tgt sessionrecon.Target = reconTarget{f}
	if reconScenario {
		tgt = reconSMFTarget{reconTarget{f}}
	}
	subscribed := []string{smf1}
	for _, e := range sc.events {
		if !slices.Contains(subscribed, e.smf) {
			subscribed = append(subscribed, e.smf)
		}
	}
	if sc.restartAt != nil && sc.newID {
		subscribed = append(subscribed, smf1+"-new")
	}
	for at := time.Duration(0); at <= end; at += 30 * time.Second {
		acts = append(acts, action{at, func() {
			if reconScenario {
				f.SMFProducers(subscribed, now)
			}
			rec.Tick(now, tgt)
		}})
	}
	sort.SliceStable(acts, func(i, j int) bool { return acts[i].at < acts[j].at })
	for _, a := range acts {
		if n := t0.Add(a.at); n.After(now) {
			now = n
		}
		a.do()
	}
	var out rOutcome
	out.released = f.Released(dnnA, tenMin, t0, t0.Add(time.Hour))
	out.stats = rec.Stats()
	out.pending = len(f.PendingReconciliation())
	f.mu.Lock()
	for _, c := range f.closed {
		if c.start.Equal(t0) {
			_, out.reconciledAtAll = c.reconciled[dnnA]
		}
	}
	f.mu.Unlock()
	// Truth: every generated (counted) event, any SMF, by timestamp in [t0, t0+15m).
	per := map[int][]time.Duration{}
	for _, e := range sc.events {
		if e.counted && e.ts >= 0 && e.ts < quarter {
			per[e.ue] = append(per[e.ue], e.ts)
		}
	}
	for _, ts := range per {
		out.trueObs++
		sort.Slice(ts, func(i, j int) bool { return ts[i] < ts[j] })
		for k := 1; k < len(ts); k++ {
			if ts[k]-ts[k-1] < tenMin {
				out.trueAff++
				break
			}
		}
	}
	t.Logf("released windows %d affected %d observed %d withheld %d reasons %v | truth affected %d observed %d | recon %+v | pending %d reconciled %v",
		out.released.Windows, out.released.Affected, out.released.Observed, out.released.Withheld, out.released.Reasons,
		out.trueAff, out.trueObs, out.stats, out.pending, out.reconciledAtAll)
	return out
}

// reconScenario switches the reconciliation experiments on (PastSkew 5 s, per-SMF
// reconciliation with the producer set).
var reconScenario bool

// reconSMF2 is the second SMF of the test cases.
const reconSMF2 = "smf-2"

type reconSMFTarget struct{ reconTarget }

func (a reconSMFTarget) ReconcileSMF(dnn string, start time.Time, per map[string]int) bool {
	return a.f.ReconcileSMF(dnn, start, per)
}

type reconTarget struct{ f *Frequency }

func (a reconTarget) PendingReconciliation() []sessionrecon.Pending {
	var out []sessionrecon.Pending
	for _, p := range a.f.PendingReconciliation() {
		out = append(out, sessionrecon.Pending{DNN: p.DNN, Start: p.Start, End: p.End})
	}
	return out
}

func (a reconTarget) Reconcile(dnn string, start time.Time, n int) bool {
	return a.f.Reconcile(dnn, start, n)
}

func dur(d time.Duration) *time.Duration { return &d }

// correct: released equals the truth.
func correct(o rOutcome) bool {
	return o.released.Windows == 1 && o.released.Affected == o.trueAff && o.released.Observed == o.trueObs
}

func withheldFor(o rOutcome, reason string) bool {
	return o.released.Windows == 0 && o.released.Reasons[reason] == 1
}

// TestReconciliationScenarios runs the same cases with the experiments on.
func TestReconciliationScenarios(t *testing.T) {
	reconScenario = true
	t.Cleanup(func() { reconScenario = false })
	for _, tc := range reconCases() {
		t.Run(tc.name, func(t *testing.T) {
			o := runRecon(t, tc.sc())
			switch tc.name[:3] {
			case "S0 ", "S2a", "S5a", "S6a":
				if !correct(o) {
					t.Error("a correct window is no longer released (false withholding)")
				}
			case "S2c":
				t.Logf("caught only because the duplicate arrives 40 s late (past-timestamp): %v", o.released.Reasons)
			case "S2d":
				if o.released.Windows != 1 || correct(o) {
					t.Errorf("expected the limitation to remain (released and wrong): %+v", o.released)
				} else {
					t.Log("limitation remains: a prompt non-exact duplicate plus a loss is released with wrong figures")
				}
			case "S6c":
				if !withheldFor(o, reasonPastSkew) {
					t.Error("the backward clock is not caught")
				}
			case "S11":
				if !withheldFor(o, reasonSMFMismatch) {
					t.Errorf("the per-SMF mismatch is not caught: %v", o.released.Reasons)
				}
			case "S8 ":
				if !withheldFor(o, reasonProducerSet) {
					t.Error("the unscraped SMF is not caught")
				}
			default:
				if o.released.Windows != 0 {
					t.Error("released")
				}
			}
		})
	}
}

type reconCase struct {
	name string
	sc   func() rScenario
	want func(rOutcome) bool
	note string
}

func TestReconciliation(t *testing.T) {
	for _, tc := range reconCases() {
		t.Run(tc.name, func(t *testing.T) {
			o := runRecon(t, tc.sc())
			if !tc.want(o) {
				t.Errorf("expected: %s", tc.note)
			} else {
				t.Logf("as expected: %s", tc.note)
			}
		})
	}
}

func reconCases() []reconCase {
	const phase = 3 * time.Second
	return []reconCase{
		{
			"S0 clean, events away from boundaries", func() rScenario { return rScenario{phase: phase, events: pop(0)} },
			correct, "released, equal to the truth",
		},
		{"S1 event loss", func() rScenario {
			ev := pop(0)
			ev[len(ev)-1].deliver = false
			return rScenario{phase: phase, events: ev}
		}, func(o rOutcome) bool { return withheldFor(o, reasonFewerReceived) }, "fewer received: withheld"},
		{"S2a exact duplicate delivery", func() rScenario {
			ev := pop(0)
			d := ev[len(ev)-1]
			d.counted, d.delay = false, 40*time.Second
			return rScenario{phase: phase, events: append(ev, d)}
		}, correct, "dropped by the fingerprint, released correctly"},
		{"S2b loss + exact duplicate", func() rScenario {
			ev := pop(0)
			d := ev[len(ev)-1]
			d.counted, d.delay = false, 40*time.Second
			ev[len(ev)-2].deliver = false
			return rScenario{phase: phase, events: append(ev, d)}
		}, func(o rOutcome) bool { return withheldFor(o, reasonFewerReceived) }, "no longer cancel: withheld"},
		{
			"S2c loss + non-exact duplicate (timestamp +1 ms)", func() rScenario {
				ev := pop(0)
				d := ev[len(ev)-1]
				d.counted, d.delay, d.ts = false, 40*time.Second, d.ts+time.Millisecond
				ev[len(ev)-2].deliver = false
				return rScenario{phase: phase, events: append(ev, d)}
			}, func(o rOutcome) bool { return o.released.Windows == 1 && !correct(o) },
			"counters agree, the set is wrong: a trusted match would release wrong counts",
		},
		{
			"S2d loss + non-exact duplicate delivered within 1 s", func() rScenario {
				ev := pop(0)
				d := ev[len(ev)-1]
				d.counted, d.delay, d.ts = false, time.Second, d.ts+time.Millisecond
				ev[len(ev)-2].deliver = false
				return rScenario{phase: phase, events: append(ev, d)}
			}, func(o rOutcome) bool { return o.released.Windows == 1 && !correct(o) },
			"counters agree, the set is wrong; a prompt duplicate passes every timestamp check",
		},
		{"S3a counter reset, same ID, value goes down", func() rScenario {
			return rScenario{phase: phase, events: pop(0), restartAt: dur(8 * time.Minute)}
		}, func(o rOutcome) bool { return withheldFor(o, reasonReconciliationMissing) }, "reset: never reconciled"},
		{"S3b counter reset, same ID, climbs back above the start value", func() rScenario {
			ev := pop(0)
			for i := 12; i < 20; i++ { // eight more UEs after the restart
				ev = append(ev, rEvent{ue: i, gen: 10*time.Minute + time.Duration(i)*time.Second, smf: smf1, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: 10*time.Minute + time.Duration(i)*time.Second})
			}
			return rScenario{phase: phase, events: ev, restartAt: dur(8 * time.Minute), base: 2}
		}, func(o rOutcome) bool { return o.released.Windows == 0 }, "not detected as a reset; withheld only because the totals differ"},
		{"S4 SMF restart with a new instance ID", func() rScenario {
			return rScenario{phase: phase, events: pop(0), restartAt: dur(8 * time.Minute), newID: true}
		}, func(o rOutcome) bool { return withheldFor(o, reasonReconciliationMissing) }, "instance change: never reconciled"},
		{"S5a scrapes failing 2 min around the end boundary, counter quiet", func() rScenario {
			return rScenario{phase: phase, events: pop(0), fail: [][2]time.Duration{{quarter - time.Minute, quarter + time.Minute}}}
		}, correct, "still exact: released correctly"},
		{"S5b scrapes failing around the end boundary, an event 40 s before it", func() rScenario {
			ev := append(pop(0), rEvent{ue: 20, gen: quarter - 40*time.Second, smf: smf1, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: quarter - 40*time.Second})
			return rScenario{phase: phase, events: ev, fail: [][2]time.Duration{{quarter - time.Minute, quarter + time.Minute}}}
		}, func(o rOutcome) bool { return withheldFor(o, reasonReconciliationMissing) }, "busy: never reconciled"},
		{
			"S6a SMF clock +3 s (below the 5 s margin)", func() rScenario { return rScenario{phase: phase, events: pop(3 * time.Second)} },
			correct, "released correctly",
		},
		{
			"S6b SMF clock +7 s (ahead, above the margin)", func() rScenario { return rScenario{phase: phase, events: pop(7 * time.Second)} },
			func(o rOutcome) bool { return withheldFor(o, reasonFuture) }, "refused as future timestamps (FutureSkew 5 s): withheld",
		},
		{
			"S6c SMF clock -7 s (behind), an event 6.5 s after the end boundary, one loss", func() rScenario {
				ev := pop(-7 * time.Second)
				ev = append(ev, rEvent{ue: 20, gen: quarter + 6500*time.Millisecond, smf: smf1, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: quarter - 500*time.Millisecond})
				ev[len(ev)-2].deliver = false
				return rScenario{phase: 6 * time.Second, events: ev}
			}, func(o rOutcome) bool { return o.released.Windows == 1 && !correct(o) },
			"skew behind the SMF beyond the margin: the counter counts the event in the next window; with a loss the totals agree and the set is wrong",
		},
		{
			"S7 event 2 s before the end boundary", func() rScenario {
				ev := append(pop(0), rEvent{ue: 20, gen: quarter - 2*time.Second, smf: smf1, counted: true, deliver: true, delay: 3 * time.Second, ts: quarter - 2*time.Second})
				return rScenario{phase: phase, events: ev}
			}, func(o rOutcome) bool { return withheldFor(o, reasonReconciliationMissing) && o.stats.BoundaryBusy > 1 },
			"busy boundary: retried every tick, never reconciled",
		},
		{
			"S8 an SMF that is subscribed but not scraped, plus one loss", func() rScenario {
				ev := pop(0)
				ev = append(ev, rEvent{ue: 20, gen: 4 * time.Minute, smf: reconSMF2, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: 4 * time.Minute})
				ev[len(ev)-2].deliver = false
				return rScenario{phase: phase, events: ev}
			}, func(o rOutcome) bool { return o.released.Windows == 1 && !correct(o) },
			"the per-DNN total mixes SMFs: an unscraped SMF and a loss cancel",
		},
		{
			"S11 two scraped SMFs: a loss at one, a prompt non-exact duplicate at the other", func() rScenario {
				ev := pop(0)
				other := rEvent{ue: 20, gen: 4 * time.Minute, smf: reconSMF2, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: 4 * time.Minute}
				dup := other
				dup.counted, dup.delay, dup.ts = false, time.Second, dup.ts+time.Millisecond
				ev = append(ev, other, dup)
				ev[len(pop(0))-1].deliver = false
				return rScenario{phase: phase, events: ev, scraped: map[string]bool{smf1: true, reconSMF2: true}}
			}, func(o rOutcome) bool { return o.released.Windows == 1 && !correct(o) },
			"per-DNN totals agree across SMFs, the set is wrong",
		},
		{
			"15 UEs, one establishment each, burst at the window start", func() rScenario {
				var ev []rEvent
				for i := range 15 {
					g := time.Duration(i) * time.Second
					ev = append(ev, rEvent{ue: i, gen: g, smf: smf1, counted: true, deliver: true, delay: 200 * time.Millisecond, ts: g})
				}
				return rScenario{phase: phase, events: ev}
			}, func(o rOutcome) bool { return withheldFor(o, reasonReconciliationMissing) && o.trueAff == 0 },
			"start boundary busy: never reconciled; and no UE could be affected",
		},
		{"S10 delivery delayed beyond the grace", func() rScenario {
			ev := append(pop(0), rEvent{ue: 20, gen: 14 * time.Minute, smf: smf1, counted: true, deliver: true, delay: 3 * time.Minute, ts: 14 * time.Minute})
			return rScenario{phase: phase, events: ev}
		}, func(o rOutcome) bool { return o.released.Windows == 0 && o.released.Reasons[reasonLate] == 1 }, "late event: withheld"},
	}
}

// TestFailedScrapeHidesSameIDReset: equal values on both sides of a boundary are read as "no
// event near it"; with failed scrapes in between, a reset of a counter that keeps its series (same
// labels) and climbs back to the same value is invisible. The SMF prevents it only because the
// instance ID (a label) changes per process.
func TestFailedScrapeHidesSameIDReset(t *testing.T) {
	b := time.Date(2026, 11, 29, 9, 15, 0, 0, time.UTC)
	r := sessionrecon.New(sessionrecon.Options{})
	s := func(at time.Duration, v float64) {
		r.ObserveScrape(b.Add(at), true, []sessionrecon.Sample{{SMF: smf1, DNN: dnnA, Value: v}})
	}
	s(-15*time.Minute-10*time.Second, 0)
	s(-15*time.Minute+10*time.Second, 0)
	s(-10*time.Second, 10)
	r.ObserveScrape(b.Add(5*time.Second), false, nil) // restart at b, 10 new events, scrapes failing
	s(30*time.Second, 10)
	n, why := r.Count(dnnA, b.Add(-15*time.Minute), b)
	t.Logf("count %d why %q (10 events before b and 10 after it, read as an exact boundary)", n, why)
	if why != "" || n != 10 {
		t.Fatalf("unexpected: %d %q", n, why)
	}
}
