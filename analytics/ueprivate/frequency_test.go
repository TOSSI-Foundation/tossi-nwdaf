// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ueprivate

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

const (
	dnnA    = "internet"
	tenMin  = 10 * time.Minute
	quarter = 15 * time.Minute
)

// pdu5 is the PDU session ID of the test establishments; corr1 the test subscription.
var pdu5 = 5

const (
	corr1 = "corr-1"
	smf1  = "smf-1"
)

// ev is an establishment with the test subscription and SMF.
func ev(supi, dnn string, at time.Time) Establishment {
	return Establishment{Subscription: corr1, Producer: smf1, SUPI: supi, DNN: dnn, PDUSessionID: &pdu5, At: at}
}

// fx is a Frequency on a manual clock that starts one minute before a window, so that the window
// at t0 is the first complete one.
type fx struct {
	f   *Frequency
	now time.Time
	t0  time.Time
}

func newFx(t *testing.T) *fx {
	t.Helper()
	t0 := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	x := &fx{t0: t0, now: t0.Add(-time.Minute)}
	x.f = x.prime(NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, Now: func() time.Time { return x.now }}))
	return x
}

// prime trusts the reconciliation (package tests only) and reports the SMF collection complete
// from before t0.
func (x *fx) prime(f *Frequency) *Frequency {
	f.o.trustReconciliation = true
	f.CollectionState(true, x.t0.Add(-2*time.Minute))
	return f
}

func (x *fx) at(d time.Duration) time.Time { return x.t0.Add(d) }

// est observes an establishment of UE i at offset d from t0, with the clock at that time.
func (x *fx) est(i int, d time.Duration) {
	if x.now.Before(x.at(d)) {
		x.now = x.at(d)
	}
	x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnA, x.at(d)))
}

// closeAndAttest moves the clock past the grace of the window at offset w and reconciles it with
// an SMF count equal to the establishments received.
func (x *fx) closeAndAttest(w time.Duration) { x.closeWith(w, 0) }

// closeWith closes the window at offset w and reconciles it with the received count + delta.
func (x *fx) closeWith(w time.Duration, delta int) {
	x.now = x.at(w + quarter + 3*time.Minute)
	n, _ := x.f.Establishments(dnnA, x.at(w))
	x.f.Reconcile(dnnA, x.at(w), n+delta)
}

// activate makes ten minutes the Periodic Time of dnnA.
func activate(t *testing.T, f *Frequency) func() {
	t.Helper()
	rel, err := f.Activate(dnnA, tenMin)
	if err != nil {
		t.Fatal(err)
	}
	return rel
}

// population: aff UEs with two establishments 4 min apart, ok UEs with one or with two 12 min apart.
func (x *fx) population(aff, ok int) {
	for i := range aff {
		x.est(i, time.Minute)
		x.est(i, 5*time.Minute)
	}
	for i := aff; i < aff+ok; i++ {
		x.est(i, time.Minute)
		if i%2 == 0 {
			x.est(i, 13*time.Minute)
		}
	}
}

func TestFrequencyReleasesWholeCompleteWindowsWithK(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 7)
	x.closeAndAttest(0)
	c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
	if c.Affected != 6 || c.Observed != 13 || c.Windows != 1 || c.Withheld != 0 {
		t.Fatalf("%+v", c)
	}
	if !c.Start.Equal(x.at(0)) || !c.End.Equal(x.at(quarter)) {
		t.Errorf("window %v-%v", c.Start, c.End)
	}
	if other := x.f.Released(dnnA, 20*time.Minute, x.at(0), x.at(time.Hour)); other.Windows != 0 || other.Observed != 0 {
		t.Errorf("another T shares the counts: %+v", other)
	}
}

func TestFrequencyKGuardBothSides(t *testing.T) {
	for name, c := range map[string][2]int{"4 affected": {4, 9}, "4 not affected": {9, 4}} {
		x := newFx(t)
		activate(t, x.f)
		x.population(c[0], c[1])
		x.closeAndAttest(0)
		got := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
		if got.Windows != 0 || got.Affected != 0 || got.Suppressed != 1 {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

func TestFrequencyIntervalRule(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	// 5 flagged: 9 min 59 s apart; 5 not: exactly 10 min apart (not closer than T); duplicates
	// (equal timestamps) and out-of-order arrivals.
	for i := range 5 {
		x.est(i, 3*time.Minute)
		x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnA, x.at(3*time.Minute))) // duplicate
		x.est(i, 12*time.Minute+59*time.Second)
	}
	for i := 5; i < 10; i++ {
		x.est(i, 12*time.Minute)
		x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnA, x.at(2*time.Minute))) // out of order, 10 min before
	}
	x.closeAndAttest(0)
	c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
	if c.Affected != 5 || c.Observed != 10 {
		t.Fatalf("%+v", c)
	}
	if s := x.f.Stats(); s.Duplicates != 5 {
		t.Errorf("duplicates %d", s.Duplicates)
	}
	if n, ok := x.f.Establishments(dnnA, x.at(0)); !ok || n != 20 {
		t.Errorf("establishments %d %v, want 20 (duplicates not counted)", n, ok)
	}
}

func TestFrequencyToleranceIsConfiguration(t *testing.T) {
	x := newFx(t)
	x.f = x.prime(NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, Tolerance: 0.5, Now: func() time.Time { return x.now }}))
	activate(t, x.f)
	for i := range 5 { // 4 min apart: below 5 min (T x 0.5)
		x.est(i, time.Minute)
		x.est(i, 5*time.Minute)
	}
	for i := 5; i < 10; i++ { // 6 min apart: above 5 min
		x.est(i, time.Minute)
		x.est(i, 7*time.Minute)
	}
	x.closeAndAttest(0)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Affected != 5 || c.Observed != 10 {
		t.Fatalf("%+v", c)
	}
}

func TestFrequencyNoCrossWindowComparison(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	for i := range 10 { // 2 min apart, across the boundary at 15 min
		x.est(i, 14*time.Minute)
		x.est(i, 16*time.Minute)
	}
	x.closeAndAttest(0)
	x.closeAndAttest(quarter)
	c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
	if c.Affected != 0 {
		t.Fatalf("a pair across windows was compared: %+v", c)
	}
}

func TestFrequencyGraceAndLateEvents(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6)
	// Within grace: an establishment of the first window arriving 1 min after its end counts.
	x.now = x.at(quarter + time.Minute)
	x.f.ObserveEstablishment(ev(testids.SUPI(20), dnnA, x.at(14*time.Minute)))
	x.closeAndAttest(0)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Observed != 13 || c.Windows != 1 {
		t.Fatalf("grace: %+v", c)
	}
	// After grace: the window is withheld from then on (condition 6).
	x.f.ObserveEstablishment(ev(testids.SUPI(21), dnnA, x.at(14*time.Minute)))
	c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
	if c.Windows != 0 || c.Withheld != 1 || c.Reasons[reasonLate] != 1 || x.f.Stats().Late != 1 {
		t.Fatalf("late: %+v %+v", c, x.f.Stats())
	}
}

func TestFrequencyFutureTimestampMarksTheWindow(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6)
	x.f.ObserveEstablishment(ev(testids.SUPI(30), dnnA, x.now.Add(time.Minute)))
	x.closeAndAttest(0)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Windows != 0 || c.Reasons[reasonFuture] != 1 {
		t.Fatalf("%+v", c)
	}
}

func TestFrequencyCompletenessIsFailClosed(t *testing.T) {
	cases := map[string]struct {
		step func(x *fx)
		why  string
	}{
		"no reconciliation":  {func(x *fx) { x.now = x.at(quarter + 3*time.Minute) }, reasonReconciliationMissing},
		"fewer received":     {func(x *fx) { x.closeWith(0, 1) }, reasonFewerReceived},
		"more received":      {func(x *fx) { x.closeWith(0, -1) }, reasonMoreReceived},
		"match not trusted":  {func(x *fx) { x.f.o.trustReconciliation = false; x.closeAndAttest(0) }, reasonUnverified},
		"collection unknown": {func(x *fx) { x.f.trans = nil; x.closeAndAttest(0) }, reasonCollection},
		"collection gap": {func(x *fx) {
			x.f.CollectionState(false, x.at(7*time.Minute))
			x.f.CollectionState(true, x.at(8*time.Minute))
			x.closeAndAttest(0)
		}, reasonCollection},
		"collection down in the grace": {func(x *fx) {
			x.f.CollectionState(false, x.at(quarter+time.Minute))
			x.f.CollectionState(true, x.at(quarter+90*time.Second))
			x.closeAndAttest(0)
		}, reasonCollection},
		"SMF restart": {func(x *fx) {
			x.closeAndAttest(0)
			x.f.MarkIncomplete(x.at(7*time.Minute), x.at(8*time.Minute), reasonSMFRestart)
		}, reasonSMFRestart},
		"collection gap marked while open": {func(x *fx) {
			x.f.MarkIncomplete(x.at(4*time.Minute), x.at(5*time.Minute), reasonCollectionGap)
			x.closeAndAttest(0)
		}, reasonCollectionGap},
	}
	for name, tc := range cases {
		x := newFx(t)
		activate(t, x.f)
		x.population(6, 6)
		tc.step(x)
		c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
		if c.Windows != 0 || c.Affected != 0 || c.Withheld != 1 || c.Reasons[tc.why] != 1 {
			t.Errorf("%s: %+v", name, c)
		}
	}
	// Control: a change after the grace does not touch the closed window.
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6)
	x.closeAndAttest(0)
	x.f.CollectionState(false, x.now)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Windows != 1 {
		t.Errorf("control: %+v", c)
	}
}

// TestFrequencyDeliveryAnomalies: duplicates, a re-report, a missing notification, out-of-order
// and delayed delivery, each against an independent SMF count of the distinct establishments.
func TestFrequencyDeliveryAnomalies(t *testing.T) {
	const distinct = 18 // the population: 6 x 2 + 6 x 1 distinct establishments
	for name, tc := range map[string]struct {
		extra    func(x *fx)
		released bool
		why      string
	}{
		"resend of the latest establishment: dropped": {func(x *fx) {
			x.f.ObserveEstablishment(ev(testids.SUPI(0), dnnA, x.at(5*time.Minute)))
		}, true, ""},
		// A resend of an older establishment: the per-UE state keeps only the latest time, but the
		// window's fingerprint set recognises the exact duplicate and drops it.
		"resend of an older establishment: dropped by the fingerprint": {func(x *fx) {
			x.f.ObserveEstablishment(ev(testids.SUPI(0), dnnA, x.at(time.Minute)))
		}, true, ""},
		"re-report with a new timestamp (SMF restart)": {func(x *fx) {
			x.now = x.at(10 * time.Minute)
			x.f.ObserveEstablishment(ev(testids.SUPI(7), dnnA, x.at(9*time.Minute)))
		}, false, reasonMoreReceived},
		"out of order within the window": {func(x *fx) {}, true, ""},
		"delayed within the grace": {func(x *fx) {
			x.now = x.at(quarter + time.Minute)
		}, true, ""},
		"delayed beyond the grace": {func(x *fx) {
			x.now = x.at(quarter + 3*time.Minute)
			x.f.ObserveEstablishment(ev(testids.SUPI(40), dnnA, x.at(14*time.Minute)))
		}, false, reasonLate},
	} {
		x := newFx(t)
		activate(t, x.f)
		for i := range 6 { // out of order: the later establishment first
			x.est(i, 5*time.Minute)
			x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnA, x.at(time.Minute)))
		}
		for i := 6; i < 12; i++ {
			x.est(i, 6*time.Minute)
		}
		tc.extra(x)
		x.now = x.at(quarter + 3*time.Minute)
		x.f.Reconcile(dnnA, x.at(0), distinct)
		c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
		if (c.Windows == 1) != tc.released || (tc.why != "" && c.Reasons[tc.why] != 1) {
			t.Errorf("%s: %+v", name, c)
		}
		if tc.released && (c.Affected != 6 || c.Observed != 12) {
			t.Errorf("%s: counts %+v", name, c)
		}
	}
	// A missing notification: the SMF counted one more.
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6)
	x.closeWith(0, 1)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Windows != 0 || c.Reasons[reasonFewerReceived] != 1 {
		t.Errorf("missing: %+v", c)
	}
}

func TestFrequencyFirstWindowAndSaturation(t *testing.T) {
	x := newFx(t)
	x.now = x.at(time.Minute) // the process starts inside the window at t0
	x.f = x.prime(NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, Now: func() time.Time { return x.now }}))
	activate(t, x.f)
	x.population(6, 6)
	x.closeAndAttest(0)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Windows != 0 || c.Reasons[reasonIncompleteWindow] != 1 {
		t.Errorf("first window: %+v", c)
	}

	y := newFx(t)
	y.f = y.prime(NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, MaxUEs: 10, Now: func() time.Time { return y.now }}))
	activate(t, y.f)
	y.population(6, 6)
	y.closeAndAttest(0)
	if c := y.f.Released(dnnA, tenMin, y.at(0), y.at(time.Hour)); c.Windows != 0 || y.f.Stats().Saturated == 0 {
		t.Errorf("saturated: %+v", c)
	}
}

func TestFrequencyPeriodRules(t *testing.T) {
	x := newFx(t)
	for _, bad := range []time.Duration{0, -time.Minute, quarter + time.Second} {
		if _, err := x.f.Activate(dnnA, bad); !errors.Is(err, ErrPeriod) {
			t.Errorf("T %v: %v", bad, err)
		}
	}
	rel1 := activate(t, x.f)
	rel2 := activate(t, x.f) // the same T is shared
	if _, err := x.f.Activate(dnnA, 5*time.Minute); !errors.Is(err, ErrPeriodConflict) {
		t.Fatalf("a different T: %v", err)
	}
	rel1()
	rel1() // idempotent
	if _, err := x.f.Activate(dnnA, 5*time.Minute); !errors.Is(err, ErrPeriodConflict) {
		t.Fatalf("still in use by the second subscription: %v", err)
	}
	rel2()
	rel3, err := x.f.Activate(dnnA, 5*time.Minute)
	if err != nil {
		t.Fatalf("free again: %v", err)
	}
	rel3()
}

func TestFrequencyActivationOnlyFromTheNextWindow(t *testing.T) {
	x := newFx(t)
	x.now = x.at(time.Second) // the first window is open (complete) before T is active
	x.f.ObserveEstablishment(ev(testids.SUPI(99), "other", x.at(time.Second)))
	activate(t, x.f)
	x.population(6, 6)
	if n := len(x.f.open[len(x.f.open)-1].ues); n != 0 {
		t.Fatalf("%d UE records kept for a DNN not evaluated in this window (data minimisation)", n)
	}
	x.closeAndAttest(0)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Observed != 0 || c.Windows != 0 {
		t.Fatalf("activated mid-window but evaluated: %+v", c)
	}
	for i := range 12 { // next window: evaluated
		x.est(i, quarter+time.Minute)
		if i < 6 {
			x.est(i, quarter+2*time.Minute)
		}
	}
	x.closeAndAttest(quarter)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Windows != 1 || c.Affected != 6 {
		t.Fatalf("next window: %+v", c)
	}
}

func TestFrequencyReleaseDropsTheDNNFromOpenWindows(t *testing.T) {
	x := newFx(t)
	rel := activate(t, x.f)
	x.population(6, 6)
	rel()
	x.closeAndAttest(0)
	if c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)); c.Observed != 0 {
		t.Fatalf("%+v", c)
	}
}

func TestFrequencyKeepsNoIdentity(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6)
	w := x.f.open[len(x.f.open)-1]
	key := w.key
	for p := range w.ues {
		if fmt.Sprintf("%x", p[:]) == testids.SUPI(0) {
			t.Fatal("a SUPI used as a key")
		}
	}
	x.closeAndAttest(0)
	x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)) // advances: closes the window
	if w.ues != nil {
		t.Error("per-UE records outlive the window")
	}
	for _, b := range key {
		if b != 0 {
			t.Fatal("the window key outlives the window")
		}
	}
	if _, ok := x.f.Establishments(dnnA, x.at(0)); !ok {
		t.Error("the aggregate count is gone")
	}
}

// --- Duplicate fingerprints ----------------------------------------------------------------------

func TestFingerprintDropsExactDuplicatesOnly(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.now = x.at(10 * time.Minute)
	base := ev(testids.SUPI(1), dnnA, x.at(time.Minute+123456789))
	x.f.ObserveEstablishment(base)
	x.f.ObserveEstablishment(base) // exact duplicate (any batch, any arrival time)
	if s := x.f.Stats(); s.Duplicates != 1 {
		t.Fatalf("duplicates %d", s.Duplicates)
	}
	// Distinct legitimate events, each differing in one identity field, are all kept.
	other := 6
	distinct := []Establishment{
		{Subscription: corr1, Producer: smf1, SUPI: testids.SUPI(1), DNN: dnnA, PDUSessionID: &pdu5, At: base.At.Add(time.Nanosecond)}, // a re-establishment 1 ns later (or a restart re-report)
		{Subscription: corr1, Producer: smf1, SUPI: testids.SUPI(1), DNN: dnnA, PDUSessionID: &other, At: base.At},                     // another session of the UE
		{Subscription: corr1, Producer: "smf-2", SUPI: testids.SUPI(1), DNN: dnnA, PDUSessionID: &pdu5, At: base.At},                   // another SMF
		{Subscription: corr1, Producer: smf1, SUPI: testids.SUPI(2), DNN: dnnA, PDUSessionID: &pdu5, At: base.At},                      // another UE
	}
	for _, e := range distinct {
		x.f.ObserveEstablishment(e)
	}
	if s := x.f.Stats(); s.Duplicates != 1 {
		t.Fatalf("a distinct event was merged: duplicates %d", s.Duplicates)
	}
	// The same event delivered on another NWDAF subscription to the same SMF is the same event
	// (the subscription is not part of the event's identity: two legitimate events differ in
	// SMF, UE, session ID or timestamp).
	x.f.ObserveEstablishment(Establishment{Subscription: "corr-2", Producer: smf1, SUPI: testids.SUPI(1), DNN: dnnA, PDUSessionID: &pdu5, At: base.At})
	if s := x.f.Stats(); s.Duplicates != 2 {
		t.Fatalf("the same event on another subscription was counted again: duplicates %d", s.Duplicates)
	}
	x.now = x.at(quarter + 3*time.Minute)
	if n, _ := x.f.Establishments(dnnA, x.at(0)); n != 5 {
		t.Errorf("establishments %d, want 5 (1 + 4 distinct)", n)
	}
}

func TestFingerprintNeedsTheFullIdentity(t *testing.T) {
	pid := 5
	full := Establishment{Subscription: "c", Producer: "s", SUPI: testids.SUPI(1), DNN: dnnA, PDUSessionID: &pid}
	for name, mut := range map[string]func(e *Establishment){
		"no subscription":    func(e *Establishment) { e.Subscription = "" },
		"no SMF":             func(e *Establishment) { e.Producer = "" },
		"no SUPI":            func(e *Establishment) { e.SUPI = "" },
		"no DNN":             func(e *Establishment) { e.DNN = "" },
		"no PDU session ID":  func(e *Establishment) { e.PDUSessionID = nil },
		"no timestamp (now)": func(e *Establishment) { e.At = time.Time{} },
	} {
		x := newFx(t)
		activate(t, x.f)
		x.population(6, 6)
		e := full
		e.At = x.at(5 * time.Minute)
		mut(&e)
		x.f.ObserveEstablishment(e)
		x.closeAndAttest(0)
		c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
		if c.Windows != 0 || c.Reasons[reasonIdentityMissing] != 1 || x.f.Stats().IdentityMissing != 1 {
			t.Errorf("%s: %+v", name, c)
		}
	}
}

func TestFingerprintAcrossTheWindowBoundary(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	last := ev(testids.SUPI(1), dnnA, x.at(quarter-time.Nanosecond)) // the last instant of window 0
	first := ev(testids.SUPI(1), dnnA, x.at(quarter))                // the first of window 1
	x.now = x.at(time.Minute)
	x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)) // opens window 0 (windows open as time passes)
	x.now = x.at(quarter + time.Minute)                  // window 1 open, window 0 in its grace
	x.f.ObserveEstablishment(last)
	x.f.ObserveEstablishment(first)
	x.f.ObserveEstablishment(last) // a duplicate of window 0's event, during its grace
	if s := x.f.Stats(); s.Duplicates != 1 {
		t.Fatalf("duplicates %d", s.Duplicates)
	}
	x.now = x.at(2*quarter + 3*time.Minute)
	n0, _ := x.f.Establishments(dnnA, x.at(0))
	n1, _ := x.f.Establishments(dnnA, x.at(quarter))
	if n0 != 1 || n1 != 1 {
		t.Errorf("window 0: %d, window 1: %d; want 1 and 1", n0, n1)
	}
}

func TestFingerprintKeysRotatePerWindow(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.now = x.at(time.Minute)
	x.f.ObserveEstablishment(ev(testids.SUPI(1), dnnA, x.at(time.Minute)))
	w0 := x.f.open[len(x.f.open)-1]
	x.now = x.at(quarter + time.Minute)
	x.f.ObserveEstablishment(ev(testids.SUPI(1), dnnA, x.at(quarter+time.Minute)))
	w1 := x.f.open[len(x.f.open)-1]
	if w0 == w1 || string(w0.fpKey) == string(w1.fpKey) || string(w1.fpKey) == string(w1.key) {
		t.Fatal("fingerprint keys not fresh per window, or shared with the pseudonym key")
	}
	same := ev(testids.SUPI(1), dnnA, x.at(time.Minute))
	if fingerprint(w0.fpKey, same) == fingerprint(w1.fpKey, same) {
		t.Fatal("the same event gives the same fingerprint in two windows")
	}
	k0 := w0.fpKey
	x.now = x.at(quarter + 3*time.Minute)
	x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)) // closes window 0
	if w0.fps != nil {
		t.Error("fingerprints outlive the window")
	}
	for _, b := range k0 {
		if b != 0 {
			t.Fatal("the fingerprint key outlives the window")
		}
	}
}

func TestFingerprintCapacityWithholdsTheWindow(t *testing.T) {
	x := newFx(t)
	x.f = x.prime(NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, MaxFingerprints: 12, Now: func() time.Time { return x.now }}))
	activate(t, x.f)
	x.population(6, 6) // 18 establishments: more than 12 fingerprints
	x.closeAndAttest(0)
	c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
	if c.Windows != 0 || c.Reasons[reasonFingerprintFull] != 1 || x.f.Stats().FingerprintFull == 0 {
		t.Fatalf("%+v %+v", c, x.f.Stats())
	}
}

func TestFingerprintLeaksNothing(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6)
	x.f.ObserveEstablishment(ev(testids.SUPI(0), dnnA, x.at(time.Minute))) // a duplicate
	x.closeAndAttest(0)
	out := fmt.Sprintf("%+v %+v %v", x.f.Stats(), x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)), x.f.PendingReconciliation())
	for i := range 12 {
		if strings.Contains(out, testids.SUPI(i)[len("imsi-"):]) {
			t.Fatal("a SUPI in the exported state (not printed)")
		}
	}
}

// TestFingerprintFieldBoundaries: field lists that concatenate to the same text (SMF "ab" with
// subscription "c", SMF "a" with "bc") are distinct events.
func TestFingerprintFieldBoundaries(t *testing.T) {
	key := make([]byte, 32)
	at := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	a := Establishment{Producer: "ab", Subscription: "c", SUPI: testids.SUPI(1), DNN: dnnA, PDUSessionID: &pdu5, At: at}
	b := a
	b.Producer, b.Subscription = "a", "bc"
	if fingerprint(key, a) == fingerprint(key, b) {
		t.Fatal("distinct field lists share a fingerprint")
	}
}
