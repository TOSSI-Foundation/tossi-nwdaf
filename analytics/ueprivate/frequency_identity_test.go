// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package ueprivate

// An event's identity is event type, SMF NF instance, UE, DNN, PDU
// session ID and the SMF's timestamp; the NWDAF subscription it arrived on is a delivery
// identity, not part of it. The SMF notification carries no incarnation, so none is assumed.
// All identities are synthetic (testids).

import (
	"reflect"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

const corr2 = "corr-2" // a second NWDAF subscription to the same SMF

// on is ev delivered on the NWDAF subscription corr.
func on(corr, supi, dnn string, at time.Time) Establishment {
	e := ev(supi, dnn, at)
	e.Subscription = corr
	return e
}

// released runs a population of 12 UEs (6 UEs with two establishments 4 min apart, 6 others)
// delivered on each of the given subscriptions, in interleaved order, and returns the released
// figures of the first window.
func released(t *testing.T, subs ...string) (FrequencyCounts, FrequencyStats, int) {
	t.Helper()
	x := newFx(t)
	activate(t, x.f)
	events := 0
	deliver := func(i int, d time.Duration) {
		events++
		if x.now.Before(x.at(d)) {
			x.now = x.at(d)
		}
		for _, c := range subs {
			x.f.ObserveEstablishment(on(c, testids.SUPI(i), dnnA, x.at(d)))
		}
	}
	for i := range 6 {
		deliver(i, time.Minute)
		deliver(i, 5*time.Minute)
	}
	for i := 6; i < 12; i++ {
		deliver(i, time.Minute)
		if i%2 == 0 {
			deliver(i, 13*time.Minute)
		}
	}
	x.closeAndAttest(0)
	return x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour)), x.f.Stats(), events
}

// TestSameEventOnSeveralSubscriptions: the same events delivered on one, two or three NWDAF
// subscriptions to the SMF give the same released figures; every extra delivery is a duplicate.
func TestSameEventOnSeveralSubscriptions(t *testing.T) {
	one, s1, events := released(t, "corr-1")
	if one.Windows != 1 {
		t.Fatalf("baseline not released: %+v", one)
	}
	for _, subs := range [][]string{{"corr-1", corr2}, {corr2, "corr-1", "corr-3"}} {
		got, s, _ := released(t, subs...)
		t.Logf("%d subscription(s), %d events each: observed UEs %d, affected %d, duplicates %d", len(subs), events, got.Observed, got.Affected, s.Duplicates)
		if !reflect.DeepEqual(got, one) {
			t.Errorf("%v: released %+v, want the one-subscription figures %+v", subs, got, one)
		}
		if want := s1.Duplicates + (len(subs)-1)*events; s.Duplicates != want {
			t.Errorf("%v: duplicates %d, want %d", subs, s.Duplicates, want)
		}
	}
}

// TestDistinctEventsAreCounted: events that differ in any identity field are distinct, whatever
// subscription they arrive on; events that differ only in the subscription are one.
func TestDistinctEventsAreCounted(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	if _, err := x.f.Activate(dnnC, tenMin); err != nil {
		t.Fatal(err)
	}
	x.now = x.at(10 * time.Minute)
	at := x.at(time.Minute + 987654321)
	pdu6 := 6
	base := on("corr-1", testids.SUPI(1), dnnA, at)
	variants := map[string]Establishment{
		"SMF":            {Subscription: corr2, Producer: reconSMF2, SUPI: base.SUPI, DNN: dnnA, PDUSessionID: &pdu5, At: at},
		"UE":             {Subscription: corr2, Producer: smf1, SUPI: testids.SUPI(2), DNN: dnnA, PDUSessionID: &pdu5, At: at},
		"DNN":            {Subscription: corr2, Producer: smf1, SUPI: base.SUPI, DNN: dnnC, PDUSessionID: &pdu5, At: at},
		"PDU session ID": {Subscription: corr2, Producer: smf1, SUPI: base.SUPI, DNN: dnnA, PDUSessionID: &pdu6, At: at},
		"timestamp +1ns": {Subscription: corr2, Producer: smf1, SUPI: base.SUPI, DNN: dnnA, PDUSessionID: &pdu5, At: at.Add(time.Nanosecond)},
		"timestamp -1ns": {Subscription: corr2, Producer: smf1, SUPI: base.SUPI, DNN: dnnA, PDUSessionID: &pdu5, At: at.Add(-time.Nanosecond)},
	}
	x.f.ObserveEstablishment(base)
	for name, e := range variants {
		x.f.ObserveEstablishment(e)
		if d := x.f.Stats().Duplicates; d != 0 {
			t.Fatalf("differing in %s: merged (duplicates %d)", name, d)
		}
	}
	same := base
	same.Subscription = "corr-9"
	x.f.ObserveEstablishment(same)
	if d := x.f.Stats().Duplicates; d != 1 {
		t.Errorf("differing only in the subscription: duplicates %d, want 1", d)
	}
	x.now = x.at(quarter + 3*time.Minute)
	nA, _ := x.f.Establishments(dnnA, x.at(0))
	nC, _ := x.f.Establishments(dnnC, x.at(0))
	if nA != 6 || nC != 1 {
		t.Errorf("establishments A %d, C %d; want 6 (base + 5 variants) and 1", nA, nC)
	}
}

// TestSubscriptionFanOutWindowIsolation: a second subscription's delivery of a window-0 event
// during window 0's grace is a duplicate; the same delivery after the grace is late (window 0
// withheld) and is not counted in window 1; window 1's own events are not affected.
func TestSubscriptionFanOutWindowIsolation(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 6) // on corr-1
	e0 := ev(testids.SUPI(30), dnnA, x.at(14*time.Minute))
	x.now = x.at(14 * time.Minute)
	x.f.ObserveEstablishment(e0)
	x.now = x.at(quarter + time.Minute) // window 1 open, window 0 in its grace
	e1 := ev(testids.SUPI(31), dnnA, x.at(quarter+time.Minute))
	x.f.ObserveEstablishment(e1)
	dup := e0
	dup.Subscription = corr2
	x.f.ObserveEstablishment(dup)
	if s := x.f.Stats(); s.Duplicates != 1 || s.Late != 0 {
		t.Fatalf("delivery on corr-2 during the grace: %+v", s)
	}
	// After the grace: window 0 is closed; the corr-2 delivery is late, not a window-1 event.
	x.now = x.at(quarter + 3*time.Minute)
	n0, _ := x.f.Establishments(dnnA, x.at(0))
	late := e0
	late.Subscription = "corr-3"
	x.f.ObserveEstablishment(late)
	n0b, _ := x.f.Establishments(dnnA, x.at(0))
	x.now = x.at(2*quarter + 3*time.Minute) // window 1 closed
	n1, _ := x.f.Establishments(dnnA, x.at(quarter))
	t.Logf("window 0: %d then %d; window 1: %d; stats %+v", n0, n0b, n1, x.f.Stats())
	if n1 != 1 {
		t.Errorf("window 1 counted %d, want 1 (its own event only)", n1)
	}
	if n0b != n0 {
		t.Errorf("window 0 changed after its close: %d then %d", n0, n0b)
	}
	if x.f.Stats().Late != 1 {
		t.Errorf("the delivery after the grace is not late: %+v", x.f.Stats())
	}
}

// TestCountsDoNotDependOnArrivalOrder: three distinct events of one UE and DNN, two of them at the
// same instant (another SMF, or another PDU session ID), are three events in every arrival order.
func TestCountsDoNotDependOnArrivalOrder(t *testing.T) {
	pdu6 := 6
	for name, other := range map[string]func(Establishment) Establishment{
		"another SMF":            func(e Establishment) Establishment { e.Producer = reconSMF2; return e },
		"another PDU session ID": func(e Establishment) Establishment { e.PDUSessionID = &pdu6; return e },
	} {
		for _, order := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
			x := newFx(t)
			activate(t, x.f)
			x.now = x.at(10 * time.Minute)
			base := ev(testids.SUPI(1), dnnA, x.at(time.Minute))
			later := ev(testids.SUPI(1), dnnA, x.at(time.Minute+time.Nanosecond))
			evs := [3]Establishment{base, other(base), later}
			for _, i := range order {
				x.f.ObserveEstablishment(evs[i])
			}
			x.now = x.at(quarter + 3*time.Minute)
			n, _ := x.f.Establishments(dnnA, x.at(0))
			if n != 3 || x.f.Stats().Duplicates != 0 {
				t.Errorf("%s, order %v: %d events, %d duplicates; want 3 and 0", name, order, n, x.f.Stats().Duplicates)
			}
		}
	}
}
