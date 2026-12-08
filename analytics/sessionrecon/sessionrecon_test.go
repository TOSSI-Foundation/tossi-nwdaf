// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sessionrecon

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

var t0 = time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)

const (
	dnn     = "internet"
	smfA    = "51000000-0000-4000-8000-0000000000a1"
	smfB    = "51000000-0000-4000-8000-0000000000b2"
	quarter = 15 * time.Minute
)

// scrapes feeds one scrape every 15 s from t0−1m to t0+20m; value(smf, at) gives the counter.
func scrapes(r *Reconciler, value func(smf string, at time.Time) (float64, bool), failed func(at time.Time) bool) {
	for at := t0.Add(-time.Minute); !at.After(t0.Add(20 * time.Minute)); at = at.Add(15 * time.Second) {
		if failed != nil && failed(at) {
			r.ObserveScrape(at, false, nil)
			continue
		}
		var ss []Sample
		for _, smf := range []string{smfA, smfB} {
			if v, ok := value(smf, at); ok {
				ss = append(ss, Sample{SMF: smf, DNN: dnn, Value: v})
			}
		}
		r.ObserveScrape(at, true, ss)
	}
}

// stepAt: a counter that is 100 before at and 100+n from at on.
func stepAt(at time.Time, n float64) func(time.Time) float64 {
	return func(x time.Time) float64 {
		if x.Before(at) {
			return 100
		}
		return 100 + n
	}
}

func TestCountExactBoundaries(t *testing.T) {
	inside := stepAt(t0.Add(5*time.Minute), 7)
	for name, tc := range map[string]struct {
		value  func(string, time.Time) (float64, bool)
		failed func(time.Time) bool
		n      int
		why    string
	}{
		"one SMF": {func(s string, at time.Time) (float64, bool) { return inside(at), s == smfA }, nil, 7, ""},
		"two SMFs summed": {func(s string, at time.Time) (float64, bool) {
			if s == smfB {
				return stepAt(t0.Add(9*time.Minute), 3)(at), true
			}
			return inside(at), true
		}, nil, 10, ""},
		"busy start boundary": {func(s string, at time.Time) (float64, bool) {
			return stepAt(t0.Add(2*time.Second), 1)(at) + inside(at) - 100, s == smfA
		}, nil, 0, whyBusy},
		"busy end boundary": {func(s string, at time.Time) (float64, bool) {
			return stepAt(t0.Add(quarter-time.Second), 1)(at), s == smfA
		}, nil, 0, whyBusy},
		"failed scrapes near the boundary are skipped": {
			func(s string, at time.Time) (float64, bool) { return inside(at), s == smfA },
			func(at time.Time) bool {
				return !at.Before(t0.Add(-30*time.Second)) && at.Before(t0.Add(30*time.Second))
			}, 7, "",
		},
		whyReset: {func(s string, at time.Time) (float64, bool) {
			if at.Before(t0.Add(5 * time.Minute)) {
				return 500, s == smfA
			}
			return 3, s == smfA
		}, nil, 0, whyReset},
		"an instance appears": {func(s string, at time.Time) (float64, bool) {
			return 0, s == smfA || !at.Before(t0.Add(8*time.Minute))
		}, nil, 0, whyInstance},
	} {
		r := New(Options{})
		scrapes(r, tc.value, tc.failed)
		n, why := r.Count(dnn, t0, t0.Add(quarter))
		if n != tc.n || why != tc.why {
			t.Errorf("%s: %d %q, want %d %q", name, n, why, tc.n, tc.why)
		}
	}
}

func TestMarginExcludesNearScrapes(t *testing.T) {
	r := New(Options{Margin: 5 * time.Second})
	// Scrapes at t0−3s and t0+3s (inside the margin) around an event at t0, and at ±20 s.
	for _, c := range []struct {
		d time.Duration
		v float64
	}{{-20 * time.Second, 1}, {-3 * time.Second, 1}, {3 * time.Second, 2}, {20 * time.Second, 2}} {
		r.ObserveScrape(t0.Add(c.d), true, []Sample{{SMF: smfA, DNN: dnn, Value: c.v}})
	}
	if _, why := r.countAt(dnn, t0); why != whyBusy {
		t.Errorf("%q: the near scrapes would hide the event at the boundary", why)
	}
}

type fakeTarget struct {
	pending []Pending
	got     map[time.Time]int
}

func (f *fakeTarget) PendingReconciliation() []Pending { return f.pending }
func (f *fakeTarget) Reconcile(_ string, start time.Time, n int) bool {
	f.got[start] = n
	return true
}

func TestTickWaitsForTheEndBoundary(t *testing.T) {
	r := New(Options{Grace: 2 * time.Minute})
	scrapes(r, func(s string, at time.Time) (float64, bool) { return stepAt(t0.Add(time.Minute), 4)(at), s == smfA }, nil)
	ft := &fakeTarget{pending: []Pending{{DNN: dnn, Start: t0, End: t0.Add(quarter)}}, got: map[time.Time]int{}}
	r.Tick(t0.Add(quarter+time.Minute), ft) // within the grace
	if len(ft.got) != 0 {
		t.Fatal("reconciled before the grace ended")
	}
	r.Tick(t0.Add(quarter+3*time.Minute), ft)
	if ft.got[t0] != 4 || r.Stats().Reconciled != 1 {
		t.Fatalf("%v %+v", ft.got, r.Stats())
	}
}

var pdu5 = 5

// est is a PDU_SES_EST of the test SMF and subscription.
func est(supi string, at time.Time) ueprivate.Establishment {
	return ueprivate.Establishment{Subscription: "corr-1", Producer: smfA, SUPI: supi, DNN: dnn, PDUSessionID: &pdu5, At: at}
}

// freqTarget adapts ueprivate.Frequency (the service does the same).
type freqTarget struct{ f *ueprivate.Frequency }

func (a freqTarget) PendingReconciliation() []Pending {
	var out []Pending
	for _, p := range a.f.PendingReconciliation() {
		out = append(out, Pending{DNN: p.DNN, Start: p.Start, End: p.End})
	}
	return out
}

func (a freqTarget) Reconcile(dnn string, start time.Time, n int) bool {
	return a.f.Reconcile(dnn, start, n)
}

// TestEndToEndWithheld: with the real state, a full match is still withheld (the reconciliation is
// not trusted: equality cannot exclude a loss cancelled by a duplicate), and a lost or duplicated
// notification is seen as such.
func TestEndToEndWithheld(t *testing.T) {
	for name, tc := range map[string]struct {
		lose, duplicate bool
		why             string
	}{
		"all delivered":             {false, false, "reconciliation-unverified"},
		"one notification lost":     {true, false, "reconciliation-fewer-received"},
		"one duplicate re-report":   {false, true, "reconciliation-more-received"},
		"lost and duplicate cancel": {true, true, "reconciliation-unverified"},
	} {
		now := t0.Add(-time.Minute)
		f := ueprivate.NewFrequency(ueprivate.FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, Now: func() time.Time { return now }})
		f.CollectionState(true, t0.Add(-2*time.Minute))
		if _, err := f.Activate(dnn, 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		r := New(Options{Grace: f.Grace()})
		generated := 0
		emit := func(i int, d time.Duration, delivered bool) {
			generated++
			now = t0.Add(d)
			if delivered {
				f.ObserveEstablishment(est(testids.SUPI(i), t0.Add(d)))
			}
		}
		for i := range 12 {
			emit(i, time.Minute+time.Duration(i)*time.Second, !tc.lose || i != 3)
			if i < 6 {
				emit(i, 5*time.Minute+time.Duration(i)*time.Second, true)
			}
		}
		if tc.duplicate {
			now = t0.Add(8 * time.Minute)
			f.ObserveEstablishment(est(testids.SUPI(8), t0.Add(8*time.Minute))) // not generated again
		}
		counter := func(at time.Time) float64 {
			if at.Before(t0.Add(time.Minute)) {
				return 40
			}
			if at.Before(t0.Add(6 * time.Minute)) {
				return 40 + 12 // a coarse step: the count only matters at the boundaries
			}
			return 40 + float64(generated)
		}
		scrapes(r, func(s string, at time.Time) (float64, bool) { return counter(at), s == smfA }, nil)
		now = t0.Add(quarter + 3*time.Minute)
		r.Tick(now, freqTarget{f})
		c := f.Released(dnn, 10*time.Minute, t0, t0.Add(time.Hour))
		if c.Windows != 0 || c.Reasons[tc.why] != 1 {
			t.Errorf("%s: %+v (stats %+v)", name, c, r.Stats())
		}
	}
}

// TestInstanceAppearingAtABoundary: an SMF instance first seen between the two scrapes around a
// boundary makes the boundary inexact.
func TestInstanceAppearingAtABoundary(t *testing.T) {
	r := New(Options{Margin: 5 * time.Second})
	end := t0.Add(quarter)
	r.ObserveScrape(end.Add(-20*time.Second), true, []Sample{{SMF: smfA, DNN: dnn, Value: 5}})
	r.ObserveScrape(end.Add(20*time.Second), true, []Sample{{SMF: smfA, DNN: dnn, Value: 5}, {SMF: smfB, DNN: dnn, Value: 2}})
	if _, why := r.countAt(dnn, end); why != whyInstance {
		t.Errorf("%q", why)
	}
}

// TestNoCounterIsNoSource: scrapes of an SMF without the counter never yield a count of zero.
func TestNoCounterIsNoSource(t *testing.T) {
	r := New(Options{})
	scrapes(r, func(string, time.Time) (float64, bool) { return 0, false }, nil)
	if n, why := r.Count(dnn, t0, t0.Add(quarter)); why != whyNoSeries || n != 0 {
		t.Errorf("%d %q", n, why)
	}
}
