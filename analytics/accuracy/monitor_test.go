// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"context"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

var t0 = time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)

const (
	key       = "NSI_LOAD_LEVEL/1-010203/sessions_mean"
	sliceKey  = "1-010203"
	sessValue = "sessions_mean"
)

// TestMonitor: predictions are judged against the history once their period has passed; the
// confidence appears after MinEvaluated evaluations and is the share of correct ones; a period
// without enough history is not judged.
func TestMonitor(t *testing.T) {
	clk := clock.NewManual(t0)
	h := memory.New(memory.Options{Clock: clk}).History()
	// Observed: 10 sessions in every bin of the next hour.
	var pts []store.HistoryPoint
	for i := 0; i < 60; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Start: t0.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{sessValue: 10},
		})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	m := New(Options{History: h, Clock: clk, MinEvaluated: 4})
	rec := func(mean, lo, hi float64, interval bool, from time.Duration) {
		m.Record(forecast.Record{
			Key: key, Series: store.SeriesSliceSessions, Value: sessValue, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Made: t0.Add(-10 * time.Minute), Valid: analytics.Window{Start: t0.Add(from), End: t0.Add(from + 10*time.Minute)},
			Mean: mean, AvgLo: lo, AvgHi: hi, HasInterval: interval, Model: forecast.ModelSeasonalNaive,
		})
	}
	rec(9, 8, 11, true, 0)                // inside the interval: correct
	rec(14, 12, 16, true, 10*time.Minute) // outside: wrong
	rec(12, 0, 0, false, 20*time.Minute)  // no interval, |error| 2 <= 5: correct
	rec(30, 0, 0, false, 30*time.Minute)  // |error| 20: wrong
	rec(10, 9, 11, true, 2*time.Hour)     // no history in its period: not judged
	if _, ok := m.Confidence(key, forecast.ModelSeasonalNaive, 20*time.Minute); ok {
		t.Fatal("confidence before any evaluation")
	}
	clk.Advance(30 * time.Minute) // the first two periods (and the third, +2m settle) are due
	m.Evaluate(context.Background())
	if _, ok := m.Confidence(key, forecast.ModelSeasonalNaive, 20*time.Minute); ok {
		t.Fatal("confidence with fewer than MinEvaluated")
	}
	clk.Advance(3 * time.Hour)
	m.Evaluate(context.Background())
	c, ok := m.Confidence(key, forecast.ModelSeasonalNaive, 20*time.Minute)
	if !ok || c != 50 {
		t.Errorf("confidence %d %t, want 50", c, ok)
	}
	acc := m.Accuracy()
	if len(acc) != 1 || acc[0].Evaluated != 4 || acc[0].Correct != 2 || acc[0].Bucket != time.Hour {
		t.Errorf("accuracy %+v", acc)
	}
}

// TestMonitorPerModelDedupAndRestart: outcomes count per model (a new model starts without
// evidence), a repeated prediction of the same bins counts once, and the outcomes kept in the
// store give the same confidence after a restart.
func TestMonitorPerModelDedupAndRestart(t *testing.T) {
	clk := clock.NewManual(t0)
	st := memory.New(memory.Options{Clock: clk})
	h := st.History()
	var pts []store.HistoryPoint
	for i := 0; i < 240; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Start: t0.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{sessValue: 10},
		})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	m := New(Options{History: h, Clock: clk, MinEvaluated: 3, Store: st.Accuracy()})
	rec := func(model string, from time.Duration) {
		m.Record(forecast.Record{
			Key: key, Series: store.SeriesSliceSessions, Value: sessValue, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Made: t0.Add(-10 * time.Minute), Valid: analytics.Window{Start: t0.Add(from), End: t0.Add(from + 10*time.Minute)},
			Mean: 10, AvgLo: 9, AvgHi: 11, HasInterval: true, Model: model,
		})
	}
	for i := 0; i < 3; i++ {
		rec("m-1", time.Duration(i)*10*time.Minute)
		rec("m-1", time.Duration(i)*10*time.Minute) // the same bins again: once
	}
	rec("m-2", 0)
	clk.Advance(4 * time.Hour)
	m.Evaluate(context.Background())
	if c, ok := m.Confidence(key, "m-1", 20*time.Minute); !ok || c != 100 {
		t.Errorf("m-1 confidence %d %t", c, ok)
	}
	if acc := m.Accuracy(); len(acc) != 2 {
		t.Errorf("groups %+v", acc)
	}
	for _, a := range m.Accuracy() {
		if a.Model == "m-1" && a.Evaluated != 3 {
			t.Errorf("duplicates counted: %+v", a)
		}
	}
	if _, ok := m.Confidence(key, "m-2", 20*time.Minute); ok {
		t.Error("m-2 inherited the confidence of m-1")
	}
	restarted := New(Options{History: h, Clock: clk, MinEvaluated: 3, Store: st.Accuracy()})
	if err := restarted.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c, ok := restarted.Confidence(key, "m-1", 20*time.Minute); !ok || c != 100 {
		t.Errorf("after restart: %d %t", c, ok)
	}
}

// TestPendingSurvivesRestart: predictions made before a restart are judged after it:
// they are kept in the store at the next pass, restored by Load, and deleted once judged.
func TestPendingSurvivesRestart(t *testing.T) {
	clk := clock.NewManual(t0)
	st := memory.New(memory.Options{Clock: clk})
	h := st.History()
	var pts []store.HistoryPoint
	for i := 0; i < 120; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Start: t0.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{sessValue: 10},
		})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	opts := Options{History: h, Clock: clk, MinEvaluated: 1, Store: st.Accuracy(), Pending: st.PendingPredictions()}
	before := New(opts)
	for i, mean := range []float64{10, 30} { // one correct, one wrong; both within the 15 min horizon bucket
		before.Record(forecast.Record{
			Key: key, Series: store.SeriesSliceSessions, Value: sessValue, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Made: t0, Valid: analytics.Window{Start: t0.Add(time.Duration(i) * 5 * time.Minute), End: t0.Add(time.Duration(i)*5*time.Minute + 10*time.Minute)},
			Mean: mean, Model: forecast.ModelSeasonalNaive,
		})
	}
	before.Evaluate(context.Background()) // nothing due yet: the pass keeps them
	if ps, err := st.PendingPredictions().All(context.Background()); err != nil || len(ps) != 2 {
		t.Fatalf("%d pending predictions kept, want 2", len(ps))
	}
	// Restart: a new monitor on the same store.
	after := New(opts)
	if err := after.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	after.Evaluate(context.Background())
	if c, ok := after.Confidence(key, forecast.ModelSeasonalNaive, 10*time.Minute); !ok || c != 50 {
		t.Errorf("confidence after the restart %d %v, want 50", c, ok)
	}
	if ps, err := st.PendingPredictions().All(context.Background()); err != nil || len(ps) != 0 {
		t.Errorf("%d judged predictions still kept", len(ps))
	}
}
