// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// feedKey puts n judged outcomes of model for key into the monitor, one every 5 minutes from t0.
func feedKey(m *Monitor, key, model string, t0 time.Time, n int, correct func(i int) bool, dis func(i int) float64) {
	g := groupKey{key, model, time.Hour}
	for i := range n {
		o := outcome{correct: correct(i), at: t0.Add(time.Duration(i) * 5 * time.Minute)}
		if dis != nil {
			o.pair = &store.AccuracyPair{DIS: dis(i)}
		}
		m.results[g] = append(m.results[g], o)
	}
}

func oneInTen(i int) bool   { return i%10 == 0 }
func fourInFive(i int) bool { return i%5 != 0 }

// worse and better are deterministic paired interval-score differences (model minus baseline).
func worse(i int) float64  { return 0.5 + 0.05*float64(i%3) }
func better(i int) float64 { return -0.5 - 0.05*float64(i%3) }

// TestAssessMinimumSamples: a model wrong 9 times in 10 is not judged on fewer than
// KMin x BatchMin judged predictions; at that count its coverage is below the floor.
func TestAssessMinimumSamples(t *testing.T) {
	from := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	k := "NF_LOAD/SMF/load_mean"
	need := KMin * BatchMin
	m := New(Options{})
	feedKey(m, k, "short", from, need-1, oneInTen, nil)
	if a := m.Assess(k, "short", from, from.Add(48*time.Hour), 0.5); a.Suspend() || a.CoverageBelow || a.Batches >= KMin {
		t.Errorf("%d judged: decided %+v", need-1, a)
	}
	feedKey(m, k, "enough", from, need, oneInTen, nil)
	if a := m.Assess(k, "enough", from, from.Add(48*time.Hour), 0.5); !a.Suspend() || !a.CoverageBelow {
		t.Errorf("%d judged: not suspended %+v", need, a)
	}
	// No paired outcomes: the baseline comparison is undecided, never a reinstatement.
	if a := m.Assess(k, "enough", from, from.Add(48*time.Hour), 0.05); a.Decidable || a.Reinstatable() {
		t.Errorf("unpaired: %+v", a)
	}
}

// TestAssessBaselineComparison: covered 4 times in 5 but with intervals scoring worse than the
// baseline's, a model is suspended, also with a floor of 0 (the comparison cannot be turned
// off); covered 1 time in 10 but better than the baseline, it is suspended by the coverage floor
// only, and with a floor of 0 it is kept and reinstatable (the clipped bounds).
func TestAssessBaselineComparison(t *testing.T) {
	from := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	k := "NSI_LOAD_LEVEL/1-010203/sessions_mean"
	m := New(Options{})
	feedKey(m, k, "worse", from, 288, fourInFive, worse)
	feedKey(m, k, "uncovered", from, 288, oneInTen, better)
	end := from.Add(25 * time.Hour)
	for _, floor := range []float64{0.5, 0} {
		if a := m.Assess(k, "worse", from, end, floor); !a.Suspend() || !a.Worse || a.CoverageBelow {
			t.Errorf("worse than the baseline, floor %v: %+v", floor, a)
		}
	}
	if a := m.Assess(k, "uncovered", from, end, 0.5); !a.Suspend() || !a.CoverageBelow || a.Worse {
		t.Errorf("uncovered, floor 0.5: %+v", a)
	}
	a := m.Assess(k, "uncovered", from, end, 0)
	if a.Suspend() || !a.Reinstatable() || a.CoverageLo < 0 || a.CoverageHi > 1 {
		t.Errorf("uncovered, floor 0: %+v", a)
	}
	if a := m.Assess(k, "uncovered", from, end, 1); !a.CoverageBelow {
		t.Errorf("floor 1 not demanding full coverage: %+v", a)
	}
}

// TestAssessPerSeriesIsolation: the evidence is per series key and model: a poor model of one
// series does not affect another series, even under the same model name, nor another model of
// the same series.
func TestAssessPerSeriesIsolation(t *testing.T) {
	from := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	poorKey, goodKey := "NSI_LOAD_LEVEL/1-010203/sessions_mean", "NSI_LOAD_LEVEL/1-010203/ues_mean"
	m := New(Options{})
	feedKey(m, poorKey, "hw-1", from, 288, oneInTen, worse)
	feedKey(m, goodKey, "hw-1", from, 288, fourInFive, better)
	end := from.Add(25 * time.Hour)
	if a := m.Assess(poorKey, "hw-1", from, end, 0.5); !a.Suspend() {
		t.Errorf("poor series not suspended: %+v", a)
	}
	if a := m.Assess(goodKey, "hw-1", from, end, 0.5); a.Suspend() {
		t.Errorf("good series suspended by the other one: %+v", a)
	}
	if a := m.Assess(poorKey, "hw-2", from, end, 0.5); a.Suspend() || a.N != 0 {
		t.Errorf("other model of the poor series: %+v", a)
	}
}

// countRecorder counts the served-metric observations.
type countRecorder struct{ observed atomic.Int64 }

func (c *countRecorder) ObservePredictionEvaluated(string, time.Duration, bool)    { c.observed.Add(1) }
func (c *countRecorder) SetPredictionAccuracy(string, time.Duration, float64, int) {}

// sliceHistory puts two hours of one-minute session history from t0: 10 sessions.
func sliceHistory(t *testing.T, st *memory.Store) {
	const minutes, value = 120, 10.0
	t.Helper()
	var pts []store.HistoryPoint
	for i := 0; i < minutes; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: sliceKey},
			Start: t0.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{sessValue: value},
		})
	}
	if err := st.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
}

func shadowRecord(mean float64) forecast.Record {
	return forecast.Record{
		Key: key, Series: store.SeriesSliceSessions, Value: sessValue, Subject: map[string]string{store.SubjectSnssai: sliceKey},
		Made: t0, Valid: analytics.Window{Start: t0, End: t0.Add(10 * time.Minute)},
		Mean: mean, AvgLo: mean - 1, AvgHi: mean + 1, HasInterval: true, Model: "NSI_LOAD_LEVEL/1-010203/sessions_mean/hw/1",
		Shadow: true, Resolution: 1,
		Base: &forecast.BaseRecord{Model: forecast.ModelSeasonalNaive, Mean: 10, AvgLo: 9, AvgHi: 11, HasInterval: true},
	}
}

// TestShadowPendingSurvivesRestart: a shadow prediction kept across a restart is still a shadow
// one (not in the served metrics) and keeps its paired baseline (the reinstatement evidence).
func TestShadowPendingSurvivesRestart(t *testing.T) {
	clk := clock.NewManual(t0)
	st := memory.New(memory.Options{Clock: clk})
	sliceHistory(t, st)
	rec := &countRecorder{}
	opts := Options{History: st.History(), Clock: clk, MinEvaluated: 1, Store: st.Accuracy(), Pending: st.PendingPredictions(), Recorder: rec}
	before := New(opts)
	before.Record(shadowRecord(30))
	before.Evaluate(context.Background()) // not due: kept
	ps, err := st.PendingPredictions().All(context.Background())
	if err != nil || len(ps) != 1 || !ps[0].Shadow || ps[0].Base == nil || ps[0].Base.Mean != 10 || ps[0].Resolution != 1 {
		t.Fatalf("kept %+v %v", ps, err)
	}
	after := New(opts)
	if err := after.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	after.Evaluate(context.Background())
	if n := rec.observed.Load(); n != 0 {
		t.Errorf("a restored shadow prediction counted %d times in the served metrics", n)
	}
	rs := after.results[groupKey{key, "NSI_LOAD_LEVEL/1-010203/sessions_mean/hw/1", 15 * time.Minute}]
	if len(rs) != 1 || rs[0].correct || rs[0].pair == nil || rs[0].pair.DIS <= 0 || !rs[0].pair.BaseCorrect {
		t.Fatalf("outcome after the restart %+v", rs)
	}
	if ps, err := st.PendingPredictions().All(context.Background()); err != nil || len(ps) != 0 {
		t.Errorf("%d judged predictions still kept (%v)", len(ps), err)
	}
}

// flakyHistory fails Range while fail is set.
type flakyHistory struct {
	store.History
	fail atomic.Bool
}

func (f *flakyHistory) Range(ctx context.Context, q store.HistoryQuery) ([]store.HistoryPoint, error) {
	if f.fail.Load() {
		return nil, errors.New("injected history failure")
	}
	return f.History.Range(ctx, q)
}

// flakyAccuracy fails Put while fail is set.
type flakyAccuracy struct {
	store.Accuracy
	mu   sync.Mutex
	fail bool
}

func (f *flakyAccuracy) Put(ctx context.Context, g store.AccuracyGroup) error {
	f.mu.Lock()
	fail := f.fail
	f.mu.Unlock()
	if fail {
		return errors.New("injected store failure")
	}
	return f.Accuracy.Put(ctx, g)
}

// TestPendingDeletedOnlyWhenJudgedAndStored: a kept prediction survives a failed ground-truth
// read (retried at the next pass) and a failed outcome write (no double count when the write
// succeeds later), and is deleted once its outcome is stored; one whose ground truth stays
// unreadable is dropped after MaxJudgeDelay.
func TestPendingDeletedOnlyWhenJudgedAndStored(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewManual(t0)
	st := memory.New(memory.Options{Clock: clk})
	sliceHistory(t, st)
	hist := &flakyHistory{History: st.History()}
	acc := &flakyAccuracy{Accuracy: st.Accuracy()}
	m := New(Options{History: hist, Clock: clk, MinEvaluated: 1, Store: acc, Pending: st.PendingPredictions()})
	kept := func() int {
		ps, err := st.PendingPredictions().All(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return len(ps)
	}
	r := shadowRecord(10)
	r.Shadow = false
	m.Record(r)
	m.Evaluate(ctx)
	clk.Advance(time.Hour)

	hist.fail.Store(true)
	m.Evaluate(ctx)
	if kept() != 1 {
		t.Fatal("deleted before it was judged (history failure)")
	}
	hist.fail.Store(false)
	acc.mu.Lock()
	acc.fail = true
	acc.mu.Unlock()
	m.Evaluate(ctx) // judged; its outcome not stored
	if kept() != 1 {
		t.Fatal("deleted before its outcome was stored")
	}
	if n, _ := m.Tally([]analytics.ModelRef{{Key: key, Model: r.Model, Horizon: 10 * time.Minute}}, time.Time{}, time.Time{}); n != 1 {
		t.Fatalf("%d outcomes in memory, want 1", n)
	}
	acc.mu.Lock()
	acc.fail = false
	acc.mu.Unlock()
	m.Evaluate(ctx) // the write is retried; the prediction is not judged again
	if kept() != 0 {
		t.Fatal("still kept after its outcome was stored")
	}
	groups, err := st.Accuracy().All(ctx)
	if err != nil || len(groups) != 1 || len(groups[0].Outcomes) != 1 {
		t.Fatalf("stored %+v %v, want one outcome", groups, err)
	}

	// Unreadable ground truth: retried until MaxJudgeDelay after the period, then dropped.
	r2 := shadowRecord(10)
	r2.Shadow, r2.Valid = false, analytics.Window{Start: t0.Add(20 * time.Minute), End: t0.Add(30 * time.Minute)}
	m.Record(r2)
	hist.fail.Store(true)
	m.Evaluate(ctx) // kept, then its read fails
	m.Evaluate(ctx)
	if kept() != 1 {
		t.Fatal("dropped before MaxJudgeDelay")
	}
	clk.Advance(MaxJudgeDelay)
	m.Evaluate(ctx)
	if kept() != 0 {
		t.Fatal("kept after MaxJudgeDelay")
	}
}

// flakyPending fails Put while failPut is set.
type flakyPending struct {
	store.PendingPredictions
	failPut atomic.Bool
}

func (f *flakyPending) Put(ctx context.Context, ps []store.PendingPrediction) error {
	if f.failPut.Load() {
		return errors.New("injected pending failure")
	}
	return f.PendingPredictions.Put(ctx, ps)
}

// invalidAccuracy refuses every group as invalid.
type invalidAccuracy struct{ store.Accuracy }

func (invalidAccuracy) Put(context.Context, store.AccuracyGroup) error {
	return fmt.Errorf("%w: injected", store.ErrInvalid)
}

// TestJudgedNotKeptAfterFailedFirstWrite: a prediction due in the pass whose first write to the
// pending store failed is judged once and never written afterwards (no orphan to judge again
// after a restart); a group the accuracy store refuses for good ends the retries.
func TestJudgedNotKeptAfterFailedFirstWrite(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewManual(t0.Add(time.Hour))
	st := memory.New(memory.Options{Clock: clk})
	sliceHistory(t, st)
	pend := &flakyPending{PendingPredictions: st.PendingPredictions()}
	m := New(Options{History: st.History(), Clock: clk, MinEvaluated: 1, Store: st.Accuracy(), Pending: pend})
	r := shadowRecord(10)
	r.Shadow = false
	m.Record(r) // due at once
	pend.failPut.Store(true)
	m.Evaluate(ctx)
	pend.failPut.Store(false)
	m.Evaluate(ctx)
	if ps, err := st.PendingPredictions().All(ctx); err != nil || len(ps) != 0 {
		t.Fatalf("%d judged predictions written afterwards (%v)", len(ps), err)
	}
	if groups, err := st.Accuracy().All(ctx); err != nil || len(groups) != 1 || len(groups[0].Outcomes) != 1 {
		t.Fatalf("stored %+v %v, want one outcome", groups, err)
	}

	st2 := memory.New(memory.Options{Clock: clk})
	sliceHistory(t, st2)
	m2 := New(Options{History: st2.History(), Clock: clk, MinEvaluated: 1, Store: invalidAccuracy{st2.Accuracy()}, Pending: st2.PendingPredictions()})
	m2.Record(r)
	m2.Evaluate(ctx)
	if ps, err := st2.PendingPredictions().All(ctx); err != nil || len(ps) != 0 {
		t.Errorf("%d predictions kept after a permanent refusal (%v)", len(ps), err)
	}
	if n, _ := m2.Tally([]analytics.ModelRef{{Key: key, Model: r.Model, Horizon: 10 * time.Minute}}, time.Time{}, time.Time{}); n != 1 {
		t.Errorf("%d outcomes in memory, want 1", n)
	}
}

// TestUnpersistedBounded: while the accuracy store refuses every write, the judged predictions
// waiting for it are bounded at maxPending; the oldest past the bound are released (deleted from
// the pending store) and the rest wait, never judged twice.
func TestUnpersistedBounded(t *testing.T) {
	st := memory.New(memory.Options{})
	acc := &flakyAccuracy{Accuracy: st.Accuracy(), fail: true}
	m := New(Options{Store: acc})
	g := groupKey{key, "hw-1", 15 * time.Minute}
	ids := make([]string, maxPending+5)
	for i := range ids {
		ids[i] = fmt.Sprintf("id-%d", i)
	}
	done := m.persist(context.Background(), t0, map[groupKey][]string{g: ids})
	if len(done) != 5 || done[0] != "id-0" || done[4] != "id-4" {
		t.Fatalf("released %d (%v…), want the 5 oldest", len(done), done[:min(len(done), 3)])
	}
	if n := len(m.unpersisted[g]); n != maxPending {
		t.Fatalf("%d waiting, want %d", n, maxPending)
	}
	acc.mu.Lock()
	acc.fail = false
	acc.mu.Unlock()
	if done = m.persist(context.Background(), t0, nil); len(done) != maxPending || len(m.unpersisted) != 0 {
		t.Fatalf("after the store recovered: %d done, %d groups waiting", len(done), len(m.unpersisted))
	}
}
