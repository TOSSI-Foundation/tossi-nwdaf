// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"context"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// The runtime's suspension rule (localJudge, localReinstatable) on predictions judged by a real
// accuracy monitor against a stored history: the slice's sessions are 10 for 8 hours.

var jt0 = time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)

const (
	jKey      = "NSI_LOAD_LEVEL/1-010203/sessions_mean"
	jOtherKey = "NSI_LOAD_LEVEL/1-010203/ues_mean"
	jModel    = "NSI_LOAD_LEVEL/1-010203/sessions_mean/hw/1"
)

// judged returns a monitor holding n judged predictions of jModel for jKey, every 5 minutes,
// each predicting 30 (never covered: the history is 10) with a +-1 interval, paired with a
// baseline predicting base, and the time right after they were judged.
func judged(t *testing.T, n int, base float64) (*accuracy.Monitor, time.Time) {
	t.Helper()
	const mean = 30.0
	clk := clock.NewManual(jt0)
	st := memory.New(memory.Options{Clock: clk})
	var pts []store.HistoryPoint
	for i := 0; i < 8*60; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: "1-010203"},
			Start: jt0.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{"sessions_mean": 10},
		})
	}
	if err := st.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	m := accuracy.New(accuracy.Options{History: st.History(), Clock: clk, MinEvaluated: 1})
	for i := range n {
		start := jt0.Add(time.Duration(i) * 5 * time.Minute)
		m.Record(forecast.Record{
			Key: jKey, Series: store.SeriesSliceSessions, Value: "sessions_mean", Subject: map[string]string{store.SubjectSnssai: "1-010203"},
			Made: start, Valid: analytics.Window{Start: start, End: start.Add(10 * time.Minute)},
			Mean: mean, AvgLo: mean - 1, AvgHi: mean + 1, HasInterval: true, Model: jModel,
			Base: &forecast.BaseRecord{Model: forecast.ModelSeasonalNaive, Mean: base, AvgLo: base - 1, AvgHi: base + 1, HasInterval: true},
		})
	}
	clk.Advance(8 * time.Hour)
	m.Evaluate(context.Background())
	return m, clk.Now().Add(time.Minute)
}

func percent(v int) *factory.Prediction { return &factory.Prediction{DisableBelow: &v} }

// TestLocalJudge: wrong and worse than the baseline, a model of one series is suspended (default
// floor 50); the look is once an hour per series and model; a 48 h window; too few judged
// predictions decide nothing; another series and another model are not affected.
func TestLocalJudge(t *testing.T) {
	m, at := judged(t, 60, 10)
	now := at
	judge := localJudge(m, &factory.Prediction{}, func() time.Time { return now })
	if off, why := judge(jKey, jModel); !off || why == "" {
		t.Fatalf("not suspended: %q", why)
	}
	if off, _ := judge(jKey, jModel); off {
		t.Error("looked again within the hour")
	}
	if off, _ := judge(jOtherKey, jModel); off {
		t.Error("another series suspended")
	}
	if off, _ := judge(jKey, "NSI_LOAD_LEVEL/1-010203/sessions_mean/hw/2"); off {
		t.Error("another model suspended")
	}
	now = at.Add(LookEvery)
	if off, _ := judge(jKey, jModel); !off {
		t.Error("not suspended at the next hourly look")
	}
	now = at.Add(LookWindow + LookEvery)
	if off, _ := judge(jKey, jModel); off {
		t.Error("suspended on evidence older than the window")
	}

	few, at2 := judged(t, accuracy.KMin*accuracy.BatchMin-1, 10)
	if off, why := localJudge(few, &factory.Prediction{}, func() time.Time { return at2 })(jKey, jModel); off {
		t.Errorf("suspended on %d judged predictions: %s", accuracy.KMin*accuracy.BatchMin-1, why)
	}
}

// TestLocalJudgeFloor: a model never covering but better than the baseline is suspended by the
// coverage floor (disableBelow 50) and not with disableBelow 0, which removes the floor only: a
// model worse than the baseline is suspended with 0 too. Reinstatement needs both: coverage at
// or above the floor (always at 0) and not worse than the baseline.
func TestLocalJudgeFloor(t *testing.T) {
	uncovered, at := judged(t, 60, 50) // never covered; the baseline's misses are larger
	now := func() time.Time { return at }
	if off, _ := localJudge(uncovered, percent(50), now)(jKey, jModel); !off {
		t.Error("floor 50: not suspended")
	}
	if off, why := localJudge(uncovered, percent(0), now)(jKey, jModel); off {
		t.Errorf("floor 0: suspended (%s)", why)
	}
	if ok, why := localReinstatable(uncovered, percent(0), now)(jKey, jModel, jt0); !ok {
		t.Errorf("floor 0, better than the baseline: not reinstatable (%s)", why)
	}
	if ok, _ := localReinstatable(uncovered, percent(50), now)(jKey, jModel, jt0); ok {
		t.Error("floor 50, never covered: reinstatable")
	}
	worse, at3 := judged(t, 60, 10)
	now3 := func() time.Time { return at3 }
	if off, _ := localJudge(worse, percent(0), now3)(jKey, jModel); !off {
		t.Error("floor 0, worse than the baseline: not suspended")
	}
	if ok, _ := localReinstatable(worse, percent(0), now3)(jKey, jModel, jt0); ok {
		t.Error("worse than the baseline: reinstatable")
	}
}
