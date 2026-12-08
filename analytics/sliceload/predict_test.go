// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

var sliceC = gen.Snssai{Sst: 3}

// sessionHistory returns a predictor over a day and an hour of one-minute session history: 4
// active PDU sessions on slices A and B, none recorded for C.
func sessionHistory(t *testing.T, now time.Time) *forecast.Predictor {
	t.Helper()
	h := memory.New(memory.Options{Clock: clock.NewManual(now)}).History()
	var pts []store.HistoryPoint
	for i := 1; i <= 1440+60; i++ {
		at := now.Add(-time.Duration(i) * time.Minute)
		for _, s := range []gen.Snssai{sliceA, sliceB} {
			pts = append(pts, store.HistoryPoint{
				Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: Key(s)},
				Start: at, Interval: time.Minute, Values: map[string]float64{"sessions_mean": 4},
			})
		}
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	return forecast.New(forecast.Options{History: h, Clock: clock.NewManual(now)})
}

// TestSlicePredict: the predicted level is round(100 × forecast sessions ÷ capacity), at most 100,
// from the NSI_LOAD_LEVEL session model of the slice; only loadLevelInformation and snssais are
// given; a slice without history is left out; thresholds compare the predicted level.
func TestSlicePredict(t *testing.T) {
	now := t0
	src := fixedSource{
		slices:  []Slice{{Snssai: sliceA, Capacity: 10}, {Snssai: sliceB, Capacity: 2}, {Snssai: sliceC, Capacity: 5}},
		samples: [][]Sample{nil, nil, nil},
	}
	e := NewEngine(src)
	if e.Predicts() || e.Horizon() != 0 {
		t.Fatal("predicts without a predictor")
	}
	if _, err := e.Predict(analytics.Query{Prediction: true}); !errors.Is(err, analytics.ErrUnavailable) {
		t.Fatalf("without a predictor: %v", err)
	}
	e.WithPredictor(sessionHistory(t, now))
	if !e.Predicts() || e.Horizon() <= 0 {
		t.Fatal("not predicting with a predictor")
	}
	q := analytics.Query{Prediction: true, AnySlice: true, Window: analytics.Window{Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)}}
	res, err := e.Predict(q)
	if err != nil || len(res.Slices) != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	if a := res.Slices[0]; a.LoadLevelInformation != 40 || len(a.Snssais) != 1 || Key(a.Snssais[0]) != Key(sliceA) {
		t.Errorf("slice A: %+v", a)
	}
	if b := res.Slices[1]; b.LoadLevelInformation != 100 || Key(b.Snssais[0]) != Key(sliceB) {
		t.Errorf("slice B above capacity: %+v", b)
	}
	if len(res.Models) != 2 || res.Models[0].Key != NsiModelKey(sliceA, "sessions_mean") || !res.Valid.Start.Equal(q.Window.Start) {
		t.Errorf("models %+v valid %+v", res.Models, res.Valid)
	}
	q.MaxObjects = 1
	if one, err := e.Predict(q); err != nil || len(one.Slices) != 1 || len(one.Models) != 1 || len(one.Provenance) != 1 {
		t.Errorf("maxObjectNbr 1: %+v %v", one, err)
	}
	q.MaxObjects = 0
	lvl := 50
	if cs := e.Crossed(res, analytics.Threshold{LoadLevel: &lvl}); len(cs) != 1 || Key(cs[0].Snssais[0]) != Key(sliceB) {
		t.Errorf("crossings at 50: %+v", cs)
	}
	q.AnySlice, q.Snssais = false, []gen.Snssai{sliceC}
	if _, err := e.Predict(q); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("slice without history: %v", err)
	}
	q.Snssais = []gen.Snssai{sliceA}
	q.Window = analytics.Window{Start: now.Add(60 * 24 * time.Hour), End: now.Add(61 * 24 * time.Hour)}
	if _, err := e.Predict(q); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("beyond the horizon: %v", err)
	}
}

// TestSlicePredictMatchesNsiAndStatistics: on the same slice and window, SLICE_LOAD_LEVEL and
// NSI_LOAD_LEVEL predict the same level with the same model, and a steady load gives the same
// level as the statistics of that load.
func TestSlicePredictMatchesNsiAndStatistics(t *testing.T) {
	now := t0
	p := sessionHistory(t, now)
	src := fixedSource{slices: []Slice{{Snssai: sliceA, Capacity: 10}}, samples: [][]Sample{series(4, 4, 4, 4, 4, 4)}}
	q := analytics.Query{Prediction: true, AnySlice: true, Window: analytics.Window{Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)}}
	s, err := NewEngine(src).WithPredictor(p).Predict(q)
	if err != nil {
		t.Fatal(err)
	}
	n, err := NewNsiEngine(src).WithPredictor(p).Predict(q)
	if err != nil {
		t.Fatal(err)
	}
	if s.Slices[0].LoadLevelInformation != n.Nsi[0].LoadLevelInformation || s.Models[0] != n.Models[0] {
		t.Errorf("slice %+v %+v, nsi %+v %+v", s.Slices[0], s.Models, n.Nsi[0], n.Models)
	}
	stats, err := NewEngine(src).Compute(queryAll(t0, t0.Add(time.Minute)))
	if err != nil || stats.Slices[0].LoadLevelInformation != s.Slices[0].LoadLevelInformation {
		t.Errorf("statistics %+v %v, prediction %+v", stats.Slices, err, s.Slices)
	}
}
