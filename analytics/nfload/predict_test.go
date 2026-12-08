// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package nfload

import (
	"context"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// The history belongs to an earlier AMF instance: the type's history serves the restarted one.
const (
	oldAMF  = "11111111-2222-4333-8444-555555555555"
	amfType = string(gen.NFTypeAMF)
)

func historyStore(t *testing.T, now time.Time) store.History {
	t.Helper()
	h := memory.New(memory.Options{Clock: clock.NewManual(now)}).History()
	var pts []store.HistoryPoint
	for i := 1; i <= 2*1440; i++ {
		at := now.Add(-time.Duration(i) * time.Minute)
		load := 20.0
		if at.Hour() >= 18 {
			load = 60
		}
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: amfType, store.SubjectNFInstanceID: oldAMF},
			Start: at, Interval: time.Minute, Values: map[string]float64{"load_mean": load, "load_max": load + 5},
		})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	return h
}

type fixedConfidence int

func (c fixedConfidence) Confidence(string, string, time.Duration) (int, bool) { return int(c), true }

// TestPredict: the average and peak of the next hour come from the type's history (the evening
// level here), the status from the last minutes, the confidence from the source; the SMF without
// history is left out; without a predictor the engine does not predict.
func TestPredict(t *testing.T) {
	nrf := discoveries(t, 10, nil, nil)
	now := t0.Add(10 * time.Minute) // 15:10
	evening := time.Date(t0.Year(), t0.Month(), t0.Day(), 19, 0, 0, 0, time.UTC)
	p := forecast.New(forecast.Options{History: historyStore(t, now), Clock: clock.NewManual(now), Confidence: fixedConfidence(70)})
	e := New(nrf, nil, nil)
	if e.Predicts() {
		t.Fatal("predicts without a predictor")
	}
	e.WithPredictor(p, func() time.Time { return now })
	res, err := e.Predict(analytics.Query{Prediction: true, Window: analytics.Window{Start: evening, End: evening.Add(time.Hour)}})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.NfLoad) != 1 {
		t.Fatalf("entries %+v", res.NfLoad)
	}
	info := res.NfLoad[0]
	if *info.NfType != gen.NFTypeAMF || *info.NfLoadLevelAverage != 60 || *info.NfLoadLevelpeak < 65 || info.Confidence == nil || *info.Confidence != 70 {
		t.Errorf("prediction %+v avg %v peak %v", info, *info.NfLoadLevelAverage, *info.NfLoadLevelpeak)
	}
	if info.NfStatus == nil || info.NfStatus.StatusRegistered == nil || *info.NfStatus.StatusRegistered != 100 {
		t.Errorf("status %+v", info.NfStatus)
	}
	if !res.Valid.Start.Equal(evening) || res.Samples == 0 {
		t.Errorf("valid %+v samples %d", res.Valid, res.Samples)
	}
	if _, err := e.Predict(analytics.Query{
		Prediction: true, NfTypes: []gen.NFType{gen.NFTypeSMF},
		Window: analytics.Window{Start: evening, End: evening.Add(time.Hour)},
	}); err != analytics.ErrUnavailable {
		t.Errorf("SMF without history: %v", err)
	}
}

// TestPredictBoundedLoad: a history at full load gives an upper interval above 100; the predicted
// average and peak stay within the 0..100 of nfLoadLevelAverage / nfLoadLevelpeak.
func TestPredictBoundedLoad(t *testing.T) {
	nrf := discoveries(t, 10, nil, nil)
	now := t0.Add(10 * time.Minute)
	target := now.Add(time.Hour).Truncate(time.Hour)
	h := memory.New(memory.Options{Clock: clock.NewManual(now)}).History()
	var pts []store.HistoryPoint
	for i := 1; i <= 4*1440; i++ {
		// The predicted hour of day is always at full load; the other hours alternate from day
		// to day, so the seasonal errors (the interval) are +-40 and the upper bound passes 100.
		at := now.Add(-time.Duration(i) * time.Minute)
		peak := 100.0
		if at.Hour() != target.Hour() && (at.YearDay()%2 == 0) {
			peak = 60
		}
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: amfType, store.SubjectNFInstanceID: oldAMF},
			Start: at, Interval: time.Minute,
			Values: map[string]float64{"load_mean": peak - 5, "load_max": peak},
		})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	p := forecast.New(forecast.Options{History: h, Clock: clock.NewManual(now), Confidence: fixedConfidence(70)})
	e := New(nrf, nil, nil).WithPredictor(p, func() time.Time { return now })
	res, err := e.Predict(analytics.Query{Prediction: true, Window: analytics.Window{Start: target, End: target.Add(time.Hour)}})
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range res.NfLoad {
		t.Logf("average %v peak %v", *info.NfLoadLevelAverage, *info.NfLoadLevelpeak)
		for name, v := range map[string]*int{"average": info.NfLoadLevelAverage, "peak": info.NfLoadLevelpeak} {
			if v == nil {
				t.Errorf("%s missing", name)
			} else if *v < 0 || *v > 100 {
				t.Errorf("%s %d outside 0..100", name, *v)
			}
		}
	}
	if len(res.NfLoad) == 0 {
		t.Fatal("no prediction")
	}
}

// TestLoadPercentKeepsZero: the load fields are 0..100 (TS 29.520 nfLoadLevelAverage /
// nfLoadLevelpeak; TS 29.510 load "within the range 0 to 100"): an idle NF's 0 is a legitimate
// value and is kept, unlike the NfStatus shares (SamplingRatio, 1..100), where a status that did
// not occur is left out instead.
func TestLoadPercentKeepsZero(t *testing.T) {
	for _, c := range []struct {
		in   float64
		want int
	}{{0, 0}, {0.4, 0}, {-3, 0}, {57.5, 58}, {100, 100}, {140, 100}} {
		if got := loadPercent(c.in); got != c.want {
			t.Errorf("loadPercent(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}
