// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

type fixedUEs []UESample

func (f fixedUEs) UESamples(gen.Snssai, time.Time, time.Time) []UESample { return f }

// TestNumOfUes: NUM_OF_UE_REG is accepted with a UE source and computed time-weighted; refused
// without one.
func TestNumOfUes(t *testing.T) {
	src := fixedSource{slices: []Slice{{Snssai: sliceA, Capacity: 10}}, samples: [][]Sample{series(2, 2, 2, 2, 2, 2)}}
	e := NewNsiEngine(src)
	subset := []gen.AnalyticsSubset{gen.AnalyticsSubsetNUMOFUEREG}
	attrs := filterAttrs(t, map[string]any{"anySlice": true, "listOfAnaSubsets": subset})
	if bad := e.CheckEventFilter(attrs); len(bad) == 0 {
		t.Error("NUM_OF_UE_REG accepted without a UE source")
	}
	// 4 UEs for the first 20 s, 8 for the last 40 s: mean 6.667, variance 3.556.
	e.WithUEs(fixedUEs{{At: t0.Add(-time.Minute), UEs: 4}, {At: t0.Add(20 * time.Second), UEs: 8}})
	if bad := e.CheckEventFilter(attrs); len(bad) != 0 {
		t.Fatalf("refused: %v", bad)
	}
	q := queryAll(t0, t0.Add(time.Minute))
	q.Subsets = subset
	res, err := e.Compute(q)
	if err != nil || len(res.Nsi) != 1 || res.Nsi[0].NumOfUes == nil {
		t.Fatalf("%+v %v", res, err)
	}
	if n := res.Nsi[0].NumOfUes; math.Abs(float64(n.Number)-20.0/3) > 1e-4 || math.Abs(float64(n.Variance)-32.0/9) > 1e-4 {
		t.Errorf("numOfUes %+v", n)
	}
}

// TestNsiPredict: the level comes from the forecast sessions; timePeriod and confidence are given
// only with NsiLoadExt; slices without history are left out.
func TestNsiPredict(t *testing.T) {
	now := t0
	h := memory.New(memory.Options{Clock: clock.NewManual(now)}).History()
	var pts []store.HistoryPoint
	for i := 1; i <= 1440+60; i++ {
		at := now.Add(-time.Duration(i) * time.Minute)
		pts = append(pts,
			store.HistoryPoint{
				Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: keyA},
				Start: at, Interval: time.Minute, Values: map[string]float64{"sessions_mean": 4},
			},
			store.HistoryPoint{
				Series: store.SeriesSliceUEs, Subject: map[string]string{store.SubjectSnssai: keyA},
				Start: at, Interval: time.Minute, Values: map[string]float64{"ues_mean": 6},
			})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	src := fixedSource{slices: []Slice{{Snssai: sliceA, Capacity: 10}, {Snssai: sliceB, Capacity: 4}}, samples: [][]Sample{nil, nil}}
	e := NewNsiEngine(src).WithUEs(fixedUEs{}).WithPredictor(forecast.New(forecast.Options{History: h, Clock: clock.NewManual(now)}))
	q := analytics.Query{
		Prediction: true, AnySlice: true, Window: analytics.Window{Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)},
		Subsets: []gen.AnalyticsSubset{gen.AnalyticsSubsetNUMOFPDUSESSESTBL, gen.AnalyticsSubsetNUMOFUEREG},
	}
	res, err := e.Predict(q)
	if err != nil || len(res.Nsi) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	info := res.Nsi[0]
	if info.LoadLevelInformation != 40 || info.NumOfPduSess.Number != 4 || info.NumOfUes.Number != 6 || info.TimePeriod != nil || info.Confidence != nil {
		t.Errorf("without NsiLoadExt: %+v", info)
	}
	q.Features = features.Of(analytics.FeatureNsiLoadExt)
	if res, err = e.Predict(q); err != nil {
		t.Fatal(err)
	}
	if info := res.Nsi[0]; info.TimePeriod == nil || !info.TimePeriod.StartTime.Equal(now.Add(time.Hour)) || info.Confidence == nil || *info.Confidence != 0 {
		t.Errorf("with NsiLoadExt: %+v", info)
	}
}

func filterAttrs(t *testing.T, v map[string]any) map[string]json.RawMessage {
	t.Helper()
	out := map[string]json.RawMessage{}
	for k, x := range v {
		b, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		out[k] = b
	}
	return out
}
