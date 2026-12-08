// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package netperf

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// The cells of the test gNBs.
const (
	cell1 = "pci-1"
	cell2 = "pci-2"
)

var ranT0 = time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)

func ranTai(tac string) gen.Tai { return gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: tac} }

func ranEngine(t *testing.T, minutes map[string][]int, ho map[int][2]float64) *Engine {
	t.Helper()
	h := memory.New(memory.Options{}).History()
	var pts []store.HistoryPoint
	for cell, ms := range minutes {
		for _, m := range ms {
			pts = append(pts, store.HistoryPoint{
				Series: store.SeriesRANCell, Subject: map[string]string{store.SubjectCell: cell},
				Start: ranT0.Add(time.Duration(m) * time.Minute), Interval: time.Minute, Values: map[string]float64{"reports": 60},
			})
		}
	}
	for m, v := range ho {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesRANCell, Subject: map[string]string{store.SubjectCell: "cucp"},
			Start: ranT0.Add(time.Duration(m) * time.Minute), Interval: time.Minute,
			Values: map[string]float64{valHoExeReq: v[0], valHoExeSucc: v[1]},
		})
	}
	if err := h.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	e := New(nil, nil).WithRAN(h, []RANNode{
		{Name: "a", Tai: ranTai("000001"), Cells: []string{cell1}, CUCP: "cucp"},
		{Name: "b", Tai: ranTai("000001"), Cells: []string{cell2}},
	})
	e.now = func() time.Time { return ranT0.Add(time.Hour) }
	return e
}

func query(types ...gen.NetworkPerfType) analytics.Query {
	return analytics.Query{
		Tais: []gen.Tai{ranTai("000001")}, NwPerfTypes: types,
		Window: analytics.Window{Start: ranT0, End: ranT0.Add(3 * time.Minute)},
	}
}

func TestGNBActiveRatio(t *testing.T) {
	// gNB a has a record in each of the 3 minutes, b misses minute 1: 1 of 2 up.
	e := ranEngine(t, map[string][]int{cell1: {0, 1, 2}, cell2: {0, 2}}, nil)
	res, err := e.Compute(query(gen.NetworkPerfTypeGNBACTIVERATIO))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.NwPerf) != 1 || *res.NwPerf[0].NwPerfType != gen.NetworkPerfTypeGNBACTIVERATIO ||
		res.NwPerf[0].RelativeRatio == nil || *res.NwPerf[0].RelativeRatio != 50 || res.NwPerf[0].AbsoluteNum != nil {
		t.Fatalf("result %s", nwPerfJSON(t, res.NwPerf))
	}
	// None up: 0 % is not a SamplingRatio, so absoluteNum 0.
	e = ranEngine(t, map[string][]int{cell1: {0}, cell2: {2}}, nil)
	if res, err = e.Compute(query(gen.NetworkPerfTypeGNBACTIVERATIO)); err != nil {
		t.Fatal(err)
	}
	if len(res.NwPerf) != 1 || res.NwPerf[0].RelativeRatio != nil || res.NwPerf[0].AbsoluteNum == nil || *res.NwPerf[0].AbsoluteNum != 0 {
		t.Fatalf("result %s", nwPerfJSON(t, res.NwPerf))
	}
}

func TestHOSuccRatio(t *testing.T) {
	e := ranEngine(t, map[string][]int{cell1: {0, 1, 2}}, map[int][2]float64{0: {3, 3}, 1: {1, 0}})
	res, err := e.Compute(query(gen.NetworkPerfTypeHOSUCCRATIO))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.NwPerf) != 1 || *res.NwPerf[0].RelativeRatio != 75 {
		t.Fatalf("result %s", nwPerfJSON(t, res.NwPerf))
	}
	// No handover attempted: no entry, and nothing else asked: unavailable.
	e = ranEngine(t, map[string][]int{cell1: {0, 1, 2}}, map[int][2]float64{0: {0, 0}})
	if _, err := e.Compute(query(gen.NetworkPerfTypeHOSUCCRATIO)); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no attempts: err %v", err)
	}
}

func TestRANTypesChecked(t *testing.T) {
	plain := New(nil, nil)
	if bad := plain.checkType(gen.NetworkPerfTypeGNBACTIVERATIO, "x"); len(bad) == 0 {
		t.Error("GNB_ACTIVE_RATIO accepted without RAN PM")
	}
	e := ranEngine(t, nil, nil)
	for _, ty := range []gen.NetworkPerfType{gen.NetworkPerfTypeGNBACTIVERATIO, gen.NetworkPerfTypeHOSUCCRATIO, gen.NetworkPerfTypeNUMOFUE} {
		if bad := e.checkType(ty, "x"); len(bad) != 0 {
			t.Errorf("%s refused: %v", ty, bad)
		}
	}
	for _, ty := range []gen.NetworkPerfType{gen.NetworkPerfTypeGNBRSCUSAGEOVERALLTRAFFIC, gen.NetworkPerfTypeSESSSUCCRATIO} {
		if bad := e.checkType(ty, "x"); len(bad) == 0 {
			t.Errorf("%s accepted", ty)
		}
	}
}

func TestCompleteMinutesExcludeCurrent(t *testing.T) {
	w := analytics.Window{Start: ranT0, End: ranT0.Add(10 * time.Minute)}
	if got := completeMinutes(w, ranT0.Add(2*time.Minute+30*time.Second)); len(got) != 2 {
		t.Errorf("minutes %v", got)
	}
}

func TestGNBActiveRatioWaitsForSettledMinutes(t *testing.T) {
	// Records up to minute 1; at 10:04 minute 2 is not settled yet: the gNB is up for 0..1.
	e := ranEngine(t, map[string][]int{cell1: {0, 1}, cell2: {0, 1}}, nil)
	e.now = func() time.Time { return ranT0.Add(4*time.Minute + 30*time.Second) }
	res, err := e.Compute(query(gen.NetworkPerfTypeGNBACTIVERATIO))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.NwPerf) != 1 || res.NwPerf[0].RelativeRatio == nil || *res.NwPerf[0].RelativeRatio != 100 {
		t.Fatalf("result %s", nwPerfJSON(t, res.NwPerf))
	}
	// A window that has no settled minute yet: unavailable.
	e.now = func() time.Time { return ranT0.Add(2 * time.Minute) }
	if _, err := e.Compute(query(gen.NetworkPerfTypeGNBACTIVERATIO)); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("unsettled window: %v", err)
	}
}

// nwPerfJSON is the JSON of entries, for failure messages.
func nwPerfJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestRANTypesAreNotPredicted: only NUM_OF_UE is predicted; a prediction query naming RAN
// types alone is refused (not answered with the UE count), one that includes NUM_OF_UE is not.
func TestRANTypesAreNotPredicted(t *testing.T) {
	e := New(nil, nil)
	if why := e.PredictsQuery(query(gen.NetworkPerfTypeHOSUCCRATIO)); why == "" {
		t.Error("HO_SUCC_RATIO predicted")
	}
	if why := e.PredictsQuery(query(gen.NetworkPerfTypeGNBACTIVERATIO, gen.NetworkPerfTypeHOSUCCRATIO)); why == "" {
		t.Error("RAN types predicted")
	}
	for _, q := range []analytics.Query{query(), query(gen.NetworkPerfTypeNUMOFUE), query(gen.NetworkPerfTypeHOSUCCRATIO, gen.NetworkPerfTypeNUMOFUE)} {
		if why := e.PredictsQuery(q); why != "" {
			t.Errorf("%v: %s", q.NwPerfTypes, why)
		}
	}
	if _, err := e.Predict(query(gen.NetworkPerfTypeHOSUCCRATIO)); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("Predict of HO_SUCC_RATIO: %v", err)
	}
}
