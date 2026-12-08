// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

func nsiOf(a, b []Sample) *NsiEngine {
	return NewNsiEngine(fixedSource{
		slices:  []Slice{{Snssai: sliceA, Capacity: 10}, {Snssai: sliceB, Capacity: 4}},
		samples: [][]Sample{a, b},
	})
}

// TestNsiStatistics: loadLevelInformation equals the SLICE_LOAD_LEVEL value of the same window;
// numOfPduSess is the mean and the population variance of the samples, only with its subset;
// exceedLoadLevelThrInd only with its subset and a threshold, false below it.
func TestNsiStatistics(t *testing.T) {
	a, b := series(2, 4, 6, 8), series(1, 3)
	q := queryAll(t0, t0.Add(time.Minute))
	slice, err := engineOf(a, b).Compute(q)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := nsiOf(a, b).Compute(q)
	if err != nil || len(plain.Nsi) != 2 {
		t.Fatalf("%+v %v", plain, err)
	}
	for i, info := range plain.Nsi {
		if info.LoadLevelInformation != slice.Slices[i].LoadLevelInformation || Key(info.Snssai) != Key(slice.Slices[i].Snssais[0]) ||
			info.NumOfPduSess != nil || info.ExceedLoadLevelThrInd != nil {
			t.Errorf("entry %d: %+v, want the slice level %d and nothing else", i, info, slice.Slices[i].LoadLevelInformation)
		}
	}

	thr := 60
	q.Subsets = []gen.AnalyticsSubset{gen.AnalyticsSubsetNUMOFPDUSESSESTBL, gen.AnalyticsSubsetEXCEEDLOADLEVELTHRIND}
	q.LevelThreshold = &thr
	full, err := nsiOf(a, b).Compute(q)
	if err != nil {
		t.Fatal(err)
	}
	// Slice A: 2, 4, 6, 8 → mean 5, variance (9+1+1+9)/4 = 5, level 50 (< 60). Slice B: 1, 3 →
	// mean 2, variance 1, level 50 (2 of 4).
	for i, want := range []struct{ mean, variance float64 }{{5, 5}, {2, 1}} {
		info := full.Nsi[i]
		if info.NumOfPduSess == nil || math.Abs(float64(info.NumOfPduSess.Number)-want.mean) > 1e-6 ||
			math.Abs(float64(info.NumOfPduSess.Variance)-want.variance) > 1e-6 {
			t.Errorf("entry %d numOfPduSess %+v, want %v", i, info.NumOfPduSess, want)
		}
		if info.ExceedLoadLevelThrInd == nil || *info.ExceedLoadLevelThrInd {
			t.Errorf("entry %d exceedLoadLevelThrInd %v, want false (level %d < 60)", i, info.ExceedLoadLevelThrInd, info.LoadLevelInformation)
		}
	}
	if full.Samples != 6 || len(full.Provenance) != 2 {
		t.Errorf("samples %d, provenance %d", full.Samples, len(full.Provenance))
	}

	// The indicator needs a threshold: the subset alone gives none.
	q.LevelThreshold = nil
	if r, err := nsiOf(a, b).Compute(q); err != nil || r.Nsi[0].ExceedLoadLevelThrInd != nil {
		t.Error("exceedLoadLevelThrInd without a threshold")
	}
}

// TestNsiFiltersCrossedUnavailable: the slice filter and maxObjectNbr; Crossed keys per slice and
// threshold; no sample in the window is ErrUnavailable.
func TestNsiFiltersCrossedUnavailable(t *testing.T) {
	e := nsiOf(series(5), series(4))
	q := queryAll(t0, t0.Add(time.Minute))
	q.Snssais = []gen.Snssai{sliceB}
	if r, err := e.Compute(q); err != nil || len(r.Nsi) != 1 || Key(r.Nsi[0].Snssai) != Key(sliceB) || r.Nsi[0].LoadLevelInformation != 100 {
		t.Errorf("filtered: %+v", r.Nsi)
	}
	q = queryAll(t0, t0.Add(time.Minute))
	q.MaxObjects = 1
	if r, err := e.Compute(q); err != nil || len(r.Nsi) != 1 {
		t.Errorf("maxObjectNbr 1: %d entries", len(r.Nsi))
	}
	all, err := e.Compute(queryAll(t0, t0.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	thr := 60
	cs := e.Crossed(all, analytics.Threshold{LoadLevel: &thr})
	if len(cs) != 1 || cs[0].Key != "nsi|"+Key(sliceB)+"|level>=60" || cs[0].Nsi == nil || cs[0].Slice != nil {
		t.Errorf("crossings %+v, want slice B only (100 ≥ 60; A is 50)", cs)
	}
	if _, err := e.Compute(queryAll(t0.Add(time.Hour), t0.Add(2*time.Hour))); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no samples in the window: %v, want ErrUnavailable", err)
	}
}

// TestNsiChecks: the value checks of both APIs (the contract tests check the answers).
func TestNsiChecks(t *testing.T) {
	attrs := func(s string) map[string]json.RawMessage {
		m := map[string]json.RawMessage{}
		if err := json.Unmarshal([]byte(s), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	e := NewNsiEngine(fixedSource{})
	params := func(ps []gen.InvalidParam) []string {
		var out []string
		for _, p := range ps {
			out = append(out, p.Param)
		}
		return out
	}
	for name, tc := range map[string]struct {
		filter string
		want   []string
	}{
		"ok": {`{"nsiIdInfos": [{"snssai": {"sst": 1}}], "listOfAnaSubsets": ["NUM_OF_PDU_SESS_ESTBL"]}`, nil},
		// The missing selector is MissingSelector's (TS 29.500 MANDATORY_QUERY_PARAM_*), not a
		// wrong value of an optional parameter.
		"no filter":         {"", nil},
		"nsiIds and no sst": {`{"nsiIdInfos": [{"nsiIds": ["x"]}]}`, []string{"nsiIdInfos/0/snssai", "nsiIdInfos/0/nsiIds"}},
		"exceed":            {`{"anySlice": true, "listOfAnaSubsets": ["EXCEED_LOAD_LEVEL_THR_IND"]}`, []string{"listOfAnaSubsets/0"}},
	} {
		var m map[string]json.RawMessage
		if tc.filter != "" {
			m = attrs(tc.filter)
		}
		if got := params(e.CheckEventFilter(m)); len(got) != len(tc.want) || (len(got) > 0 && got[0] != tc.want[0]) {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
	bad, missing := e.CheckSubscription(attrs(`{"anySlice": true, "nsiLevelThrds": [1], "listOfAnaSubsets": ["EXCEED_LOAD_LEVEL_THR_IND"]}`), false)
	if len(bad) != 0 || len(missing) != 0 {
		t.Errorf("threshold subscription: bad %v missing %v", params(bad), params(missing))
	}
	bad, _ = e.CheckSubscription(attrs(`{"anySlice": true, "nsiLevelThrds": [1], "listOfAnaSubsets": ["EXCEED_LOAD_LEVEL_THR_IND"]}`), true)
	if got := params(bad); len(got) != 2 || got[0] != "nsiLevelThrds" || got[1] != "listOfAnaSubsets/0" {
		t.Errorf("periodic: %v, want nsiLevelThrds and listOfAnaSubsets/0", got)
	}
	if _, missing = e.CheckSubscription(attrs(`{"anySlice": false}`), false); len(missing) != 1 || missing[0].Param != "nsiIdInfos" {
		t.Errorf("no slice: missing %v", params(missing))
	}
	// The event-filter selector: nsiIdInfos or anySlice=true.
	for name, tc := range map[string]struct {
		filter  string
		missing bool
	}{
		"none": {"", true}, "empty": {`{}`, true}, "anySlice false": {`{"anySlice": false}`, true},
		"anySlice true": {`{"anySlice": true}`, false}, "nsiIdInfos": {`{"nsiIdInfos": [{"snssai": {"sst": 1}}]}`, false},
	} {
		var m map[string]json.RawMessage
		if tc.filter != "" {
			m = attrs(tc.filter)
		}
		if got := len(e.MissingSelector(m)) > 0; got != tc.missing {
			t.Errorf("selector %s: missing %v, want %v", name, got, tc.missing)
		}
	}
}

// TestSliceSelector: SLICE_LOAD_LEVEL / LOAD_LEVEL_INFORMATION must name the slices (TS 23.288
// V18.13.0 clause 6.3.1; TS 29.520 EventFilter and EventSubscription NOTE 1): snssais (snssaia in
// a subscription) or anySlice=true; an empty list or a wrong type is a wrong value.
func TestSliceSelector(t *testing.T) {
	attrs := func(s string) map[string]json.RawMessage {
		var m map[string]json.RawMessage
		if err := json.Unmarshal([]byte(s), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	e := NewEngine(fixedSource{})
	for name, tc := range map[string]struct {
		filter           string
		missing, invalid bool
	}{
		"none":           {"", true, false},
		"empty":          {`{}`, true, false},
		"anySlice false": {`{"anySlice": false}`, true, false},
		"anySlice true":  {`{"anySlice": true}`, false, false},
		"snssais":        {`{"snssais": [{"sst": 1, "sd": "010203"}]}`, false, false},
		"both":           {`{"snssais": [{"sst": 1}], "anySlice": true}`, false, false},
		"empty snssais":  {`{"snssais": []}`, true, true},
		"snssais object": {`{"snssais": {"sst": 1}}`, true, true},
		"anySlice text":  {`{"anySlice": "yes"}`, true, true},
	} {
		var m map[string]json.RawMessage
		if tc.filter != "" {
			m = attrs(tc.filter)
		}
		if got := len(e.MissingSelector(m)) > 0; got != tc.missing {
			t.Errorf("event-filter %s: missing %v, want %v", name, got, tc.missing)
		}
		if got := len(e.CheckEventFilter(m)) > 0; got != tc.invalid {
			t.Errorf("event-filter %s: invalid %v, want %v", name, got, tc.invalid)
		}
		sub := strings.ReplaceAll(tc.filter, "snssais", "snssaia")
		var sm map[string]json.RawMessage
		if sub != "" {
			sm = attrs(sub)
		}
		bad, missing := e.CheckSubscription(sm, true)
		if (len(bad) > 0) != tc.invalid || (len(missing) > 0) != (tc.missing && !tc.invalid) {
			t.Errorf("subscription %s: bad %v missing %v", name, bad, missing)
		}
		if len(missing) > 0 && missing[0].Param != "snssaia" {
			t.Errorf("subscription %s: missing names %q, want snssaia", name, missing[0].Param)
		}
	}
}
