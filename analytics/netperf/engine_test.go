// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package netperf

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

var (
	t0   = time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	taA  = gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}
	taB  = gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000002"}
	taC  = gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000003"} // not configured
	amf1 = "8f028760-0000-4000-8000-000000000001"
	amf2 = "8f028760-0000-4000-8000-000000000002"
)

// counter: TA A has 2 UEs for the first half of the window and 6 for the second (two AMFs:
// 2+0, then 2+4); TA B has 1 throughout.
func counter(t *testing.T) *uecount.Counter {
	t.Helper()
	clk := clock.NewManual(t0.Add(10 * time.Minute))
	c := uecount.New(time.Hour, clk, nil)
	c.ObserveUesInTA(amf1, taA, 2, t0)
	c.ObserveUesInTA(amf2, taA, 0, t0)
	c.ObserveUesInTA(amf2, taA, 4, t0.Add(5*time.Minute))
	c.ObserveUesInTA(amf1, taB, 1, t0)
	return c
}

func window() analytics.Window { return analytics.Window{Start: t0, End: t0.Add(10 * time.Minute)} }

// TestNumberOfUEsPerTA: one NUM_OF_UE entry per requested configured TA, the time-weighted mean
// summed over the AMFs, rounded; an unconfigured TA is left out; no anaPeriod, no confidence.
func TestNumberOfUEsPerTA(t *testing.T) {
	e := New(counter(t), []gen.Tai{taA, taB})
	res, err := e.Compute(analytics.Query{Window: window(), Tais: []gen.Tai{taA, taC, taB, taA}})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.NwPerf) != 2 {
		t.Fatalf("%+v", res.NwPerf)
	}
	for i, want := range []struct {
		tac string
		n   int
	}{{"000001", 4}, {"000002", 1}} {
		in := res.NwPerf[i]
		if in.NetworkArea == nil || in.NetworkArea.Tais == nil || len(*in.NetworkArea.Tais) != 1 || (*in.NetworkArea.Tais)[0].Tac != want.tac ||
			in.NwPerfType == nil || *in.NwPerfType != gen.NetworkPerfTypeNUMOFUE || in.AbsoluteNum == nil || *in.AbsoluteNum != want.n ||
			in.AnaPeriod != nil || in.Confidence != nil || in.RelativeRatio != nil {
			t.Errorf("entry %d: %+v, want TA %s with %d UEs", i, in, want.tac, want.n)
		}
	}
	if res.Empty() {
		t.Error("result reported empty")
	}
	// maxObjectNbr bounds the list.
	if res, err := e.Compute(analytics.Query{Window: window(), Tais: []gen.Tai{taA, taB}, MaxObjects: 1}); err != nil || len(res.NwPerf) != 1 {
		t.Errorf("maxObjects: %d entries, %v", len(res.NwPerf), err)
	}
	// Only unconfigured TAs: an empty result (data exists, none matching).
	if res, err := e.Compute(analytics.Query{Window: window(), Tais: []gen.Tai{taC}}); err != nil || !res.Empty() {
		t.Errorf("unconfigured: %+v %v", res, err)
	}
	// No counts at all: unavailable.
	empty := New(uecount.New(time.Hour, clock.NewManual(t0), nil), []gen.Tai{taA})
	if _, err := empty.Compute(analytics.Query{Window: window(), Tais: []gen.Tai{taA}}); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no data: %v", err)
	}
}

func raw(s string) json.RawMessage { return json.RawMessage(s) }

// TestRequestsChecked: the area must be TAIs only, NUM_OF_UE the only type; a subscription needs
// networkArea and nwPerfRequs and carries no thresholds or ordering.
func TestRequestsChecked(t *testing.T) {
	e := New(counter(t), []gen.Tai{taA})
	tai := `{"tais":[{"plmnId":{"mcc":"001","mnc":"01"},"tac":"000001"}]}`
	if bad := e.CheckEventFilter(map[string]json.RawMessage{attrNetworkArea: raw(tai), attrNwPerfTypes: raw(`["NUM_OF_UE"]`)}); len(bad) != 0 {
		t.Errorf("valid filter refused: %+v", bad)
	}
	for name, c := range map[string]struct {
		attrs map[string]json.RawMessage
		want  string
	}{
		"cells":              {map[string]json.RawMessage{attrNetworkArea: raw(`{"ncgis":[{"plmnId":{"mcc":"001","mnc":"01"},"nrCellId":"000000001"}]}`)}, "networkArea/ncgis"},
		"empty tais":         {map[string]json.RawMessage{attrNetworkArea: raw(`{"tais":[]}`)}, "networkArea/tais"},
		"bad tac":            {map[string]json.RawMessage{attrNetworkArea: raw(`{"tais":[{"plmnId":{"mcc":"001","mnc":"01"},"tac":"01"}]}`)}, "networkArea/tais/0"},
		"other type":         {map[string]json.RawMessage{attrNetworkArea: raw(tai), attrNwPerfTypes: raw(`["NUM_OF_UE","HO_SUCC_RATIO"]`)}, "nwPerfTypes/1"},
		"snpn tracking area": {map[string]json.RawMessage{attrNetworkArea: raw(`{"tais":[{"plmnId":{"mcc":"001","mnc":"01"},"tac":"000001","nid":"00000000001"}]}`)}, "nid"},
	} {
		bad := e.CheckEventFilter(c.attrs)
		if len(bad) == 0 || !strings.Contains(bad[0].Param, c.want) {
			t.Errorf("%s: %+v, want a param %q", name, bad, c.want)
		}
	}
	// Missing mandatory attributes are reported by MissingSelector (TS 29.520 V18.15.0 clause
	// 4.3.2.2.2: nwPerfTypes always, networkArea with anyUe), not by CheckEventFilter.
	for name, c := range map[string]struct {
		attrs map[string]json.RawMessage
		want  []string
	}{
		"nothing":      {map[string]json.RawMessage{}, []string{attrNwPerfTypes, attrNetworkArea}},
		"no area":      {map[string]json.RawMessage{attrNwPerfTypes: raw(`["NUM_OF_UE"]`)}, []string{attrNetworkArea}},
		"no type":      {map[string]json.RawMessage{attrNetworkArea: raw(tai)}, []string{attrNwPerfTypes}},
		"both present": {map[string]json.RawMessage{attrNetworkArea: raw(tai), attrNwPerfTypes: raw(`["NUM_OF_UE"]`)}, nil},
	} {
		got := e.MissingSelector(c.attrs)
		if len(got) != len(c.want) {
			t.Errorf("%s: MissingSelector %+v, want %v", name, got, c.want)
			continue
		}
		for i, w := range c.want {
			if !strings.HasSuffix(got[i].Param, w) {
				t.Errorf("%s: MissingSelector %+v, want %v", name, got, c.want)
			}
		}
		if bad := e.CheckEventFilter(c.attrs); len(bad) != 0 {
			t.Errorf("%s: CheckEventFilter reports missing attributes: %+v", name, bad)
		}
	}
	reqs := `[{"nwPerfType":"NUM_OF_UE"}]`
	anyUe := raw(`{"anyUe":true}`)
	if bad, missing := e.CheckSubscription(map[string]json.RawMessage{attrNetworkArea: raw(tai), attrNwPerfRequs: raw(reqs), attrTgtUe: anyUe}, true); len(bad)+len(missing) != 0 {
		t.Errorf("valid subscription refused: %+v %+v", bad, missing)
	}
	if _, missing := e.CheckSubscription(map[string]json.RawMessage{}, true); len(missing) != 3 {
		t.Errorf("missing %+v, want tgtUe, networkArea and nwPerfRequs", missing)
	}
	if bad, _ := e.CheckSubscription(map[string]json.RawMessage{
		attrNetworkArea: raw(tai), attrNwPerfRequs: raw(reqs),
		attrTgtUe: raw(`{"supis":["imsi-001010000000001"]}`),
	}, true); len(bad) == 0 {
		t.Error("a SUPI target accepted")
	}
	for _, r := range []string{`[{"nwPerfType":"NUM_OF_UE","absoluteNum":5}]`, `[{"nwPerfType":"NUM_OF_UE","orderCriterion":"NUMBER_OF_UES"}]`, `[{"nwPerfType":"SESS_SUCC_RATIO"}]`} {
		if bad, _ := e.CheckSubscription(map[string]json.RawMessage{attrNetworkArea: raw(tai), attrNwPerfRequs: raw(r), attrTgtUe: anyUe}, true); len(bad) == 0 {
			t.Errorf("%s accepted", r)
		}
	}
}
