// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package abnormal

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

var (
	t0  = time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	taA = gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}
	taB = gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000002"}
)

type clk struct{ t time.Time }

func (c *clk) now() time.Time { return c.t }

// newWindows builds windows whose first complete window starts at t0, and a way to fill one window per
// call with affected (A→B→A→B) and unaffected (A→B) UEs in a TA. The SUPIs are synthetic, made
// at run time.
func newWindows() (*ueprivate.Windows, func(tai gen.Tai, affected, unaffected int), *clk, *[]string) {
	c := &clk{t: t0.Add(-time.Minute)}
	w := ueprivate.New(ueprivate.Options{Now: c.now, Classifiers: map[string]ueprivate.Classifier{ExceptionPingPong: ueprivate.PingPong(2)}})
	w.CollectionState(true, c.t) // the AMF collection is complete throughout
	var used []string
	next := t0
	fill := func(tai gen.Tai, affected, unaffected int) {
		c.t = next.Add(time.Second)
		next = next.Add(15 * time.Minute)
		key := uecount.TAIKey(tai)
		for i := range affected + unaffected {
			s := fmt.Sprintf("imsi-00101%010d", rand.Int64N(1e10))
			used = append(used, s)
			cells := []string{"A", "B"}
			if i < affected {
				cells = []string{"A", "B", "A", "B"}
			}
			for _, cell := range cells {
				w.ObserveCell(s, key, cell)
			}
		}
	}
	return w, fill, c, &used
}

func query(tais ...gen.Tai) analytics.Query {
	return analytics.Query{Tais: tais, Window: analytics.Window{Start: t0, End: t0.Add(2 * time.Hour)}}
}

func TestComputeAggregateOnly(t *testing.T) {
	w, fill, c, used := newWindows()
	fill(taA, 6, 14) // 30 %
	fill(taA, 12, 8) // 60 %
	c.t = t0.Add(time.Hour)
	res, err := New(w).Compute(query(taA))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Abnormal) != 1 {
		t.Fatalf("entries %+v", res.Abnormal)
	}
	ab := res.Abnormal[0]
	if ab.Excep.ExcepId != gen.PINGPONGACROSSCELLS || ab.Ratio == nil || *ab.Ratio != 45 || // 18 of 40 UE-windows
		ab.Excep.ExcepTrend == nil || *ab.Excep.ExcepTrend != gen.UP {
		t.Errorf("entry %+v ratio %v trend %v", ab, *ab.Ratio, *ab.Excep.ExcepTrend)
	}
	// No SUPI list (privacy deviation), no excepLevel (no threshold to
	// compare with), no tm (the UE's entry time is not kept); locArea is kept.
	if ab.Supis != nil || ab.Excep.ExcepLevel != nil || ab.Confidence != nil || ab.AddtMeasInfo == nil || ab.AddtMeasInfo.Circums == nil {
		t.Errorf("entry carries more or less than the aggregate: %+v", ab)
	}
	circ := (*ab.AddtMeasInfo.Circums)[0]
	if circ.Freq != nil || circ.Vol != nil || circ.Tm != nil || circ.LocArea == nil || (*circ.LocArea.Tais)[0] != taA {
		t.Errorf("circumstance %+v", circ)
	}
	body, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range *used {
		if strings.Contains(string(body), s[len("imsi-"):]) {
			t.Fatal("a SUPI reached the result")
		}
	}
}

// TestComputeGuard: a TA whose windows fail k on either side yields no entry; a period without
// any complete window is unavailable. A period the process ran through without any observation
// is answered like a TA below k, not as unavailable (privacy: otherwise the answer tells a
// TA with one UE from a TA with none).
func TestComputeGuard(t *testing.T) {
	w, fill, c, _ := newWindows()
	fill(taA, 4, 20) // too few affected
	fill(taB, 20, 3) // too few unaffected
	c.t = t0.Add(time.Hour)
	res, err := New(w).Compute(query(taA, taB))
	if err != nil || len(res.Abnormal) != 0 {
		t.Errorf("guarded windows released: %+v %v", res.Abnormal, err)
	}
	empty, _, ec, _ := newWindows()
	ec.t = t0.Add(10 * time.Minute) // only the incomplete start window has closed
	if _, err := New(empty).Compute(query(taA)); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no window: %v, want unavailable", err)
	}
	ec.t = t0.Add(time.Hour) // three complete windows without any observation
	if res, err := New(empty).Compute(query(taA)); err != nil || len(res.Abnormal) != 0 {
		t.Errorf("idle windows: %+v %v, want no entry and no error", res.Abnormal, err)
	}
}

func raw(s string) map[string]json.RawMessage {
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		panic(err)
	}
	return m
}

func TestCheckSubscription(t *testing.T) {
	e := New(nil)
	const ok = `"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}], "networkArea": {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}`
	for _, tc := range []struct {
		name, attrs      string
		periodic         bool
		bad, missing     int
		badParamContains string
	}{
		{"ok", `{` + ok + `}`, true, 0, 0, ""},
		{"threshold method", `{` + ok + `}`, false, 1, 0, "notificationMethod"},
		{"exptAnaType", `{"tgtUe": {"anyUe": true}, "exptAnaType": "MOBILITY", "networkArea": {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}}`, true, 1, 0, "exptAnaType"},
		{"other exception", `{"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "UNEXPECTED_UE_LOCATION"}], "networkArea": {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}}`, true, 1, 0, "excepRequs/0/excepId"},
		{"level threshold", `{"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS", "excepLevel": 10}], "networkArea": {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}}`, true, 1, 0, "excepRequs/0/excepLevel"},
		{"a SUPI target", `{"tgtUe": {"supis": ["` + testids.SUPI(0) + `"]}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}], "networkArea": {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}}`, true, 1, 0, "tgtUe"},
		{"cells as area", `{"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}], "networkArea": {"ncgis": []}}`, true, 2, 0, "networkArea"},
		{"nothing", `{}`, true, 0, 2, ""}, // tgtUe, excepRequs; the area is not a mandatory IE
		{"no area: not a missing IE", `{"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}]}`, true, 0, 0, ""},
	} {
		bad, missing := e.CheckSubscription(raw(tc.attrs), tc.periodic)
		if len(bad) != tc.bad || len(missing) != tc.missing {
			t.Errorf("%s: bad %+v missing %+v", tc.name, bad, missing)
			continue
		}
		if tc.badParamContains != "" && !strings.Contains(bad[0].Param, tc.badParamContains) {
			t.Errorf("%s: bad names %q", tc.name, bad[0].Param)
		}
	}
}

func TestEventFilter(t *testing.T) {
	e := New(nil)
	area := `"networkArea": {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}`
	if bad := e.CheckEventFilter(raw(`{"excepIds": ["PING_PONG_ACROSS_CELLS"], ` + area + `}`)); len(bad) != 0 {
		t.Errorf("ok: %+v", bad)
	}
	if bad := e.CheckEventFilter(raw(`{"excepIds": ["SUSPICION_OF_DDOS_ATTACK"], ` + area + `}`)); len(bad) != 1 {
		t.Errorf("other exception: %+v", bad)
	}
	if bad := e.CheckEventFilter(raw(`{"exptAnaType": "MOBILITY", ` + area + `}`)); len(bad) != 1 {
		t.Errorf("exptAnaType: %+v", bad)
	}
	if m := e.MissingSelector(nil); len(m) != 2 {
		t.Errorf("no event-filter: %+v", m)
	}
	if m := e.MissingSelector(raw(`{"excepIds": ["PING_PONG_ACROSS_CELLS"]}`)); len(m) != 1 || m[0].Param != "networkArea" {
		t.Errorf("no area: %+v", m)
	}
}

// TestDataWindowIsActualCoverage: a period starting inside a window gets that whole window (it ends in
// the period); the result's data window is the window's real start, earlier than asked, never the
// requested start.
func TestDataWindowIsActualCoverage(t *testing.T) {
	w, fill, c, _ := newWindows()
	fill(taA, 6, 14)
	c.t = t0.Add(time.Hour)
	q := query(taA)
	q.Window.Start = t0.Add(5 * time.Minute) // inside [t0, t0+15m)
	res, err := New(w).Compute(q)
	if err != nil || len(res.Abnormal) != 1 {
		t.Fatalf("%v %+v", err, res.Abnormal)
	}
	if !res.DataWindow.Start.Equal(t0) || !res.DataWindow.End.Equal(t0.Add(15*time.Minute)) {
		t.Errorf("data window %v..%v, want the window %v..%v", res.DataWindow.Start, res.DataWindow.End, t0, t0.Add(15*time.Minute))
	}
	if p := res.Provenance[0]; !p.From.Equal(t0) {
		t.Errorf("provenance from %v, want %v", p.From, t0)
	}
}

// TestNoAreaIsRefusedPerEvent: PING_PONG_ACROSS_CELLS without networkArea is valid in Rel-18 ("should
// be provided") but not served (no whole-network ping-pong): failEventReports OTHER, never widened.
func TestNoAreaIsRefusedPerEvent(t *testing.T) {
	e := New(nil)
	tai := gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}
	ping := []gen.ExceptionId{gen.PINGPONGACROSSCELLS}
	if got, why := e.SubscriptionUnavailable(analytics.Query{Exceptions: ping}); got != gen.NwdafFailureCodeOTHER || why == "" {
		t.Errorf("no area: %q %q, want OTHER with a reason", got, why)
	}
	if got, _ := e.SubscriptionUnavailable(analytics.Query{Exceptions: ping, Tais: []gen.Tai{tai}}); got != "" {
		t.Errorf("with an area: %q", got)
	}
}
