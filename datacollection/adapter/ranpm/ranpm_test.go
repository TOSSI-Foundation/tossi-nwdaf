// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// Fixtures (testdata/) are built from the OCUDU JSON producers at commit 7e4216d41f, key for key:
//   - scheduler_tdd.json: apps/helpers/metrics/json_generators/du_high/scheduler.cpp:31-36 (event),
//     :38-100 (ue_list entry), :102-132 (cell), :136-144 (message). Keys sorted as nlohmann::json
//     (std::map) dumps them. The second UE has no CSI (cqi -1, :43-45) and no SNR/RSRP (:55-60).
//   - cucp.json: cu_cp/cu_cp_json_helper.cpp:26-149; cause keys from include/ocudu/ran/cause/common.h
//     formatter (establishment causes); resume causes and the NGAP failure causes are abbreviated
//     (the adapter does not read them per cause).
//   - du_high_mac.json: o_du_high.cpp:14-27 and du_high/mac.cpp:47-74.
//   - rlc.json: du_high/rlc.cpp:25-68 (abbreviated: no pull_latency_histogram).
// They are not captures of a running gNB.
//
// The committed files carry no UE identifier (privacy rule: no UE identifier). The identifier keys
// the OCUDU producers write (event_list[].rnti, ue_list[].rnti, ue_list[].ue, rlc_metrics[].ue_id)
// are added back by fixture() at test time with synthetic values (synthID), so the decoder and
// the guards still see identifier-bearing input, key for key.

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Fixture and measurement names the tests repeat.
const (
	fxCUCP     = "cucp.json"
	fxRLC      = "rlc.json"
	fxSched    = "scheduler_tdd.json"
	mThpDl     = MeasUeMacRateDl
	mTBDlSum   = "TB.TotNbrDl.sum"
	mCqiMean   = "VS.OCUDU.CqiMean"
	mDlMcsMean = "VS.OCUDU.DlMcsMean"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return withSyntheticIDs(t, b)
}

// synthIDs are this test run's synthetic UE identifier values: random, and at least 2^24, so no
// value can be a real RNTI (16 bits) or OCUDU UE index; drawn once per run, never committed.
var synthIDs = func() [8]int64 {
	var out [8]int64
	base := 1<<24 + mrand.Int64N(1<<30)
	for i := range out {
		out[i] = base + int64(i)*7919
	}
	return out
}()

// synthID returns the i-th synthetic identifier value.
func synthID(i int) int64 { return synthIDs[i%len(synthIDs)] }

// withSyntheticIDs adds the OCUDU identifier keys back to a fixture: ue_list[].rnti and .ue,
// event_list[].rnti, rlc_metrics[].ue_id, with synthetic values (synthID). Numbers are kept as
// written (json.Number). A document without those arrays is returned unchanged.
func withSyntheticIDs(t *testing.T, b []byte) []byte {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return b // not an object: left to the test that reads it
	}
	n, changed := 0, false
	set := func(list any, keys ...string) {
		entries, _ := list.([]any)
		for _, e := range entries {
			if m, ok := e.(map[string]any); ok {
				for _, k := range keys {
					m[k] = json.Number(fmt.Sprint(synthID(n)))
					n++
				}
				changed = true
			}
		}
	}
	if cells, ok := doc["cells"].([]any); ok {
		for _, c := range cells {
			if m, ok := c.(map[string]any); ok {
				set(m["ue_list"], "rnti", "ue")
				set(m["event_list"], "rnti")
			}
		}
	}
	set(doc["rlc_metrics"], "ue_id")
	if !changed {
		return b
	}
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestFixturesCarrySyntheticIDs: the committed fixtures have no identifier, and fixture() adds
// synthetic ones, so the identifier tests below are not vacuous.
func TestFixturesCarrySyntheticIDs(t *testing.T) {
	for _, f := range []string{fxSched, fxRLC} {
		raw, err := os.ReadFile("testdata/" + f)
		if err != nil {
			t.Fatal(err)
		}
		if m := identifierValueKeys.FindString(string(raw)); m != "" {
			t.Errorf("committed %s carries %s", f, m)
		}
		if m := identifierValueKeys.FindString(string(fixture(t, f))); m == "" {
			t.Errorf("fixture(%s) has no synthetic identifier", f)
		}
	}
	if s := string(fixture(t, fxSched)); !strings.Contains(s, fmt.Sprint(synthID(0))) {
		t.Errorf("synthetic value %d missing from %s", synthID(0), s)
	}
}

// syntheticSUPI is an IMSI-form SUPI of the test PLMN 001-01 with a random MSIN, made at test time
// (never committed): the shape a history validator must refuse.
func syntheticSUPI() string { return fmt.Sprintf("imsi-00101%010d", mrand.Int64N(1e10)) }

// identifierValueKeys matches an identifier key with a value.
var identifierValueKeys = regexp.MustCompile(`"(rnti|ue|ue_id|ue_index)"\s*:\s*\d`)

var t0 = time.Date(2026, 11, 16, 10, 0, 5, 123e6, time.UTC)

// newAgg builds an aggregator for the fixtures, whatever k (newAggregator: the arithmetic on one-
// to three-UE recordings); the exported constructor's refusal of k < 5 is TestMinUEsFloor.
func newAgg(t *testing.T, o AggregatorOptions) *Aggregator {
	t.Helper()
	a, err := newAggregator(o)
	if err != nil {
		t.Fatal(err)
	}
	a.gen = 0 // mid-stream: the objects' first minutes are not partial (TestPartialAfterConnect)
	return a
}

// TestPartialAfterConnect: the first minute of an object after the adapter starts or
// reconnects has incomplete sums; they are left out and the record is marked partial.
func TestPartialAfterConnect(t *testing.T) {
	a, err := newAggregator(AggregatorOptions{MinUEs: 1})
	if err != nil {
		t.Fatal(err)
	}
	msg := Message{Kind: KindScheduler, Scheduler: []SchedCell{{PCI: 1, Msg3Ok: 2, UEs: []UESample{{DlBrateBps: 1e6, DlNofOk: 10}}}}}
	a.Add(msg, t0)
	a.Add(msg, t0.Add(time.Minute))
	a.ResetBaselines()
	a.Add(msg, t0.Add(2*time.Minute))
	a.Flush(t0.Add(3 * time.Minute))
	rs := a.Records(time.Time{})
	if len(rs) != 3 {
		t.Fatalf("records %d", len(rs))
	}
	for i, wantPartial := range []bool{true, false, true} {
		r := rs[i]
		_, hasSum := r.Measurements["VS.OCUDU.Msg3Ok"]
		_, hasMean := r.Measurements[mThpDl]
		if r.Partial != wantPartial || hasSum == wantPartial || !hasMean {
			t.Errorf("minute %d: partial %v sum %v mean %v", i, r.Partial, hasSum, hasMean)
		}
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestDecodeScheduler(t *testing.T) {
	m, err := Decode(fixture(t, fxSched))
	if err != nil {
		t.Fatal(err)
	}
	if m.Kind != KindScheduler || !m.Timestamp.Equal(t0) {
		t.Fatalf("kind %s timestamp %s", m.Kind, m.Timestamp)
	}
	if len(m.Scheduler) != 1 {
		t.Fatalf("cells %d", len(m.Scheduler))
	}
	c := m.Scheduler[0]
	if c.PCI != 1 || c.Msg3Ok != 3 || c.Msg3Nok != 1 || c.MaxLatencyUs != 310 || len(c.PdschPrbsPerTddSlot) != 10 || len(c.UEs) != 2 {
		t.Fatalf("cell %+v", c)
	}
	u := c.UEs[0]
	if u.CQI == nil || *u.CQI != 12 || u.DlBrateBps != 2e7 || u.DlNofOk != 990 || u.PuschSnrDb == nil || *u.PuschSnrDb != 22 {
		t.Fatalf("ue %+v", u)
	}
	if c.UEs[1].CQI != nil || c.UEs[1].PuschSnrDb != nil {
		t.Fatalf("second UE: cqi -1 and absent SNR must decode as missing: %+v", c.UEs[1])
	}
}

func TestDecodeKinds(t *testing.T) {
	cases := map[string]Kind{
		fxCUCP:             KindCUCP,
		"du_high_mac.json": KindDUHigh,
		fxRLC:              KindRLC,
	}
	for f, want := range cases {
		m, err := Decode(fixture(t, f))
		if err != nil || m.Kind != want {
			t.Errorf("%s: kind %s err %v", f, m.Kind, err)
		}
	}
	// remote_server.cpp:30-48.
	m, err := Decode([]byte(`{"cmd":"metrics_subscribe","timestamp":"2026-11-16T10:00:00.000"}`))
	if err != nil || m.Kind != KindResponse || m.Cmd != "metrics_subscribe" {
		t.Errorf("response: %+v %v", m, err)
	}
	m, err = Decode([]byte(`{"cmd":"metrics_subscribe","error":"Unknown command type: metrics_subscribe","timestamp":"2026-11-16T10:00:00.000"}`))
	if err != nil || m.Kind != KindError || !strings.Contains(m.Error, "Unknown command") {
		t.Errorf("error: %+v %v", m, err)
	}
	if _, err := Decode([]byte(`[1,2]`)); err == nil {
		t.Error("an array must be invalid")
	}
	if _, err := Decode([]byte(`{"cells":[{"cell_metrics":{"pci":5000}}]}`)); err == nil {
		t.Error("PCI out of range must be invalid")
	}
}

func TestDecodeCUCP(t *testing.T) {
	m, err := Decode(fixture(t, fxCUCP))
	if err != nil {
		t.Fatal(err)
	}
	r := m.CUCP
	if r == nil || len(r.DUs) != 1 || r.PagingCN == nil || *r.PagingCN != 4 || r.HoPrepReq == nil {
		t.Fatalf("%+v", r)
	}
	d := r.DUs[0]
	if d.GnbDuID != 0 || *d.ConnMean != 2 || *d.EstabAtt != 3 || *d.EstabSucc != 3 || *d.ResumeAtt != 0 {
		t.Fatalf("%+v", d)
	}
}

func TestAggregateCell(t *testing.T) {
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	sched := fixture(t, fxSched)
	for i := 0; i < 3; i++ {
		if _, err := a.Ingest(sched, t0.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if n := a.Flush(t0.Add(time.Minute)); n != 1 {
		t.Fatalf("flushed %d", n)
	}
	recs := a.Records(time.Time{})
	if len(recs) != 1 {
		t.Fatalf("records %d", len(recs))
	}
	r := recs[0]
	if r.CellID.Key() != "pci-1" || r.MeasuredObject != "NRCellDU" || !r.Start.Equal(t0.Truncate(time.Minute)) ||
		r.Interval != 60 || r.Reports != 3 || r.UEsSampled == nil || *r.UEsSampled != 2 {
		t.Fatalf("record %+v", r)
	}
	want := map[string]float64{
		"RRU.PrbUsedDl":               26,   // (6*40+20)/10
		"RRU.PrbUsedUl":               5,    // 50/10
		mThpDl:                        2e4,  // kbit/s, only the UE with traffic
		MeasUeMacRateUl:               4e3,  //
		mTBDlSum:                      3000, // 3 reports x 1000
		"TB.ErrTotNbrDl.sum":          30,
		"TB.TotNbrUl.sum":             1500,
		"TB.ErrTotNbrUl.sum":          15,
		mCqiMean:                      12,
		"VS.OCUDU.PuschSnrMeanDb":     22,
		"VS.OCUDU.PuschRsrpMeanDb":    -60,
		mDlMcsMean:                    20,
		"VS.OCUDU.UlMcsMean":          18,
		"VS.OCUDU.DlHarqNackRatio":    0.01,
		"VS.OCUDU.UlCrcKoRatio":       0.01,
		"VS.OCUDU.UeCountMean":        2,
		"VS.OCUDU.Msg3Ok":             9,
		"VS.OCUDU.Msg3Nok":            3,
		"VS.OCUDU.ErrorIndications":   3,
		"VS.OCUDU.FailedPdcchAllocs":  12,
		"VS.OCUDU.FailedUciAllocs":    0,
		"VS.OCUDU.LateDlHarqs":        0,
		"VS.OCUDU.LateUlHarqs":        6,
		"VS.OCUDU.SchedLatencyMeanUs": 41,
		"VS.OCUDU.SchedLatencyMaxUs":  310,
		"VS.OCUDU.PucchRbUsageMean":   2.5,
	}
	for k, v := range want {
		got, ok := r.Measurements[k]
		if !ok || !near(got, v) {
			t.Errorf("%s = %v (present %v), want %v", k, got, ok, v)
		}
	}
	if len(r.Measurements) != len(want) {
		t.Errorf("measurements %v", r.Measurements)
	}
	for k := range r.Measurements {
		if _, ok := Lookup(k); !ok {
			t.Errorf("%s is not in the mapping table", k)
		}
	}
}

// The FDD case: no PRB arrays, so no PRB measurement (never a made-up zero).
func TestAggregateFDDNoPRB(t *testing.T) {
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	ingest(t, a, []byte(`{"cells":[{"cell_metrics":{"pci":3,"average_latency":10,"max_latency":20}}],"timestamp":"2026-11-16T10:00:05.123"}`), t0)
	a.Flush(t0.Add(time.Minute))
	r := a.Records(time.Time{})[0]
	if _, ok := r.Measurements["RRU.PrbUsedDl"]; ok {
		t.Fatal("PRB usage without the TDD arrays")
	}
	// No UE at all: every per-UE value is absent and nothing is reported as suppressed.
	for _, m := range Measurements {
		if _, ok := r.Measurements[m.Name]; ok && m.PerUE {
			t.Errorf("%s present without UEs", m.Name)
		}
	}
	if len(r.Suppressed) != 0 || *r.UEsSampled != 0 {
		t.Errorf("suppressed %v ues %d", r.Suppressed, *r.UEsSampled)
	}
}

func TestDefaultMinUEsIsFive(t *testing.T) {
	if DefaultMinUEs != 5 {
		t.Fatalf("DefaultMinUEs = %d, want k = 5", DefaultMinUEs)
	}
	a := newAgg(t, AggregatorOptions{}) // the default
	ingest(t, a, fixture(t, fxSched), t0)
	a.Flush(t0.Add(time.Minute))
	r := a.Records(time.Time{})[0]
	for _, n := range []string{mThpDl, mTBDlSum, mCqiMean} {
		if _, ok := r.Measurements[n]; ok {
			t.Errorf("%s based on 2 UEs stored with the default k", n)
		}
	}
	if _, ok := r.Measurements["RRU.PrbUsedDl"]; !ok {
		t.Error("cell-level value withheld")
	}
}

func TestMinUEGuard(t *testing.T) {
	sched := fixture(t, fxSched)
	a := newAgg(t, AggregatorOptions{MinUEs: 2})
	ingest(t, a, sched, t0)
	a.Flush(t0.Add(time.Minute))
	r := a.Records(time.Time{})[0]
	// Two UEs are listed, but only one had DL traffic, CQI, SNR, MCS samples.
	for _, n := range []string{
		mThpDl, MeasUeMacRateUl, mCqiMean, "VS.OCUDU.PuschSnrMeanDb",
		mDlMcsMean, "VS.OCUDU.DlHarqNackRatio",
	} {
		if _, ok := r.Measurements[n]; ok {
			t.Errorf("%s based on 1 UE must be withheld at k=2", n)
		}
		found := false
		for _, s := range r.Suppressed {
			found = found || s == n
		}
		if !found {
			t.Errorf("%s not listed as suppressed: %v", n, r.Suppressed)
		}
	}
	// Sums over the listed UEs are based on 2 UEs and stay.
	if _, ok := r.Measurements[mTBDlSum]; !ok {
		t.Error("TB.TotNbrDl.sum over 2 UEs must stay at k=2")
	}
	// Cell-level values are never guarded.
	if _, ok := r.Measurements["RRU.PrbUsedDl"]; !ok {
		t.Error("cell-level values are not per-UE")
	}
	a3 := newAgg(t, AggregatorOptions{MinUEs: 3})
	ingest(t, a3, sched, t0)
	a3.Flush(t0.Add(time.Minute))
	if _, ok := a3.Records(time.Time{})[0].Measurements[mTBDlSum]; ok {
		t.Error("k=3 with 2 UEs must withhold the sums too")
	}
}

func TestMinuteBucketing(t *testing.T) {
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	msg := func(ts string, prb int) []byte {
		return []byte(fmt.Sprintf(`{"cells":[{"cell_metrics":{"pci":1,"pdsch_prbs_used_per_tdd_slot_idx":[%d]}}],"timestamp":%q}`, prb, ts))
	}
	base := time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)
	ingest(t, a, msg("2026-11-16T10:00:00.000", 10), base)
	ingest(t, a, msg("2026-11-16T10:00:59.999", 20), base.Add(59*time.Second))
	ingest(t, a, msg("2026-11-16T10:01:00.000", 30), base.Add(60*time.Second))
	// Not finished before the grace period.
	if n := a.Flush(base.Add(time.Minute + DefaultGrace - time.Millisecond)); n != 0 {
		t.Fatalf("flushed %d before the grace", n)
	}
	if n := a.Flush(base.Add(time.Minute + DefaultGrace)); n != 1 {
		t.Fatalf("flushed %d", n)
	}
	// A late report for the finished minute is dropped, not merged.
	ingest(t, a, msg("2026-11-16T10:00:30.000", 99), base.Add(66*time.Second))
	if s := a.Snapshot(); s.LateDropped != 1 {
		t.Errorf("late %d", s.LateDropped)
	}
	a.Flush(base.Add(2*time.Minute + DefaultGrace))
	recs := a.Records(time.Time{})
	if len(recs) != 2 || recs[0].Measurements["RRU.PrbUsedDl"] != 15 || recs[1].Measurements["RRU.PrbUsedDl"] != 30 ||
		!recs[1].Start.Equal(base.Add(time.Minute)) {
		t.Fatalf("%+v", recs)
	}
	if got := a.Records(base.Add(time.Minute)); len(got) != 1 {
		t.Errorf("since: %d records", len(got))
	}
	// A gNB clock far off is not trusted: the receive time buckets the report.
	b := newAgg(t, AggregatorOptions{MinUEs: 1})
	ingest(t, b, msg("2020-01-01T00:00:00.000", 5), base.Add(10*time.Second))
	b.Flush(base.Add(time.Hour))
	if r := b.Records(time.Time{}); len(r) != 1 || !r[0].Start.Equal(base) || b.Snapshot().SkewedClock != 1 {
		t.Errorf("skew: %+v", r)
	}
}

func TestRetentionBound(t *testing.T) {
	a := newAgg(t, AggregatorOptions{Retention: 10 * time.Minute})
	base := time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 30; i++ {
		at := base.Add(time.Duration(i) * time.Minute)
		ingest(t, a, []byte(`{"cells":[{"cell_metrics":{"pci":1}}]}`), at)
		a.Flush(at.Add(DefaultGrace))
	}
	a.Flush(base.Add(31 * time.Minute))
	recs := a.Records(time.Time{})
	if len(recs) > 11 || len(recs) == 0 || recs[0].Start.Before(base.Add(20*time.Minute)) {
		t.Fatalf("%d records from %s", len(recs), recs[0].Start)
	}
}

func cucpMsg(ts string, att, succ, paging, hoReq float64, connMean float64) []byte {
	b, err := os.ReadFile("testdata/cucp.json")
	if err != nil {
		panic(err)
	}
	s := string(b)
	s = strings.Replace(s, `"timestamp": "2026-11-16T10:00:05.456"`, fmt.Sprintf(`"timestamp": %q`, ts), 1)
	s = strings.Replace(s, `"nof_cn_initiated_paging_requests": 4`, fmt.Sprintf(`"nof_cn_initiated_paging_requests": %g`, paging), 1)
	s = strings.Replace(s, `"nof_handover_preparations_requested": 0`, fmt.Sprintf(`"nof_handover_preparations_requested": %g`, hoReq), 1)
	s = strings.Replace(s, `"mean_nof_rrc_connections": 2`, fmt.Sprintf(`"mean_nof_rrc_connections": %g`, connMean), 1)
	// attempted: mo_data 1 + mo_sig 2 in the fixture; successful the same.
	s = strings.Replace(s, `"mo_data": 1, "mo_sig": 2`, fmt.Sprintf(`"mo_data": %g, "mo_sig": 0`, att), 1)
	s = strings.Replace(s, `"mo_data": 1, "mo_sig": 2`, fmt.Sprintf(`"mo_data": %g, "mo_sig": 0`, succ), 1)
	return []byte(s)
}

func TestAggregateCUCPDeltas(t *testing.T) {
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	base := time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)
	// Minute 10:00: the first report sets the baselines; the second adds the increase.
	ingest(t, a, cucpMsg("2026-11-16T10:00:01.000", 5, 4, 10, 0, 1), base.Add(time.Second))
	ingest(t, a, cucpMsg("2026-11-16T10:00:02.000", 7, 6, 12, 1, 3), base.Add(2*time.Second))
	// Minute 10:01: a counter goes down (gNB restart): the new value is the increase.
	ingest(t, a, cucpMsg("2026-11-16T10:01:01.000", 2, 2, 12, 1, 2), base.Add(61*time.Second))
	a.Flush(base.Add(3 * time.Minute))
	recs := a.Records(time.Time{})
	got := map[string]Record{}
	for _, r := range recs {
		got[r.CellID.Key()+"@"+r.Start.Format("15:04")] = r
	}
	du0 := got["du-0@10:00"]
	if du0.MeasuredObject == "" || du0.UEsSampled != nil {
		t.Fatalf("du record %+v", du0)
	}
	if du0.Measurements["RRC.ConnEstabAtt.sum"] != 2 || du0.Measurements["RRC.ConnEstabSucc.sum"] != 2 ||
		du0.Measurements["RRC.ConnMean"] != 2 || du0.Measurements["RRC.ConnMax"] != 2 {
		t.Errorf("du-0 10:00 %v", du0.Measurements)
	}
	if v := got["du-0@10:01"].Measurements["RRC.ConnEstabAtt.sum"]; v != 2 {
		t.Errorf("after reset %v", v)
	}
	cp := got["cucp@10:00"]
	if cp.Measurements["PAG.ReceivedNbrCnInitiated"] != 2 || cp.Measurements["MM.HoPrepInterReq"] != 1 {
		t.Errorf("cucp %v", cp.Measurements)
	}
	if v, ok := got["cucp@10:01"].Measurements["PAG.ReceivedNbrCnInitiated"]; !ok || v != 0 {
		t.Errorf("unchanged counter must be an explicit 0: %v %v", v, ok)
	}
	// After a reconnection the first report only sets new baselines.
	a.ResetBaselines()
	ingest(t, a, cucpMsg("2026-11-16T10:03:01.000", 100, 100, 100, 100, 1), base.Add(181*time.Second))
	a.Flush(base.Add(5 * time.Minute))
	for _, r := range a.Records(base.Add(3 * time.Minute)) {
		if r.CellID.Scope == ScopeDU {
			if _, ok := r.Measurements["RRC.ConnEstabAtt.sum"]; ok {
				t.Errorf("a delta across a reconnection: %v", r.Measurements)
			}
		}
	}
}

// identifierKeys are the per-UE identifier fields of the OCUDU JSON (scheduler.cpp:33-42, rlc.cpp:55).
var identifierKeys = regexp.MustCompile(`"(rnti|ue|ue_id|ue_index|event_list|ue_list|imsi|supi)"`)

// TestNoUEIdentifierInOutput feeds every fixture and checks the records, the HTTP body and the
// history points: no identifier key, and none of the fixture RNTI or UE index values.
func TestNoUEIdentifierInOutput(t *testing.T) {
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	for _, f := range []string{fxSched, fxCUCP, "du_high_mac.json", fxRLC} {
		ingest(t, a, fixture(t, f), t0)
		ingest(t, a, fixture(t, f), t0.Add(time.Second))
	}
	a.Flush(t0.Add(2 * time.Minute))
	srv := httptest.NewServer(NewServer(a).Handler())
	defer srv.Close()
	resp := httpDo(t, http.MethodGet, srv.URL+RecordsPath)
	var body strings.Builder
	buf := make([]byte, 1<<16)
	for {
		n, err := resp.Body.Read(buf)
		body.Write(buf[:n])
		if err != nil {
			break
		}
	}
	resp.Body.Close()
	recs := a.Records(time.Time{})
	direct, err := json.Marshal(recs)
	if err != nil {
		t.Fatal(err)
	}
	var points []byte
	for _, r := range recs {
		p, _, err := PointOf(r)
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		points = append(points, b...)
	}
	for name, out := range map[string]string{"http": body.String(), "records": string(direct), "points": string(points)} {
		if m := identifierKeys.FindString(out); m != "" {
			t.Errorf("%s output has the identifier key %s", name, m)
		}
		// None of the synthetic RNTI, UE index and UE ID values fixture() put into the input.
		for i := range synthIDs {
			if v := fmt.Sprint(synthID(i)); strings.Contains(out, v) {
				t.Errorf("%s output contains the synthetic identifier %s", name, v)
			}
		}
	}
	if !strings.Contains(body.String(), `"pci-1"`) && !strings.Contains(body.String(), `"pci":1`) {
		t.Errorf("records body without the cell: %s", body.String())
	}
}

// The decoder's UE struct has no identifier field at all.
func TestUESampleHasNoIdentifierField(t *testing.T) {
	b, err := json.Marshal(UESample{})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"rnti", "ue", "Rnti", "UE\"", "Index", "PCI"} {
		if strings.Contains(string(b), k) {
			t.Errorf("UESample field %s", k)
		}
	}
}

func TestHTTPAPI(t *testing.T) {
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	ingest(t, a, fixture(t, fxSched), t0)
	a.Flush(t0.Add(2 * time.Minute))
	s := NewServer(a)
	s.Observe(KindScheduler, nil)
	s.OnState(true, nil)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	get := func(path string) (int, []byte) {
		resp := httpDo(t, http.MethodGet, srv.URL+path)
		defer resp.Body.Close()
		var sb strings.Builder
		buf := make([]byte, 1<<16)
		for {
			n, err := resp.Body.Read(buf)
			sb.Write(buf[:n])
			if err != nil {
				break
			}
		}
		return resp.StatusCode, []byte(sb.String())
	}
	code, b := get(RecordsPath + "?since=2026-11-16T10:00:00Z")
	var rr RecordsResponse
	if code != 200 || json.Unmarshal(b, &rr) != nil || len(rr.Records) != 1 || rr.SchemaCommit != SchemaCommit {
		t.Fatalf("%d %s", code, b)
	}
	if rr.Records[0].Measurements["RRU.PrbUsedDl"] != 26 {
		t.Errorf("%s", b)
	}
	if _, b := get(RecordsPath + "?since=2026-11-16T10:01:00Z"); !strings.Contains(string(b), `"records":[]`) {
		t.Errorf("since after the record: %s", b)
	}
	if code, _ := get(RecordsPath + "?since=yesterday"); code != 400 {
		t.Errorf("bad since: %d", code)
	}
	r := httpDo(t, http.MethodPost, srv.URL+RecordsPath)
	r.Body.Close()
	if r.StatusCode != 405 {
		t.Errorf("POST: %d", r.StatusCode)
	}
	if code, b := get("/healthz"); code != 200 || !strings.Contains(string(b), `"connected":true`) {
		t.Errorf("healthz %d %s", code, b)
	}
	if _, b := get("/metrics"); !strings.Contains(string(b), `ranpm_messages_total{kind="scheduler"} 1`) ||
		!strings.Contains(string(b), "ranpm_records_emitted_total 1") {
		t.Errorf("metrics %s", b)
	}
}

func TestMappingTable(t *testing.T) {
	re := regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	perScope := map[string]int{}
	for _, m := range Measurements {
		h := HistoryName(m.Name)
		if !re.MatchString(h) {
			t.Errorf("%s -> %q", m.Name, h)
		}
		if m.Source == "" || m.Aggregation == "" || m.Unit == "" || m.Reference == "" {
			t.Errorf("%s: incomplete row", m.Name)
		}
		if strings.HasPrefix(m.Name, "VS.") {
			if m.Fidelity != VendorSpecific || strings.Contains(m.Reference, "TS 28.552") {
				t.Errorf("%s: a vendor-specific value must not cite TS 28.552", m.Name)
			}
		} else if !strings.Contains(m.Reference, "TS 28.552 V18.12.0 5.1.1.") {
			t.Errorf("%s: no TS 28.552 clause", m.Name)
		}
		perScope[m.Scope]++
	}
	for scope, n := range perScope {
		if n+2 > store.MaxHistoryValues { // + reports, ues_sampled
			t.Errorf("scope %s: %d values", scope, n)
		}
	}
	if HistoryName("RRU.PrbUsedDl") != "rru_prbuseddl" || HistoryName(mTBDlSum) != "tb_totnbrdl_sum" ||
		HistoryName(mCqiMean) != "vs_ocudu_cqimean" ||
		HistoryName("RRC.ResumeFollowedbyNetworkRelease") != "rrc_resumefollowedbynwrelease" {
		t.Error("history names")
	}
}

// --- collector -------------------------------------------------------------------------------

type stubClock struct{ now time.Time }

func (c stubClock) Now() time.Time                         { return c.now }
func (c stubClock) After(d time.Duration) <-chan time.Time { return make(chan time.Time) }

func TestCollectorToHistoryPoints(t *testing.T) {
	// Two UEs in the fixture and k=1: an adapter whose guard was lowered. Its per-UE-derived values
	// reach the records, and the collector's re-check of k=5 drops them.
	a := newAgg(t, AggregatorOptions{MinUEs: 1})
	for _, f := range []string{fxSched, fxCUCP} {
		ingest(t, a, fixture(t, f), t0)
	}
	ingest(t, a, cucpMsg("2026-11-16T10:00:30.000", 9, 9, 9, 2, 2), t0.Add(25*time.Second))
	a.Flush(t0.Add(2 * time.Minute))
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.Query().Get("since"))
		NewServer(a).Handler().ServeHTTP(w, r)
	}))
	defer srv.Close()

	c, err := NewCollector(CollectorOptions{URL: srv.URL, Clock: stubClock{t0.Add(2 * time.Minute)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	minute := t0.Truncate(time.Minute)
	if pts := c.TakePoints(minute.Add(59 * time.Second)); len(pts) != 0 {
		t.Fatalf("points of an unfinished minute: %d", len(pts))
	}
	pts := c.TakePoints(minute.Add(time.Minute))
	if len(pts) != 3 { // pci-1, du-0, cucp
		t.Fatalf("points %d: %+v", len(pts), pts)
	}
	keys := map[string]store.HistoryPoint{}
	for _, p := range pts {
		if err := store.ValidateHistoryPoint(p); err != nil {
			t.Errorf("invalid point: %v", err)
		}
		if p.Series != store.SeriesRANCell {
			t.Errorf("series %s", p.Series)
		}
		keys[p.Subject[store.SubjectCell]] = p
	}
	cell := keys["pci-1"]
	if cell.Values["rru_prbuseddl"] != 26 || cell.Values["ues_sampled"] != 2 || cell.Values["reports"] != 1 {
		t.Errorf("cell values %v", cell.Values)
	}
	for _, m := range Measurements {
		if _, ok := cell.Values[HistoryName(m.Name)]; ok && m.PerUE {
			t.Errorf("per-UE-derived %s stored with ues_sampled 2", m.Name)
		}
	}
	if c.Stats().GuardDropped == 0 {
		t.Error("no per-UE-derived value counted as dropped")
	}
	if keys["du-0"].Values["rrc_connestabatt_sum"] != 6 || keys["cucp"].Values["pag_receivednbrcninitiated"] != 5 {
		t.Errorf("du %v cucp %v", keys["du-0"].Values, keys["cucp"].Values)
	}
	if len(c.TakePoints(minute.Add(time.Hour))) != 0 {
		t.Error("points taken twice")
	}
	// The next poll asks from the end of the last record, and gets nothing new.
	if err := c.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(queries) != 2 || queries[0] != "2026-11-16T09:52:00Z" || queries[1] != "2026-11-16T10:01:00Z" {
		t.Errorf("since %v", queries)
	}
	if len(c.TakePoints(minute.Add(time.Hour))) != 0 {
		t.Error("a record delivered twice")
	}
}

func TestCollectorRejectsForeignValues(t *testing.T) {
	pci := 1
	n := 1
	r := Record{
		CellID: CellID{Scope: ScopeCell, PCI: &pci}, Start: t0.Truncate(time.Minute), Interval: 60, Reports: 1, UEsSampled: &n,
		Measurements: map[string]float64{"RRU.PrbUsedDl": 3, "rnti": float64(synthID(0)), "RRC.ConnMean": 1},
	}
	p, unknown, err := PointOf(r)
	if err != nil {
		t.Fatal(err)
	}
	if unknown != 2 || len(p.Values) != 3 { // rru_prbuseddl, reports, ues_sampled
		t.Errorf("unknown %d values %v", unknown, p.Values)
	}
	bad := r
	bad.CellID = CellID{Scope: ScopeCell}
	if _, _, err := PointOf(bad); err == nil {
		t.Error("a record without an object must be rejected")
	}
	if err := store.ValidateHistoryPoint(store.HistoryPoint{
		Series:  store.SeriesRANCell,
		Subject: map[string]string{store.SubjectCell: syntheticSUPI()}, Start: r.Start, Interval: time.Minute,
		Values: map[string]float64{"x": 1},
	}); err == nil {
		t.Error("the cell subject pattern must reject a UE identifier")
	}
}

// TestDecodeRecordedCUCP decodes a real CU-CP message of an OCUDU gNB (image a91a0f8e5a, captured
// by metrics_subscribe; it holds no UE field), where the RRC resume counters are
// arrays by cause, not objects.
func TestDecodeRecordedCUCP(t *testing.T) {
	m, err := Decode(fixture(t, "cu_cp_capture_a91a0f8e5a.json"))
	if err != nil {
		t.Fatal(err)
	}
	if m.Kind != KindCUCP || m.CUCP == nil || len(m.CUCP.DUs) != 1 {
		t.Fatalf("message %+v", m)
	}
	du := m.CUCP.DUs[0]
	if du.EstabAtt == nil || *du.EstabAtt < 1 || du.ResumeAtt == nil || *du.ResumeAtt != 0 {
		t.Errorf("du %+v", du)
	}
	if m.CUCP.PagingCN == nil || m.CUCP.HoExeReq == nil {
		t.Errorf("cu-cp %+v", m.CUCP)
	}
}

// TestGuardPerReport: k applies to each scheduler report, not to the minute. One report with 5
// UEs and three reports with 1 UE in the same minute: the stored DL throughput is the mean of the
// 5-UE report only (the 1-UE reports add nothing), and a minute of 1-UE reports only stores
// nothing per-UE-derived.
func TestGuardPerReport(t *testing.T) {
	ue := func(dl float64) UESample { return UESample{DlBrateBps: dl * 1e3, DlNofOk: 10} }
	cell := func(ues ...UESample) Message {
		return Message{Kind: KindScheduler, Scheduler: []SchedCell{{PCI: 1, UEs: ues}}}
	}
	a := newAgg(t, AggregatorOptions{MinUEs: 5})
	a.Add(cell(ue(100), ue(200), ue(300), ue(400), ue(500)), t0)
	for i := 1; i <= 3; i++ {
		a.Add(cell(ue(9000)), t0.Add(time.Duration(i)*time.Second))
	}
	a.Flush(t0.Add(time.Minute))
	r := a.Records(time.Time{})[0]
	if got := r.Measurements[mThpDl]; got != 300 {
		t.Errorf("%s = %v, want 300 (the 5-UE report only)", mThpDl, got)
	}
	// A per-cell sum over the qualifying report only (50) would undercount the minute: withheld.
	if got, ok := r.Measurements[mTBDlSum]; ok {
		t.Errorf("TB.TotNbrDl.sum = %v stored from 1 of 4 reports", got)
	}
	if why := r.SuppressedReasons[mTBDlSum]; !strings.Contains(why, "incomplete sum") || !strings.Contains(why, "3 of 4") {
		t.Errorf("reason %q", why)
	}
	b := newAgg(t, AggregatorOptions{MinUEs: 5})
	for i := 0; i < 4; i++ {
		b.Add(cell(ue(100), ue(200)), t0.Add(time.Duration(i)*time.Second))
	}
	b.Flush(t0.Add(time.Minute))
	r = b.Records(time.Time{})[0]
	for _, n := range []string{mThpDl, mTBDlSum, mDlMcsMean} {
		if _, ok := r.Measurements[n]; ok {
			t.Errorf("%s stored from 2-UE reports at k=5", n)
		}
	}
	if len(r.Suppressed) == 0 || r.UEsSampled == nil || *r.UEsSampled != 2 {
		t.Errorf("suppressed %v ues %v", r.Suppressed, r.UEsSampled)
	}
}

// ingest feeds one message to a and fails the test if it is refused.
func ingest(t *testing.T, a *Aggregator, data []byte, recv time.Time) {
	t.Helper()
	if _, err := a.Ingest(data, recv); err != nil {
		t.Fatalf("ingest: %v", err)
	}
}

// httpDo makes one request without a body.
func httpDo(t *testing.T, method, url string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, url, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// TestMinUEsFloor: the exported constructor refuses a minimum-UE guard below 5 (privacy rule: k
// is never lowered); 0 means the default 5, and a larger k is allowed.
func TestMinUEsFloor(t *testing.T) {
	for _, k := range []int{-1, 1, 2, 3, 4} {
		if _, err := NewAggregator(AggregatorOptions{MinUEs: k}); err == nil {
			t.Errorf("k=%d accepted", k)
		}
	}
	for k, want := range map[int]int{0: 5, 5: 5, 7: 7} {
		a, err := NewAggregator(AggregatorOptions{MinUEs: k})
		if err != nil || a.Options().MinUEs != want {
			t.Errorf("k=%d: %v, MinUEs %d", k, err, a.Options().MinUEs)
		}
	}
}

// TestCollectorGuardRecheck: a cell record carrying per-UE-derived values with ues_sampled below
// 5 (or without it) loses them at the collector; with 5 they are kept; cell-level values always.
func TestCollectorGuardRecheck(t *testing.T) {
	var perUE, cellLevel string
	for _, m := range Measurements {
		if m.Scope != ScopeCell {
			continue
		}
		if m.PerUE && perUE == "" {
			perUE = m.Name
		}
		if !m.PerUE && cellLevel == "" {
			cellLevel = m.Name
		}
	}
	for _, c := range []struct {
		sampled *int
		kept    bool
	}{{nil, false}, {intp(0), false}, {intp(4), false}, {intp(5), true}, {intp(9), true}} {
		r := Record{
			CellID: CellID{Scope: ScopeCell, PCI: intp(1)}, Start: t0.Truncate(time.Minute), Interval: 60,
			Reports: 10, UEsSampled: c.sampled, Measurements: map[string]float64{perUE: 3, cellLevel: 7},
		}
		p, _, dropped, err := pointOf(r)
		if err != nil {
			t.Fatal(err)
		}
		_, has := p.Values[HistoryName(perUE)]
		if has != c.kept || (dropped == 0) != c.kept || p.Values[HistoryName(cellLevel)] != 7 {
			t.Errorf("ues_sampled %v: per-UE kept %v (dropped %d), values %v", c.sampled, has, dropped, p.Values)
		}
	}
}

func intp(v int) *int { return &v }
