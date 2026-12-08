// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// A denied family and a slice the tests repeat.
const (
	valScrapeFailures = "scrape_failures"
	valScrapes        = "scrapes"
	valRestarts       = "restarts"
	valULResP99       = "ul_res_p99_ns"
	famSessionProfile = "smf_pdu_session_profile"
	slice1            = "1-010203"
)

type fakeClock struct{ t time.Time }

func (f *fakeClock) Now() time.Time                         { return f.t }
func (f *fakeClock) After(d time.Duration) <-chan time.Time { return make(chan time.Time) }

type rec struct {
	mu       sync.Mutex
	scrapes  map[string]int
	denied   map[string]int
	rejected map[string]int
}

func (r *rec) ObserveCoreKPILabelRejected(target, family string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rejected == nil {
		r.rejected = map[string]int{}
	}
	r.rejected[target+"/"+family]++
}

func (r *rec) ObserveCoreKPIScrape(target, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scrapes[target+"/"+result]++
}

func (r *rec) ObserveCoreKPIDenied(target, family string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.denied[family]++
}

// smfScrape is an SMF exposition in the shape of the live one, with the UE-level profile gauge.
func smfScrape(created, rejects int, active float64) string {
	return fmt.Sprintf(`# HELP smf_pdu_session_profile per session
# TYPE smf_pdu_session_profile gauge
smf_pdu_session_profile{enterprise="x",id="imsi-001010000000001",ip="198.51.100.81",state="active",upf="upf"} 1
# HELP n11_messages_total N11
# TYPE n11_messages_total counter
n11_messages_total{direction="In",msg_type="CreateSmContext",reason="",result="",smf_id="05084017-29ef-4cf2-976e-97d42054690e"} %d
n11_messages_total{direction="Out",msg_type="CreateSmContext",reason="",result="Created",smf_id="05084017-29ef-4cf2-976e-97d42054690e"} %d
# TYPE smf_pdu_sessions gauge
smf_pdu_sessions{node_id="05084017-29ef-4cf2-976e-97d42054690e"} %g
# TYPE smf_pdu_session_establishment_outcomes_total counter
smf_pdu_session_establishment_outcomes_total{snssai="1-010203",dnn="internet",result="accept",cause="none"} %d
smf_pdu_session_establishment_outcomes_total{snssai="1-010203",dnn="internet",result="reject",cause="Cause5GSMInsufficientResources"} %d
# TYPE smf_pdu_session_setup_duration_seconds histogram
smf_pdu_session_setup_duration_seconds_bucket{snssai="1-010203",dnn="internet",le="+Inf"} %d
smf_pdu_session_setup_duration_seconds_sum{snssai="1-010203",dnn="internet"} %g
smf_pdu_session_setup_duration_seconds_count{snssai="1-010203",dnn="internet"} %d
# TYPE process_start_time_seconds gauge
process_start_time_seconds 1.7e+09
# TYPE some_other_family counter
some_other_family 3
`, created, created, active, created, rejects, created, 0.05*float64(created), created)
}

func TestFilterDropsUEFamiliesBeforeParsing(t *testing.T) {
	out, st, err := Filter(strings.NewReader(smfScrape(1, 0, 1)), allowedFamilies(NFSMF))
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"imsi-", "198.51.100.81", famSessionProfile, "some_other_family"} {
		if strings.Contains(string(out), bad) {
			t.Errorf("filtered scrape contains %q:\n%s", bad, out)
		}
	}
	if len(st.Denied) != 1 || st.Denied[0] != famSessionProfile || st.Ignored != 1 {
		t.Errorf("stats %+v", st)
	}
	us, ust, err := Filter(strings.NewReader("# TYPE upf_session_latency_ns summary\nupf_session_latency_ns{fseid=\"1\",quantile=\"0.5\"} 3\nupf_session_latency_ns_sum{fseid=\"1\"} 3\nupf_session_latency_ns_count{fseid=\"1\"} 1\n"), allowedFamilies(NFUPF))
	if err != nil {
		t.Fatal(err)
	}
	if len(us) != 0 || len(ust.Denied) != 1 || ust.Denied[0] != "upf_session_latency_ns" {
		t.Errorf("summary of a denied family: %q %+v", us, ust)
	}
	if !strings.Contains(string(out), "smf_pdu_session_setup_duration_seconds_sum") {
		t.Errorf("histogram lines lost:\n%s", out)
	}
}

func TestDefsNotDeniedAndValueNamesValid(t *testing.T) {
	for _, nf := range KnownNFTypes {
		seen := map[string]bool{valScrapes: true, valScrapeFailures: true}
		perSlice := map[string]bool{valScrapes: true, valScrapeFailures: true}
		for _, d := range defsFor(nf) {
			if d.SliceLabel != "" {
				perSlice[d.Value] = true
			}
			if d.SliceOnly {
				if len(perSlice) > store.MaxHistoryValues {
					t.Errorf("%s: %d per-slice values", nf, len(perSlice))
				}
				continue
			}
			if Denied(d.Family) {
				t.Errorf("%s: definition reads denied family %s", nf, d.Family)
			}
			if seen[d.Value] {
				t.Errorf("%s: value %s twice", nf, d.Value)
			}
			seen[d.Value] = true
			p := store.HistoryPoint{
				Series: store.SeriesCoreKPI, Subject: map[string]string{store.SubjectNFType: nf, store.SubjectTarget: "x"},
				Start: time.Unix(0, 0).UTC(), Interval: time.Minute, Values: map[string]float64{d.Value: 1},
			}
			if err := store.ValidateHistoryPoint(p); err != nil {
				t.Errorf("%s: %v", nf, err)
			}
		}
		if len(seen) > store.MaxHistoryValues {
			t.Errorf("%s: %d values, more than %d", nf, len(seen), store.MaxHistoryValues)
		}
	}
	for _, f := range []string{"upf_session_tx_bytes", "upf_session_new_thing", "core_subscriber", famSessionProfile} {
		if !Denied(f) {
			t.Errorf("%s not denied", f)
		}
	}
}

func TestNormalize(t *testing.T) {
	for in, want := range map[[2]string]string{
		{slice1, FormatSnssai}:                slice1,
		{"1-0A0B0C", FormatSnssai}:            "1-0a0b0c",
		{"1", FormatSnssai}:                   "1",
		{"1-ffffff", FormatSnssai}:            "1",
		{"300-010203", FormatSnssai}:          Unknown,
		{"x", FormatSnssai}:                   Unknown,
		{"sd:010203 sst:1", FormatMetricfunc}: slice1,
		{"sst:2", "metricfunc"}:               "2",
	} {
		if got := NormalizeSnssai(in[0], in[1]); got != want {
			t.Errorf("NormalizeSnssai(%q,%q) = %q, want %q", in[0], in[1], got, want)
		}
	}
	for in, want := range map[string]string{
		"Cause5GSMInsufficientResources": "cause5gsminsufficientresources",
		"":                               "none",
		"PLMN not allowed (#11)":         "plmn_not_allowed_11",
		"imsi-001010000000001":           Unknown,
		"192.0.2.189":                    Unknown,
	} {
		got := NormalizeCause(in)
		if got != want {
			t.Errorf("NormalizeCause(%q) = %q, want %q", in, got, want)
		}
		if !store.SubjectPattern(store.SubjectCause).MatchString(got) {
			t.Errorf("cause %q fails the subject pattern", got)
		}
	}
}

func TestCollectorBuckets(t *testing.T) {
	var mu sync.Mutex
	body := smfScrape(10, 1, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprint(w, body)
	}))
	defer srv.Close()
	clk := &fakeClock{t: time.Date(2026, 11, 16, 10, 0, 5, 0, time.UTC)}
	r := &rec{scrapes: map[string]int{}, denied: map[string]int{}}
	tgt := Target{Name: tgtSMF, NFType: NFSMF, URL: srv.URL}
	c, err := New(Options{Targets: []Target{tgt}, Clock: clk, Recorder: r})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	c.ScrapeOnce(ctx, tgt) // baseline: no increases
	mu.Lock()
	body = smfScrape(14, 3, 6)
	mu.Unlock()
	clk.t = clk.t.Add(20 * time.Second)
	c.ScrapeOnce(ctx, tgt)
	clk.t = clk.t.Add(20 * time.Second) // 10:00:45
	c.ScrapeOnce(ctx, tgt)              // unchanged
	// The bucket of the first scrape is partial: shift the scrapes to the next minute.
	if pts := c.TakePoints(time.Date(2026, 11, 16, 10, 1, 0, 0, time.UTC)); len(pts) == 0 {
		t.Fatal("no points for the first minute")
	} else if _, ok := pts[0].Values["n11_in"]; ok {
		t.Errorf("counter value in the partial first minute: %v", pts[0].Values)
	} else if pts[0].Values["pdu_sessions"] == 0 {
		t.Errorf("gauge missing in the first minute: %v", pts[0].Values)
	}
	mu.Lock()
	body = smfScrape(14, 3, 6)
	mu.Unlock()
	clk.t = time.Date(2026, 11, 16, 10, 1, 5, 0, time.UTC)
	c.ScrapeOnce(ctx, tgt) // unchanged, full minute
	mu.Lock()
	body = smfScrape(18, 5, 6)
	mu.Unlock()
	clk.t = clk.t.Add(20 * time.Second)
	c.ScrapeOnce(ctx, tgt)
	clk.t = clk.t.Add(20 * time.Second)
	c.ScrapeOnce(ctx, tgt)
	if pts := c.TakePoints(time.Date(2026, 11, 16, 10, 0, 59, 0, time.UTC)); len(pts) != 0 {
		t.Fatalf("points before the bucket ends: %v", pts)
	}
	pts := c.TakePoints(time.Date(2026, 11, 16, 10, 2, 0, 0, time.UTC))
	byS := map[string]store.HistoryPoint{}
	for _, p := range pts {
		if err := store.ValidateHistoryPoint(p); err != nil {
			t.Errorf("invalid point: %v", err)
		}
		byS[p.Series+"/"+p.Key()] = p
		for k, v := range p.Subject {
			if strings.Contains(v, "imsi") || strings.Contains(v, "172.30") || strings.Contains(v, "05084017") {
				t.Errorf("identifier in subject %s=%s", k, v)
			}
		}
	}
	kpi := byS["core_kpi/nfType=SMF,target=smf"].Values
	want := map[string]float64{
		valScrapes: 3, valScrapeFailures: 0, "n11_in": 4, "sm_create_req": 4, "sm_create_ok": 4, "sm_create_fail": 0,
		"pdu_sessions": 6, "pdu_est_accepts": 4, "pdu_est_rejects": 2, valRestarts: 0,
		"pdu_setup_sum_s": 0.2, "pdu_setup_count": 4,
	}
	for k, v := range want {
		if got, ok := kpi[k]; !ok || absf(got-v) > 1e-9 {
			t.Errorf("core_kpi %s = %v (%v), want %v", k, got, ok, v)
		}
	}
	sl := byS["core_slice_kpi/nfType=SMF,snssai=1-010203,target=smf"].Values
	if sl["pdu_est_rejects"] != 2 || sl["pdu_est_accepts"] != 4 || absf(sl["pdu_setup_sum_s"]-0.2) > 1e-9 || sl["pdu_setup_count"] != 4 {
		t.Errorf("core_slice_kpi %v", sl)
	}
	cause := byS["core_cause/cause=cause5gsminsufficientresources,nfType=SMF,procedure=pdu_establishment,target=smf"].Values
	if cause["count"] != 2 {
		t.Errorf("core_cause %v (points %v)", cause, pts)
	}
	if r.denied[famSessionProfile] != 6 || r.scrapes["smf/ok"] != 6 {
		t.Errorf("recorder %+v", r)
	}
}

func TestConcurrentScrapes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprint(w, smfScrape(3, 1, 2))
	}))
	defer srv.Close()
	var targets []Target
	for i := 0; i < 8; i++ {
		targets = append(targets, Target{Name: fmt.Sprintf("smf%d", i), NFType: NFSMF, URL: srv.URL})
	}
	r := &rec{scrapes: map[string]int{}, denied: map[string]int{}}
	c, err := New(Options{Targets: targets, Recorder: r})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for k := 0; k < 5; k++ {
		for _, tg := range targets {
			wg.Add(1)
			go func(tg Target) { defer wg.Done(); c.ScrapeOnce(context.Background(), tg) }(tg)
		}
	}
	wg.Wait()
	for k, n := range r.scrapes {
		if !strings.HasSuffix(k, "/ok") || n != 5 {
			t.Errorf("scrapes %v", r.scrapes)
			break
		}
	}
}

// TestCollectorResetAndFailure: a counter reset makes the bucket's increase missing (not the new
// value, not 0); a failed scrape makes its whole bucket missing and the next bucket's counter
// values too (their increase spans the gap); gauges of a full bucket stay.
func TestCollectorResetAndFailure(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)}
	tgt := Target{Name: "smf", NFType: NFSMF, URL: "http://127.0.0.1:1/metrics"}
	c, err := New(Options{Targets: []Target{tgt}, Clock: clk, Timeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	scrape := func(at time.Time, s string) {
		out, _, err := Filter(strings.NewReader(s), allowedFamilies(NFSMF))
		if err != nil {
			t.Fatal(err)
		}
		fams, err := Parse(out)
		if err != nil {
			t.Fatal(err)
		}
		c.Accumulate(tgt, at, fams, true)
	}
	m := func(minute, sec int) time.Time { return time.Date(2026, 11, 16, 10, minute, sec, 0, time.UTC) }
	scrape(m(0, 0), smfScrape(100, 0, 1)) // baseline (partial minute 10:00)
	// 10:01: normal.
	scrape(m(1, 0), smfScrape(100, 0, 1))
	scrape(m(1, 30), smfScrape(105, 0, 1))
	// 10:02: the NF restarted (counters from 7, a new start time).
	scrape(m(2, 0), smfScrape(105, 0, 1))
	scrape(m(2, 30), strings.Replace(smfScrape(7, 0, 1), "1.7e+09", "1.8e+09", 1))
	// 10:03: a scrape fails.
	scrape(m(3, 0), strings.Replace(smfScrape(9, 0, 2), "1.7e+09", "1.8e+09", 1))
	c.Accumulate(tgt, m(3, 30), nil, false)
	// 10:04: the first scrape after the gap, then a normal one.
	scrape(m(4, 0), strings.Replace(smfScrape(12, 0, 3), "1.7e+09", "1.8e+09", 1))
	scrape(m(4, 30), strings.Replace(smfScrape(13, 0, 3), "1.7e+09", "1.8e+09", 1))
	// 10:05: normal again.
	scrape(m(5, 0), strings.Replace(smfScrape(14, 0, 3), "1.7e+09", "1.8e+09", 1))
	scrape(m(5, 30), strings.Replace(smfScrape(16, 0, 3), "1.7e+09", "1.8e+09", 1))
	got := map[int]map[string]float64{}
	for _, p := range c.TakePoints(m(6, 0)) {
		if p.Series == store.SeriesCoreKPI {
			got[p.Start.Minute()] = p.Values
		}
	}
	if v := got[1]; v["n11_in"] != 5 {
		t.Errorf("10:01 n11_in = %v, want 5: %v", v["n11_in"], v)
	}
	if v := got[2]; v[valRestarts] != 1 || v["pdu_sessions"] != 1 {
		t.Errorf("10:02 gauges %v", v)
	} else if x, ok := v["n11_in"]; ok {
		t.Errorf("10:02: increase across a reset stored as %v, want missing", x)
	}
	// A failed scrape withholds every value of its bucket except the restart count (an event).
	if v := got[3]; len(v) != 3 || v[valScrapes] != 2 || v[valScrapeFailures] != 1 || v[valRestarts] != 0 {
		t.Errorf("10:03 with a failed scrape: %v, want scrapes, scrape_failures and restarts only", v)
	}
	if v := got[4]; v["pdu_sessions"] != 3 {
		t.Errorf("10:04 gauge %v", v)
	} else if x, ok := v["n11_in"]; ok {
		t.Errorf("10:04: increase spanning the gap stored as %v, want missing", x)
	}
	if v := got[5]; v["n11_in"] != 3 {
		t.Errorf("10:05 n11_in = %v, want 3: %v", v["n11_in"], v)
	}
}

func TestValidateTarget(t *testing.T) {
	if _, err := New(Options{Targets: []Target{{Name: "AMF", NFType: NFAMF, URL: "http://x"}}}); err == nil {
		t.Error("upper-case name accepted")
	}
	if _, err := New(Options{Targets: []Target{{Name: tgtAMF, NFType: "GNB", URL: "http://x"}}}); err == nil {
		t.Error("unknown type accepted")
	}
	if _, err := New(Options{Targets: []Target{{Name: "amf", NFType: NFAMF, URL: "ftp://x"}}}); err == nil {
		t.Error("bad url accepted")
	}
}

func absf(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}
