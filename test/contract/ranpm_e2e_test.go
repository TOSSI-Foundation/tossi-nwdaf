// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/netperf"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/series"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/ranpm"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/gin-gonic/gin"
)

// The OCUDU messages recorded for the adapter's tests: a TDD scheduler report (cell pci-1, two
// UEs) and the CU-CP report of an OCUDU gNB. Only their timestamps and the handover execution
// counters are changed here (simulated minutes); the structure is OCUDU's.
const (
	ranTestdata     = "../../datacollection/adapter/ranpm/testdata/"
	ranSchedTS      = `"timestamp": "2026-11-16T10:00:05.123"`
	ranCUCPTS       = `"timestamp": "2026-11-16T10:43:55.646"`
	ranHoReq        = `"nof_handover_executions_requested": 0`
	ranHoSucc       = `"nof_successful_handover_executions": 0`
	ranCell         = "pci-1"
	ranRecordsSince = "?since="
	ranUEsMean      = "ues_mean"
)

func ranFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(ranTestdata + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func ranStamp(at time.Time) string {
	return fmt.Sprintf(`"timestamp": %q`, at.UTC().Format(ranpm.TimestampLayout))
}

// TestRANPMEndToEnd follows RAN PM data from OCUDU messages to an Nnwdaf answer, in process and
// simulated (no OCUDU runs): messages -> adapter aggregation (k=5 guard) -> adapter records API ->
// NWDAF collector -> one-minute history (ran_cell) -> NETWORK_PERFORMANCE GNB_ACTIVE_RATIO and
// HO_SUCC_RATIO (statistics, conforming to the Rel-18 YAML). A malformed message is refused, a
// clock-skewed one placed at its receive time; a missing minute and an unreachable adapter are
// handled; RAN types are not predicted (no model of them: a prediction request is not answered
// with the UE count).
func TestRANPMEndToEnd(t *testing.T) {
	gin.SetMode(gin.TestMode)
	base := time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)
	sched, cucp := ranFixture(t, "scheduler_tdd.json"), ranFixture(t, "cu_cp_capture_a91a0f8e5a.json")
	if !strings.Contains(sched, ranSchedTS) || !strings.Contains(cucp, ranCUCPTS) ||
		!strings.Contains(cucp, ranHoReq) || !strings.Contains(cucp, ranHoSucc) {
		t.Fatal("the recorded fixtures changed")
	}

	// --- Adapter: ten minutes of reports, two per minute and object. The cell's reports of
	// minute 6 are missing (the PM stream of the gNB stopped); the CU-CP's cumulative handover
	// counters grow by 2 requested and 2 successful per report, one success short at 10:04:35.
	agg, err := ranpm.NewAggregator(ranpm.AggregatorOptions{}) // defaults: k=5, 2 min skew
	if err != nil {
		t.Fatal(err)
	}
	req, succ := 0, 0
	for m := range 10 {
		for _, s := range []int{5, 35} {
			at := base.Add(time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
			if m != 6 {
				if _, ierr := agg.Ingest([]byte(strings.Replace(sched, ranSchedTS, ranStamp(at), 1)), at); ierr != nil {
					t.Fatalf("scheduler %s: %v", at, ierr)
				}
			}
			req += 2
			succ += 2
			if m == 4 && s == 35 {
				succ--
			}
			msg := strings.Replace(cucp, ranCUCPTS, ranStamp(at), 1)
			msg = strings.Replace(msg, ranHoReq, fmt.Sprintf(`"nof_handover_executions_requested": %d`, req), 1)
			msg = strings.Replace(msg, ranHoSucc, fmt.Sprintf(`"nof_successful_handover_executions": %d`, succ), 1)
			if _, ierr := agg.Ingest([]byte(msg), at); ierr != nil {
				t.Fatalf("cu-cp %s: %v", at, ierr)
			}
		}
	}
	// Malformed and skewed input: refused or not trusted, nothing else changes.
	if _, ierr := agg.Ingest([]byte(`{"cells": [`), base.Add(5*time.Minute)); ierr == nil {
		t.Error("malformed JSON accepted")
	}
	skewed := base.Add(8*time.Minute + 50*time.Second)
	_, _ = agg.Ingest([]byte(strings.Replace(sched, ranSchedTS, ranStamp(skewed.Add(time.Hour)), 1)), skewed) //nolint:errcheck // counted, not refused
	if agg.Snapshot().SkewedClock != 1 {
		t.Errorf("skewed clock not counted: %+v", agg.Snapshot())
	}
	agg.Flush(base.Add(11 * time.Minute))

	api := httptest.NewServer(ranpm.NewServer(agg).Handler())
	defer api.Close()
	for _, c := range []struct {
		method, query string
		want          int
	}{{http.MethodGet, ranRecordsSince + "yesterday", http.StatusBadRequest}, {http.MethodPost, "", http.StatusMethodNotAllowed}} {
		hreq, rerr := http.NewRequestWithContext(context.Background(), c.method, api.URL+ranpm.RecordsPath+c.query, http.NoBody)
		if rerr != nil {
			t.Fatal(rerr)
		}
		r, rerr := http.DefaultClient.Do(hreq)
		if rerr != nil {
			t.Fatal(rerr)
		}
		_ = r.Body.Close() //nolint:errcheck // a test response
		if r.StatusCode != c.want {
			t.Errorf("%s %s: %d, want %d", c.method, c.query, r.StatusCode, c.want)
		}
	}

	// --- NWDAF: the collector polls the adapter; the history aggregator writes its points.
	clk := clock.NewManual(base.Add(12 * time.Minute))
	hist := memory.New(memory.Options{Clock: clk}).History()
	col, err := ranpm.NewCollector(ranpm.CollectorOptions{URL: api.URL, Clock: clk, Lookback: 30 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	sa := series.New(series.Options{Store: hist, Clock: clk})
	sa.AddPointSource(col)
	if err = col.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	sa.Pass(context.Background(), base.Add(11*time.Minute))
	pts, err := hist.Range(context.Background(), store.HistoryQuery{Series: store.SeriesRANCell, From: base, To: base.Add(11 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	cells, cucpSubject := map[int64]bool{}, ""
	ident := regexp.MustCompile(`(?i)rnti|imsi|supi|ue_id|ue_index`)
	for _, p := range pts {
		for k := range p.Values {
			if ident.MatchString(k) {
				t.Errorf("identifier-like value %s in %v", k, p.Subject)
			}
		}
		switch sub := p.Subject[store.SubjectCell]; {
		case sub == ranCell:
			cells[p.Start.Unix()] = true
			if _, ok := p.Values["vs_ocudu_cqimean"]; ok {
				t.Errorf("a per-UE-derived value from 2 UEs passed the k=5 guard at %s", p.Start)
			}
			// The skewed report is not placed at its claimed time (+1 h) but at its receive time.
			if p.Start.Equal(skewed.Truncate(time.Minute)) && p.Values[ranpm.ValueReports] != 3 {
				t.Errorf("minute 8 without the skewed report (at its receive time): %v", p.Values)
			}
			if p.Start.After(base.Add(10 * time.Minute)) {
				t.Errorf("a point at the skewed report's claimed time: %s", p.Start)
			}
		case strings.Contains(sub, "cu"):
			cucpSubject = sub
		}
	}
	if len(cells) != 9 || cells[base.Add(6*time.Minute).Unix()] || cucpSubject == "" {
		t.Fatalf("cell minutes %d (want 9, without 10:06), CU-CP subject %q; points %d", len(cells), cucpSubject, len(pts))
	}

	// --- Nnwdaf AnalyticsInfo, NETWORK_PERFORMANCE of the gNB's TA.
	tai := gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}
	var ta []store.HistoryPoint // a day of UEs per TA, for the predictions
	for i := 1; i <= 1440+60; i++ {
		ta = append(ta, store.HistoryPoint{
			Series: store.SeriesTAUEs, Subject: map[string]string{store.SubjectTAI: uecount.TAIKey(tai)},
			Start: base.Add(-time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{ranUEsMean: 5},
		})
	}
	if err = hist.Put(context.Background(), ta); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Minute) // 10:14: minute 10:09 has settled (3 min)
	counts := uecount.New(time.Hour, clk, nil)
	engine := netperf.New(counts, []gen.Tai{tai}).
		WithRAN(hist, []netperf.RANNode{{Name: "gnb-1", Tai: tai, Cells: []string{ranCell}, CUCP: cucpSubject}}).
		WithPredictor(forecast.New(forecast.Options{History: hist, Clock: clk}))
	engines := analytics.NewSet(engine)
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: &capture{arrived: make(chan struct{}, 4)}, Clock: clk,
		NewID: func() string { return "5c1e2d3f-0a3c-4e8b-9d6f-000000000001" },
	})
	p := producer.NewWithEngines(producer.Options{Engines: engines, Subscriptions: mgr, Clock: clk})
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{
		{Name: analyticsinfo.API, Versions: []string{analyticsinfo.Version}},
		{Name: eventssubscription.API, Versions: []string{eventssubscription.Version}},
	}})
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, analyticsinfo.Version), p)
	eventssubscription.AddRoutes(sbi.Group(e, eventssubscription.API, eventssubscription.Version), p)
	f := &nfLoadFixture{e: e, clk: clk, mgr: mgr}

	get := func(t *testing.T, typ string, from, to time.Time) (int, []gen.NetworkPerfInfo, string) {
		t.Helper()
		anaReq := fmt.Sprintf(`{"startTs": %q, "endTs": %q}`, from.Format(time.RFC3339), to.Format(time.RFC3339))
		target := aiRoot + analyticsTemplate + analyticsQuery("event-id", "NETWORK_PERFORMANCE", "tgt-ue", anyUeTarget, "ana-req", anaReq,
			efParam, `{"networkArea": `+netPerfArea+`, "nwPerfTypes": ["`+typ+`"]}`)
		w := f.serve(t, http.MethodGet, target, "")
		in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("response does not conform: %v\n%s", err, w.Body)
		}
		var d gen.AnalyticsData
		if w.Code == http.StatusOK {
			if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil || d.NwPerfs == nil {
				t.Fatalf("%v %s", err, w.Body)
			}
			return w.Code, *d.NwPerfs, w.Body.String()
		}
		return w.Code, nil, w.Body.String()
	}
	one := func(t *testing.T, typ string, from, to time.Time) gen.NetworkPerfInfo {
		t.Helper()
		code, in, body := get(t, typ, from, to)
		if code != http.StatusOK || len(in) != 1 || in[0].NwPerfType == nil || string(*in[0].NwPerfType) != typ {
			t.Fatalf("%s: %d %s", typ, code, body)
		}
		return in[0]
	}
	t.Run("gNB down for a minute of the period", func(t *testing.T) {
		in := one(t, "GNB_ACTIVE_RATIO", base, base.Add(10*time.Minute))
		if in.AbsoluteNum == nil || *in.AbsoluteNum != 0 || in.RelativeRatio != nil {
			t.Errorf("%+v", in)
		}
	})
	t.Run("gNB up for the whole period", func(t *testing.T) {
		in := one(t, "GNB_ACTIVE_RATIO", base.Add(7*time.Minute), base.Add(10*time.Minute))
		if in.RelativeRatio == nil || *in.RelativeRatio != 100 {
			t.Errorf("%+v", in)
		}
	})
	t.Run("handover success ratio", func(t *testing.T) {
		// The first minute of an object after the adapter starts is partial: its counter
		// increases are left out. Minutes 1-9: 36 requested, 35 successful: 97 %.
		in := one(t, "HO_SUCC_RATIO", base, base.Add(10*time.Minute))
		if in.RelativeRatio == nil || *in.RelativeRatio != 97 {
			t.Errorf("%+v", in)
		}
	})
	t.Run("RAN types are not predicted", func(t *testing.T) {
		now := clk.Now()
		for _, typ := range []string{"HO_SUCC_RATIO", "GNB_ACTIVE_RATIO"} {
			code, in, body := get(t, typ, now.Add(time.Hour), now.Add(2*time.Hour))
			if code != http.StatusBadRequest || !strings.Contains(body, "NUM_OF_UE only") {
				t.Errorf("prediction of %s: %d %+v %s", typ, code, in, body)
			}
		}
	})

	t.Run("RAN prediction subscriptions are refused", func(t *testing.T) {
		sub := func(typ string) string {
			return `{"eventSubscriptions": [{"event": "NETWORK_PERFORMANCE", "notificationMethod": "PERIODIC", "repetitionPeriod": 60,` +
				` "tgtUe": {"anyUe": true}, "networkArea": ` + netPerfArea + `, "nwPerfRequs": [{"nwPerfType": "` + typ + `"}],` +
				` "extraReportReq": {"offsetPeriod": 3600}}], "notificationURI": "` + notifyTo + `", "supportedFeatures": "80"}`
		}
		collection := evRoot + subscriptionsTemplate
		if w := f.serve(t, http.MethodPost, collection, sub("HO_SUCC_RATIO")); w.Code != http.StatusBadRequest ||
			!strings.Contains(w.Body.String(), "NUM_OF_UE only") {
			t.Errorf("HO_SUCC_RATIO prediction subscription: %d %s", w.Code, w.Body)
		}
		if w := f.serve(t, http.MethodPost, collection, sub("NUM_OF_UE")); w.Code != http.StatusCreated {
			t.Errorf("NUM_OF_UE prediction subscription: %d %s", w.Code, w.Body)
		}
	})

	// --- The adapter goes away: the poll fails, the history keeps what it has.
	api.Close()
	if err := col.PollOnce(context.Background()); err == nil {
		t.Error("a poll of a stopped adapter succeeded")
	}
	if s := col.Stats(); s.PollFailures != 1 {
		t.Errorf("collector stats %+v", s)
	}
}
