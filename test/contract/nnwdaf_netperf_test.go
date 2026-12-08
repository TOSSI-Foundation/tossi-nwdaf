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
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/netperf"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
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

const (
	netPerfTAI  = `{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}`
	netPerfArea = `{"tais": [` + netPerfTAI + `]}`
)

// netPerfFixture serves NETWORK_PERFORMANCE for TA 001-01-000001: 7 UEs from the AMF over the last
// 10 minutes, and a day and an hour of history of 5 UEs for predictions.
func netPerfFixture(t *testing.T) (*nfLoadFixture, time.Time) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	now := p3t0.Add(10 * time.Minute)
	clk := clock.NewManual(p3t0)
	tai := gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}
	counts := uecount.New(time.Hour, clk, nil)
	counts.ObserveUesInTA(labAMF, tai, 7, p3t0)
	clk.Advance(10 * time.Minute)
	hist := memory.New(memory.Options{Clock: clk}).History()
	var pts []store.HistoryPoint
	for i := 1; i <= 1440+60; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesTAUEs, Subject: map[string]string{store.SubjectTAI: uecount.TAIKey(tai)},
			Start: now.Add(-time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{"ues_mean": 5},
		})
	}
	if err := hist.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	engines := analytics.NewSet(netperf.New(counts, []gen.Tai{tai}).WithPredictor(forecast.New(forecast.Options{History: hist, Clock: clk})))
	ids := 0
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: &capture{arrived: make(chan struct{}, 16)}, Clock: clk,
		NewID: func() string {
			ids++
			return fmt.Sprintf("5c1e2d3f-0a3c-4e8b-9d6f-%012d", ids)
		},
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: 2 * time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 3,
	})
	p := producer.NewWithEngines(producer.Options{
		Engines: engines, Subscriptions: mgr, Clock: clk,
		SubscriptionsURI: "http://nwdaf.example.org:29520" + evRoot + subscriptionsTemplate,
	})
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{
		{Name: eventssubscription.API, Versions: []string{eventssubscription.Version}},
		{Name: analyticsinfo.API, Versions: []string{analyticsinfo.Version}},
	}})
	eventssubscription.AddRoutes(sbi.Group(e, eventssubscription.API, eventssubscription.Version), p)
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, analyticsinfo.Version), p)
	return &nfLoadFixture{e: e, clk: clk, mgr: mgr}, now
}

// TestNetworkPerformanceConformsToTS29520: NETWORK_PERFORMANCE NUM_OF_UE per TA, statistics and
// predictions (confidence, mandatory for a prediction), conforming to the Rel-18 YAMLs; the other
// types, cell areas and a missing area are refused; a PERIODIC subscription with nwPerfRequs is
// created.
func TestNetworkPerformanceConformsToTS29520(t *testing.T) {
	f, now := netPerfFixture(t)
	get := func(t *testing.T, kv ...string) ([]byte, int) {
		t.Helper()
		target := aiRoot + analyticsTemplate + analyticsQuery(kv...)
		w := f.serve(t, http.MethodGet, target, "")
		in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("response does not conform: %v\n%s", err, w.Body)
		}
		return w.Body.Bytes(), w.Code
	}
	perf := func(t *testing.T, kv ...string) gen.NetworkPerfInfo {
		t.Helper()
		body, code := get(t, kv...)
		var d gen.AnalyticsData
		if err := json.Unmarshal(body, &d); err != nil || code != 200 || d.NwPerfs == nil || len(*d.NwPerfs) != 1 {
			t.Fatalf("%d %v %s", code, err, body)
		}
		return (*d.NwPerfs)[0]
	}
	t.Run("statistics", func(t *testing.T) {
		in := perf(t, "event-id", "NETWORK_PERFORMANCE", efParam, `{"networkArea": `+netPerfArea+`, "nwPerfTypes": ["NUM_OF_UE"]}`,
			"tgt-ue", `{"anyUe": true}`)
		if in.AbsoluteNum == nil || *in.AbsoluteNum != 7 || in.Confidence != nil || in.AnaPeriod != nil ||
			in.NetworkArea == nil || (*in.NetworkArea.Tais)[0].Tac != "000001" {
			t.Errorf("%+v", in)
		}
	})
	t.Run("prediction", func(t *testing.T) {
		start, end := now.Add(time.Hour), now.Add(2*time.Hour)
		anaReq := fmt.Sprintf(`{"startTs": %q, "endTs": %q}`, start.Format(time.RFC3339), end.Format(time.RFC3339))
		in := perf(t, "event-id", "NETWORK_PERFORMANCE", "tgt-ue", anyUeTarget, "ana-req", anaReq, efParam, `{"nwPerfTypes": ["NUM_OF_UE"], "networkArea": `+netPerfArea+`}`)
		if in.AbsoluteNum == nil || *in.AbsoluteNum != 5 || in.Confidence == nil || *in.Confidence != 0 {
			t.Errorf("%+v", in)
		}
	})
	for name, ef := range map[string]string{
		"another type": `{"networkArea": ` + netPerfArea + `, "nwPerfTypes": ["HO_SUCC_RATIO"]}`,
		"cell area":    `{"networkArea": {"ncgis": [{"plmnId": {"mcc": "001", "mnc": "01"}, "nrCellId": "000000001"}]}}`,
		"no area":      `{"nwPerfTypes": ["NUM_OF_UE"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if body, code := get(t, "event-id", "NETWORK_PERFORMANCE", "tgt-ue", anyUeTarget, efParam, ef); code != 400 {
				t.Errorf("%d %s", code, body)
			}
		})
	}
	t.Run("subscription", func(t *testing.T) {
		collection := evRoot + subscriptionsTemplate
		body := `{"eventSubscriptions": [{"event": "NETWORK_PERFORMANCE", "notificationMethod": "PERIODIC", "repetitionPeriod": 60,` +
			` "tgtUe": {"anyUe": true}, "networkArea": ` + netPerfArea + `, "nwPerfRequs": [{"nwPerfType": "NUM_OF_UE"}]}],` +
			` "notificationURI": "` + notifyTo + `", "supportedFeatures": "80"}`
		w := f.serve(t, http.MethodPost, collection, body)
		in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil || w.Code != http.StatusCreated {
			t.Fatalf("%d %v %s", w.Code, err, w.Body)
		}
		// Feature 8 (NetworkPerformance, EventsSubscription numbering) negotiated.
		if !strings.Contains(w.Body.String(), `"supportedFeatures":"80"`) {
			t.Errorf("negotiated features: %s", w.Body)
		}
		noReq := strings.Replace(body, `, "nwPerfRequs": [{"nwPerfType": "NUM_OF_UE"}]`, "", 1)
		if w := f.serve(t, http.MethodPost, collection, noReq); w.Code != http.StatusBadRequest {
			t.Errorf("without nwPerfRequs: %d %s", w.Code, w.Body)
		}
	})
}
