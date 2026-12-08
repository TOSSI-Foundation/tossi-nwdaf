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
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/nfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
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

type ueSamples struct{}

func (ueSamples) UESamples(gen.Snssai, time.Time, time.Time) []sliceload.UESample { return nil }

// predictFixture serves NF_LOAD, SLICE_LOAD_LEVEL and NSI_LOAD_LEVEL with predictions from one
// day and an hour of history ending at now: AMF load 30, 6 sessions and 9 UEs on slice 1-010203.
func predictFixture(t *testing.T) (*nfLoadFixture, time.Time) {
	t.Helper()
	return predictFixtureWith(t, nil)
}

// predictFixtureWith is predictFixture with an accuracy source (nil: none).
func predictFixtureWith(t *testing.T, acc accuracy.Tallier) (*nfLoadFixture, time.Time) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	now := p3t0.Add(10 * time.Minute)
	clk := clock.NewManual(p3t0)
	nrf := nrfload.New(2*time.Hour, clk, nil)
	for i := 0; i < 10; i++ {
		clk.Advance(time.Minute)
		ts, load := clk.Now(), 30
		amf := gen.NrfDiscNFProfile{NfInstanceId: labAMF, NfType: gen.NFTypeAMF, NfStatus: gen.NFStatusREGISTERED, Load: &load, LoadTimeStamp: &ts}
		nrf.ObserveDiscovery("AMF", []gen.NrfDiscNFProfile{amf})
		nrf.Observe(amf)
	}
	hist := memory.New(memory.Options{Clock: clk}).History()
	var pts []store.HistoryPoint
	for i := 1; i <= 1440+60; i++ {
		at := now.Add(-time.Duration(i) * time.Minute)
		pts = append(pts,
			store.HistoryPoint{
				Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: "AMF", store.SubjectNFInstanceID: labAMF},
				Start: at, Interval: time.Minute, Values: map[string]float64{"load_mean": 30, "load_max": 35},
			},
			store.HistoryPoint{
				Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: sliceKeyA},
				Start: at, Interval: time.Minute, Values: map[string]float64{"sessions_mean": 6},
			},
			store.HistoryPoint{
				Series: store.SeriesSliceUEs, Subject: map[string]string{store.SubjectSnssai: sliceKeyA},
				Start: at, Interval: time.Minute, Values: map[string]float64{"ues_mean": 9},
			})
	}
	if err := hist.Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	pred := forecast.New(forecast.Options{History: hist, Clock: clk})
	src := sliceSamples{now: now}
	engines := analytics.NewSet(
		nfload.New(nrf, nil, nil).WithPredictor(pred, clk.Now),
		sliceload.NewEngine(src).WithPredictor(pred),
		sliceload.NewNsiEngine(src).WithUEs(ueSamples{}).WithPredictor(pred),
	)
	sent := &capture{arrived: make(chan struct{}, 16)}
	ids := 0
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: sent, Clock: clk,
		NewID: func() string {
			ids++
			return fmt.Sprintf("5c1e2d3f-0a3c-4e8b-9d6f-%012d", ids)
		},
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: 2 * time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 3,
		Accuracy: acc,
	})
	p := producer.NewWithEngines(producer.Options{
		Engines: engines, Subscriptions: mgr, Clock: clk, Accuracy: acc,
		SubscriptionsURI: "http://nwdaf.example.org:29520" + evRoot + subscriptionsTemplate,
	})
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{
		{Name: eventssubscription.API, Versions: []string{eventssubscription.Version}},
		{Name: analyticsinfo.API, Versions: []string{analyticsinfo.Version}},
	}})
	eventssubscription.AddRoutes(sbi.Group(e, eventssubscription.API, eventssubscription.Version), p)
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, analyticsinfo.Version), p)
	return &nfLoadFixture{e: e, clk: clk, mgr: mgr, sent: sent}, now
}

// TestPredictionsConformToTS29520: future analytics target periods. NF_LOAD and NSI_LOAD_LEVEL
// answer predictions (200, conforming to the YAML, start/expiry the validity period, confidence
// for NF_LOAD; timePeriod and confidence for NSI_LOAD_LEVEL only with NsiLoadExt), and so does
// SLICE_LOAD_LEVEL (TS 23.288 Table 6.3.3A-4), with the level only (SliceLoadLevelInformation has
// no confidence or time period) and the same level as NSI_LOAD_LEVEL from the same model.
func TestPredictionsConformToTS29520(t *testing.T) {
	f, now := predictFixture(t)
	start, end := now.Add(time.Hour), now.Add(2*time.Hour)
	anaReq := fmt.Sprintf(`{"startTs": %q, "endTs": %q}`, start.Format(time.RFC3339), end.Format(time.RFC3339))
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
	t.Run("NF_LOAD", func(t *testing.T) {
		body, code := get(t, "event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "ana-req", anaReq)
		var d gen.AnalyticsData
		if err := json.Unmarshal(body, &d); err != nil || code != 200 || d.NfLoadLevelInfos == nil {
			t.Fatalf("%d %v %s", code, err, body)
		}
		info := (*d.NfLoadLevelInfos)[0]
		if *info.NfLoadLevelAverage != 30 || *info.NfLoadLevelpeak != 35 || info.Confidence == nil || *info.Confidence != 0 {
			t.Errorf("prediction %s", body)
		}
		if !d.Start.Equal(start) || !d.Expiry.Equal(end) {
			t.Errorf("validity %v..%v, want %v..%v", d.Start, d.Expiry, start, end)
		}
	})
	nsi := func(features string) gen.NsiLoadLevelInfo {
		t.Helper()
		kv := []string{
			"event-id", nsiEvent, "ana-req", anaReq,
			efParam, `{"anySlice": true, "listOfAnaSubsets": ["NUM_OF_PDU_SESS_ESTBL", "NUM_OF_UE_REG"]}`,
		}
		if features != "" {
			kv = append(kv, "supported-features", features)
		}
		body, code := get(t, kv...)
		var d gen.AnalyticsData
		if err := json.Unmarshal(body, &d); err != nil || code != 200 || d.NsiLoadLevelInfos == nil || len(*d.NsiLoadLevelInfos) != 1 {
			t.Fatalf("%d %v %s", code, err, body)
		}
		return (*d.NsiLoadLevelInfos)[0]
	}
	t.Run("NSI_LOAD_LEVEL without NsiLoadExt", func(t *testing.T) {
		info := nsi("")
		if info.LoadLevelInformation != 60 || info.NumOfPduSess.Number != 6 || info.NumOfUes.Number != 9 || info.Confidence != nil || info.TimePeriod != nil {
			t.Errorf("%+v", info)
		}
	})
	t.Run("NSI_LOAD_LEVEL with NsiLoadExt", func(t *testing.T) {
		// AnalyticsInfo numbers NsiLoadExt 13 (TS 29.520 Table 5.2.8-1), not 14 as
		// EventsSubscription does: "1000" offers it, "2000" (ServiceExperienceExt) does not.
		info := nsi("1000")
		if info.Confidence == nil || info.TimePeriod == nil || !info.TimePeriod.StartTime.Equal(start) {
			t.Errorf("%+v", info)
		}
		if other := nsi("2000"); other.Confidence != nil || other.TimePeriod != nil {
			t.Errorf("feature 14 of AnalyticsInfo taken as NsiLoadExt: %+v", other)
		}
	})
	t.Run("a period beyond the prediction horizon is refused", func(t *testing.T) {
		far := fmt.Sprintf(`{"startTs": %q, "endTs": %q}`, now.Add(25*time.Hour).Format(time.RFC3339), now.Add(26*time.Hour).Format(time.RFC3339))
		body, code := get(t, "event-id", nsiEvent, "ana-req", far, efParam, `{"anySlice": true}`)
		if code != 400 || !strings.Contains(string(body), "beyond the prediction horizon") {
			t.Errorf("%d %s", code, body)
		}
	})
	t.Run("SLICE_LOAD_LEVEL predicts the level", func(t *testing.T) {
		body, code := get(t, "event-id", "LOAD_LEVEL_INFORMATION", "ana-req", anaReq, efParam, `{"anySlice": true}`)
		var d gen.AnalyticsData
		if err := json.Unmarshal(body, &d); err != nil || code != 200 || d.SliceLoadLevelInfos == nil || len(*d.SliceLoadLevelInfos) != 1 {
			t.Fatalf("%d %v %s", code, err, body)
		}
		info := (*d.SliceLoadLevelInfos)[0]
		if info.LoadLevelInformation != 60 || len(info.Snssais) != 1 {
			t.Errorf("%+v", info)
		}
		if !d.Start.Equal(start) || !d.Expiry.Equal(end) {
			t.Errorf("validity %v..%v, want %v..%v", d.Start, d.Expiry, start, end)
		}
		far := fmt.Sprintf(`{"startTs": %q, "endTs": %q}`, now.Add(25*time.Hour).Format(time.RFC3339), now.Add(26*time.Hour).Format(time.RFC3339))
		if body, code := get(t, "event-id", "LOAD_LEVEL_INFORMATION", "ana-req", far, efParam, `{"anySlice": true}`); code != 400 ||
			!strings.Contains(string(body), "beyond the prediction horizon") {
			t.Errorf("beyond the horizon: %d %s", code, body)
		}
	})
}

// TestPredictionSubscription: a PERIODIC NF_LOAD subscription with a positive offsetPeriod (a
// prediction of the next offset at each report) is created, answering the negotiated features;
// offsetPeriod 0 is refused.
func TestPredictionSubscription(t *testing.T) {
	f, _ := predictFixture(t)
	body := `{"eventSubscriptions": [{"event": "NF_LOAD", "tgtUe": {"anyUe": true}, "notificationMethod": "PERIODIC", "repetitionPeriod": 60,
		"extraReportReq": {"offsetPeriod": 3600}}], "notificationURI": "` + notifyTo + `", "supportedFeatures": "2840"}`
	w := f.serve(t, http.MethodPost, evRoot+subscriptionsTemplate, body)
	if w.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var resp gen.NnwdafEventsSubscription
	// Offered 0x2840: features 7 (NfLoad), 12 and 14 (NsiLoadExt); in common with this NWDAF
	// (7, 9, 11, 14): 7 and 14, 0x2040.
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp.SupportedFeatures == nil || *resp.SupportedFeatures != "2040" {
		t.Errorf("supportedFeatures %v (%v)", resp.SupportedFeatures, err)
	}
	bad := strings.Replace(body, `"offsetPeriod": 3600`, `"offsetPeriod": 0`, 1)
	if w := f.serve(t, http.MethodPost, evRoot+subscriptionsTemplate, bad); w.Code != http.StatusBadRequest {
		t.Errorf("offsetPeriod 0: status %d", w.Code)
	}
	slice := `{"eventSubscriptions": [{"event": "SLICE_LOAD_LEVEL", "anySlice": true, "notificationMethod": "PERIODIC", "repetitionPeriod": 60,
		"extraReportReq": {"offsetPeriod": 3600}}], "notificationURI": "` + notifyTo + `", "supportedFeatures": "400"}`
	if w := f.serve(t, http.MethodPost, evRoot+subscriptionsTemplate, slice); w.Code != http.StatusCreated {
		t.Errorf("SLICE_LOAD_LEVEL prediction subscription: status %d %s", w.Code, w.Body)
	}
}
