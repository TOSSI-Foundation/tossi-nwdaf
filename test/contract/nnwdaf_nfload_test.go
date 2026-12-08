// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// NF_LOAD: the answers of GET /analytics and of the subscription operations with the NF_LOAD
// engine registered, and the notification it sends, validated against the original TS 29.520
// Rel-18 YAML. The engine reads the NRF load store fed with discovery results shaped like the
// TossiCore NRF's (no live data, no SUPI).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/nfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/gin-gonic/gin"
)

const (
	labAMF   = "8f028760-dd91-5b19-8181-b45e2f446da6"
	labSMF   = "d7bf4781-0000-4000-8000-000000000001"
	notifyTo = "http://consumer.example.org/nwdaf-notify"
)

var p3t0 = time.Date(2026, 10, 24, 15, 0, 0, 0, time.UTC)

// capture records the notifications the manager sends.
type capture struct {
	mu      sync.Mutex
	bodies  [][]byte
	arrived chan struct{}
}

func (c *capture) Notify(_ context.Context, uri string, body []gen.NnwdafEventsSubscriptionNotification) (int, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	c.bodies = append(c.bodies, b)
	c.mu.Unlock()
	c.arrived <- struct{}{}
	return http.StatusNoContent, nil
}

type nfLoadFixture struct {
	e    *gin.Engine
	clk  *clock.Manual
	mgr  *subscriptions.Manager
	sent *capture
}

// newNFLoadFixture feeds ten one-minute discoveries ending at now = p3t0+10m: the AMF
// REGISTERED with load 3,4,...,12 percent, the SMF REGISTERED without load.
func newNFLoadFixture(t *testing.T) *nfLoadFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0)
	nrf := nrfload.New(2*time.Hour, clk, nil)
	for i := 0; i < 10; i++ {
		clk.Advance(time.Minute)
		ts, load := clk.Now(), 3+i
		amf := gen.NrfDiscNFProfile{NfInstanceId: labAMF, NfType: gen.NFTypeAMF, NfStatus: gen.NFStatusREGISTERED, Load: &load, LoadTimeStamp: &ts}
		nrf.ObserveDiscovery("AMF", []gen.NrfDiscNFProfile{amf})
		nrf.Observe(amf)
		nrf.ObserveDiscovery("SMF", []gen.NrfDiscNFProfile{{NfInstanceId: labSMF, NfType: gen.NFTypeSMF, NfStatus: gen.NFStatusREGISTERED}})
	}
	engines := analytics.NewSet(nfload.New(nrf, nil, nil))
	sent := &capture{arrived: make(chan struct{}, 16)}
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: sent, Clock: clk,
		NewID:              func() string { return "3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c" },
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
	return &nfLoadFixture{e: e, clk: clk, mgr: mgr, sent: sent}
}

func (f *nfLoadFixture) serve(t *testing.T, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", jsonCT)
	}
	w := httptest.NewRecorder()
	f.e.ServeHTTP(w, req)
	return w
}

// TestNFLoadAnalyticsConformsToTS29520: every GET /analytics answer of the NF_LOAD engine has
// the expected status and cause and conforms to the YAML.
func TestNFLoadAnalyticsConformsToTS29520(t *testing.T) {
	f := newNFLoadFixture(t)
	past := func(from, to time.Duration) string {
		return `{"startTs": "` + p3t0.Add(from).Format(time.RFC3339) + `", "endTs": "` + p3t0.Add(to).Format(time.RFC3339) + `"}`
	}
	for _, tc := range []struct {
		name   string
		query  string
		status int
		cause  string
		check  func(t *testing.T, d gen.AnalyticsData)
	}{
		{"default window: the last 5 minutes", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget), 200, "", func(t *testing.T, d gen.AnalyticsData) {
			if d.Start == nil || !d.Start.Equal(p3t0.Add(5*time.Minute)) || !d.Expiry.Equal(p3t0.Add(10*time.Minute)) {
				t.Errorf("period %v..%v", d.Start, d.Expiry)
			}
			infos := *d.NfLoadLevelInfos
			if len(infos) != 2 || *infos[0].NfInstanceId != labAMF || *infos[1].NfInstanceId != labSMF {
				t.Fatalf("entries %+v", infos)
			}
			// AMF loads 7..12 in [t0+5m, t0+10m] (6 samples): mean 9.5 → 10, peak 12.
			amf := infos[0]
			if *amf.NfLoadLevelAverage != 10 || *amf.NfLoadLevelpeak != 12 || *amf.NfStatus.StatusRegistered != 100 {
				t.Errorf("AMF %+v %+v", amf, *amf.NfStatus)
			}
			// No load reported and no assigned resources: left out, not 0.
			if smf := infos[1]; smf.NfLoadLevelAverage != nil || smf.NfLoadLevelpeak != nil || smf.NfCpuUsage != nil || smf.NfMemoryUsage != nil {
				t.Errorf("SMF has values for missing inputs: %+v", smf)
			}
			if d.AnaMetaInfo != nil {
				t.Errorf("anaMetaInfo without anaMeta: %+v", d.AnaMetaInfo)
			}
		}},
		{"anaMeta, filter and maxObjectNbr", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget,
			"ana-req", `{"anaMeta": ["NUM_OF_SAMPLES", "DATA_WINDOW"], "maxObjectNbr": 1}`,
			"event-filter", `{"nfTypes": ["AMF", "SMF"]}`), 200, "", func(t *testing.T, d gen.AnalyticsData) {
			if len(*d.NfLoadLevelInfos) != 1 {
				t.Errorf("maxObjectNbr 1: %d entries", len(*d.NfLoadLevelInfos))
			}
			if m := d.AnaMetaInfo; m == nil || m.NumSamples == nil || *m.NumSamples != 12 || m.DataWindow == nil {
				t.Errorf("anaMetaInfo %+v", m)
			}
		}},
		{"past period with data", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "ana-req", past(time.Minute, 3*time.Minute),
			"event-filter", `{"nfInstanceIds": ["`+labAMF+`"]}`), 200, "", func(t *testing.T, d gen.AnalyticsData) {
			if a := (*d.NfLoadLevelInfos)[0]; *a.NfLoadLevelAverage != 4 || *a.NfLoadLevelpeak != 5 {
				t.Errorf("AMF loads 3,4,5: %+v", a)
			}
		}},
		{"inputs exist, nothing matches: 204", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "event-filter", `{"nfTypes": ["UPF"]}`), 204, "", nil},
		{"nfSetIds match no followed NF: 204", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "event-filter", `{"nfSetIds": ["set1.smfset.5gc.mnc001.mcc001"]}`), 204, "", nil},
		{
			"past period without data: 500 UNAVAILABLE_DATA", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "ana-req", past(-time.Hour, -30*time.Minute)),
			500, problem.UnavailableData, nil,
		},
		{
			"past and future: BOTH_STAT_PRED_NOT_ALLOWED", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "ana-req", past(5*time.Minute, time.Hour)),
			400, problem.BothStatPredNotAllowed, nil,
		},
		{
			"future only: no predictions", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "ana-req", past(time.Hour, 2*time.Hour)),
			400, problem.OptionalQueryParamIncorrect, nil,
		},
		{
			"unsupported filter attribute", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "event-filter", `{"dnns": ["internet"]}`),
			400, problem.OptionalQueryParamIncorrect, nil,
		},
		{
			"unsupported ana-req attribute", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "ana-req", `{"accuracy": "HIGH"}`),
			400, problem.OptionalQueryParamIncorrect, nil,
		},
		{
			"UE-level target", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", `{"intGroupIds": ["01ab-001-001-00000001"]}`),
			400, problem.MandatoryQueryParamIncorrect, nil,
		},
		{"any UE target", analyticsQuery("event-id", "NF_LOAD", "tgt-ue", `{"anyUe": true}`), 200, "", nil},
		{"analytics without an engine", analyticsQuery("event-id", "UE_MOBILITY"), 400, problem.MandatoryQueryParamIncorrect, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := aiRoot + analyticsTemplate + tc.query
			w := f.serve(t, http.MethodGet, target, "")
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			if tc.cause != "" {
				var pd gen.ProblemDetails
				if err := json.Unmarshal(w.Body.Bytes(), &pd); err != nil || deref(pd.Cause) != tc.cause {
					t.Errorf("cause %q, want %q (%v)", deref(pd.Cause), tc.cause, err)
				}
			}
			if tc.status == 204 && w.Body.Len() != 0 {
				t.Errorf("204 with a body: %s", w.Body)
			}
			if tc.check != nil {
				var d gen.AnalyticsData
				if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil {
					t.Fatal(err)
				}
				tc.check(t, d)
			}
		})
	}
}

// TestNFLoadSubscriptionConformsToTS29520: create (with the immediate report), replace,
// the periodic notification and delete conform to the YAML.
func TestNFLoadSubscriptionConformsToTS29520(t *testing.T) {
	f := newNFLoadFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	go f.mgr.Run(ctx)
	t.Cleanup(func() { cancel(); <-f.mgr.Done() })

	create := `{"eventSubscriptions": [{"event": "NF_LOAD", "tgtUe": {"anyUe": true}, "notificationMethod": "PERIODIC", "repetitionPeriod": 60,` +
		` "nfTypes": ["AMF"], "extraReportReq": {"anaMeta": ["NUM_OF_SAMPLES"]}}],` +
		` "evtReq": {"immRep": true}, "notificationURI": "` + notifyTo + `", "notifCorrId": "c1"}`
	collection := evRoot + subscriptionsTemplate
	w := f.serve(t, http.MethodPost, collection, create)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, create)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("201 does not conform: %v\n%s", err, w.Body)
	}
	loc := w.Header().Get("Location")
	if loc != "http://nwdaf.example.org:29520"+collection+"/3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c" {
		t.Errorf("Location %q", loc)
	}
	var created gen.NnwdafEventsSubscription
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil || created.EventNotifications == nil ||
		len(*created.EventNotifications) != 1 || (*created.EventNotifications)[0].NfLoadLevelInfos == nil {
		t.Fatalf("immediate report missing: %v %s", err, w.Body)
	}

	individual := collection + "/3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c"
	replace := strings.Replace(create, `"repetitionPeriod": 60`, `"repetitionPeriod": 120`, 1)
	w = f.serve(t, http.MethodPut, individual, replace)
	if w.Code != http.StatusOK {
		t.Fatalf("replace: %d %s", w.Code, w.Body)
	}
	in = yamlInput(t, spec.NnwdafEvents, subscriptionTemplate, http.MethodPut, individual, jsonCT, replace)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("200 does not conform: %v\n%s", err, w.Body)
	}

	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	for i := 0; i < 4; i++ { // 4 × 30 s = the replaced 120 s period
		f.clk.Advance(30 * time.Second)
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case <-f.sent.arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no periodic notification")
	}
	f.sent.mu.Lock()
	note := f.sent.bodies[0]
	f.sent.mu.Unlock()
	var notes []json.RawMessage
	if err := json.Unmarshal(note, &notes); err != nil || len(notes) != 1 {
		t.Fatalf("notification %s: %v", note, err)
	}
	if err := validate(schemaFor(t, evts, sNnwdafNotification), notes[0]); err != nil {
		t.Errorf("notification is not a valid %s: %v\n%s", sNnwdafNotification, err, notes[0])
	}
	var n gen.NnwdafEventsSubscriptionNotification
	if err := json.Unmarshal(notes[0], &n); err != nil || n.SubscriptionId != "3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c" ||
		deref(n.NotifCorrId) != "c1" {
		t.Errorf("notification %+v %v", n, err)
	}

	w = f.serve(t, http.MethodDelete, individual, "")
	in = yamlInput(t, spec.NnwdafEvents, subscriptionTemplate, http.MethodDelete, individual, "", "")
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", w.Code, w.Body)
	}
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("204 does not conform: %v", err)
	}
	w = f.serve(t, http.MethodDelete, individual, "")
	if w.Code != http.StatusNotFound {
		t.Errorf("second delete: %d", w.Code)
	}
}

// TestNFLoadLoadOnlyTypesConformToTS29520: NF_LOAD answers for the NF types followed for status
// and load only (dataCollection.nrfLoad.nfTypes) conform to the YAML, alone and with the
// Event Exposure producers.
func TestNFLoadLoadOnlyTypesConformToTS29520(t *testing.T) {
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0)
	nrf := nrfload.New(2*time.Hour, clk, nil)
	const udm, pcf = "d0000000-0000-4000-8000-0000000000d1", "c0000000-0000-4000-8000-0000000000c1"
	for i := 0; i < 5; i++ {
		clk.Advance(time.Minute)
		ts, load := clk.Now(), 20+i
		for _, p := range []gen.NrfDiscNFProfile{
			{NfInstanceId: labAMF, NfType: gen.NFTypeAMF, NfStatus: gen.NFStatusREGISTERED, Load: &load, LoadTimeStamp: &ts},
			{NfInstanceId: udm, NfType: gen.NFTypeUDM, NfStatus: gen.NFStatusREGISTERED, Load: &load, LoadTimeStamp: &ts},
			{NfInstanceId: pcf, NfType: gen.NFTypePCF, NfStatus: gen.NFStatusREGISTERED},
		} {
			nrf.ObserveDiscovery(string(p.NfType), []gen.NrfDiscNFProfile{p})
			nrf.Observe(p)
		}
	}
	p := producer.NewWithEngines(producer.Options{Engines: analytics.NewSet(nfload.New(nrf, nil, nil)), Clock: clk})
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{{Name: analyticsinfo.API, Versions: []string{analyticsinfo.Version}}}})
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, analyticsinfo.Version), p)
	for _, tc := range []struct {
		name, filter string
		want         []string
	}{
		{"load-only types", `{"nfTypes": ["UDM", "PCF"]}`, []string{udm, pcf}},
		{"every followed type", `{"nfTypes": ["AMF", "UDM", "PCF"]}`, []string{labAMF, udm, pcf}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := aiRoot + analyticsTemplate + analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "event-filter", tc.filter)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
			w := httptest.NewRecorder()
			e.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("status %d: %s", w.Code, w.Body)
			}
			in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			var d gen.AnalyticsData
			if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil || d.NfLoadLevelInfos == nil {
				t.Fatalf("body %s: %v", w.Body, err)
			}
			var got []string
			for _, i := range *d.NfLoadLevelInfos {
				got = append(got, *i.NfInstanceId)
				if *i.NfInstanceId == pcf && (i.NfLoadLevelAverage != nil || i.NfLoadLevelpeak != nil) {
					t.Errorf("PCF without reported load has load values: %+v", i)
				}
			}
			slices.Sort(got)
			want := slices.Sorted(slices.Values(tc.want))
			if !slices.Equal(got, want) {
				t.Errorf("instances %v, want %v", got, want)
			}
		})
	}
}
