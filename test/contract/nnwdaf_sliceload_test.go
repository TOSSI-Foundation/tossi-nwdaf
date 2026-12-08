// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// SLICE_LOAD_LEVEL: the AnalyticsInfo answers for LOAD_LEVEL_INFORMATION, the
// SLICE_LOAD_LEVEL subscription and its notification against TS 29.520 Rel-18, the
// slice-filtered SMF subscription the collector sends against TS 29.508, and the collector's
// callback.

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/callback"
	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/gin-gonic/gin"
)

func sdOf(s string) *string { return &s }

// sliceKeyA is sliceload.Key of the S-NSSAI 1-010203.
const sliceKeyA = "1-010203"

// sliceSamples is a fixed Source: slice 1-010203 (capacity 10) with 4, 5, 6 active sessions
// in the last 30 s, slice 2 (capacity 4) with 1.
type sliceSamples struct{ now time.Time }

func (s sliceSamples) Slices() []sliceload.Slice {
	return []sliceload.Slice{{Snssai: gen.Snssai{Sst: 1, Sd: sdOf("010203")}, Capacity: 10}, {Snssai: gen.Snssai{Sst: 2}, Capacity: 4}}
}

func (s sliceSamples) Samples(i int) []sliceload.Sample {
	if i == 1 {
		return []sliceload.Sample{{At: s.now.Add(-10 * time.Second), Sessions: 1, SMFs: 1}}
	}
	var out []sliceload.Sample
	for k, n := range []int{4, 5, 6} {
		out = append(out, sliceload.Sample{At: s.now.Add(time.Duration(k-3) * 10 * time.Second), Sessions: n, SMFs: 1})
	}
	return out
}

type sliceFixture struct {
	e    *gin.Engine
	clk  *clock.Manual
	mgr  *subscriptions.Manager
	sent *capture
}

func sliceEngine(t *testing.T) sliceFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0)
	engines := analytics.NewSet(sliceload.NewEngine(sliceSamples{now: p3t0}))
	sent := &capture{arrived: make(chan struct{}, 16)}
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: sent, Clock: clk,
		NewID:              func() string { return "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e6f" },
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
	return sliceFixture{e: e, clk: clk, mgr: mgr, sent: sent}
}

// TestSliceLoadAnalyticsConformsToTS29520: GET /analytics for LOAD_LEVEL_INFORMATION (the
// AnalyticsInfo name of slice load; SLICE_LOAD_LEVEL is not an EventId).
func TestSliceLoadAnalyticsConformsToTS29520(t *testing.T) {
	f := &nfLoadFixture{e: sliceEngine(t).e}
	for _, tc := range []struct {
		name   string
		query  string
		status int
		cause  string
		want   map[string]int // S-NSSAI key → level
	}{
		// The slices must be named (TS 23.288 V18.13.0 clause 6.3.1; TS 29.520 EventFilter NOTE 1):
		// without an event-filter the conditional-but-required query parameter is missing, and an
		// event-filter without snssais or anySlice=true is an incorrect value of it (TS 29.500
		// Table 5.2.7.2-1).
		{"slice: no event-filter", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION"), 400, problem.MandatoryQueryParamMissing, nil},
		{
			"slice: empty event-filter", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{}`),
			400, problem.MandatoryQueryParamIncorrect, nil,
		},
		{
			"slice: anySlice false alone", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"anySlice": false}`),
			400, problem.MandatoryQueryParamIncorrect, nil,
		},
		{
			"empty snssais", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"snssais": []}`),
			400, problem.MandatoryQueryParamIncorrect, nil,
		},
		{
			"snssais not a list", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"snssais": {"sst": 1}}`),
			400, "", nil,
		},
		{
			"anySlice", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"anySlice": true}`), 200, "",
			map[string]int{sliceKeyA: 50, "2": 25},
		},
		{
			"one slice", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"snssais": [{"sst": 1, "sd": "010203"}]}`),
			200, "",
			map[string]int{sliceKeyA: 50},
		},
		{
			"a slice not configured: 204", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"snssais": [{"sst": 3}]}`),
			204, "", nil,
		},
		{
			"NF filter not supported for slices", analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"anySlice": true, "nfTypes": ["SMF"]}`),
			400, problem.MandatoryQueryParamIncorrect, nil,
		},
		{"SLICE_LOAD_LEVEL is not an EventId", analyticsQuery("event-id", "SLICE_LOAD_LEVEL"), 400, problem.MandatoryQueryParamIncorrect, nil},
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
					t.Errorf("cause %q, want %q", deref(pd.Cause), tc.cause)
				}
			}
			if tc.want != nil {
				var d gen.AnalyticsData
				if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil || d.SliceLoadLevelInfos == nil {
					t.Fatalf("%v %s", err, w.Body)
				}
				got := map[string]int{}
				for _, s := range *d.SliceLoadLevelInfos {
					got[sliceload.Key(s.Snssais[0])] = s.LoadLevelInformation
				}
				if len(got) != len(tc.want) {
					t.Errorf("levels %v, want %v", got, tc.want)
				}
				for k, v := range tc.want {
					if got[k] != v {
						t.Errorf("levels %v, want %v", got, tc.want)
					}
				}
			}
		})
	}
}

// TestSliceLoadSubscriptionConformsToTS29520: a THRESHOLD subscription on loadLevelThreshold
// is created (201) and notified with sliceLoadLevelInfo for the slice that reached it.
func TestSliceLoadSubscriptionConformsToTS29520(t *testing.T) {
	sf := sliceEngine(t)
	e, clk, mgr, sent := sf.e, sf.clk, sf.mgr, sf.sent
	ctx, cancel := context.WithCancel(t.Context())
	go mgr.Run(ctx)
	t.Cleanup(func() { cancel(); <-mgr.Done() })
	f := &nfLoadFixture{e: e}

	create := `{"eventSubscriptions": [{"event": "SLICE_LOAD_LEVEL", "snssaia": [{"sst": 1, "sd": "010203"}], "loadLevelThreshold": 40}],` +
		` "notificationURI": "` + notifyTo + `", "notifCorrId": "s1"}`
	collection := evRoot + subscriptionsTemplate
	w := f.serve(t, http.MethodPost, collection, create)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, create)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("201 does not conform: %v\n%s", err, w.Body)
	}
	if _, ok := clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	clk.Advance(30 * time.Second)
	select {
	case <-sent.arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no threshold notification")
	}
	sent.mu.Lock()
	note := sent.bodies[0]
	sent.mu.Unlock()
	var notes []json.RawMessage
	if err := json.Unmarshal(note, &notes); err != nil || len(notes) != 1 {
		t.Fatalf("notification %s: %v", note, err)
	}
	if err := validate(schemaFor(t, evts, sNnwdafNotification), notes[0]); err != nil {
		t.Errorf("notification is not a valid %s: %v\n%s", sNnwdafNotification, err, notes[0])
	}
	if !strings.Contains(string(notes[0]), `"sliceLoadLevelInfo":{"loadLevelInformation":50,"snssais":[{"sd":"010203","sst":1}]}`) {
		t.Errorf("notification %s", notes[0])
	}

	// loadLevelThreshold is required for a threshold subscription of slice load.
	bad := `{"eventSubscriptions": [{"event": "SLICE_LOAD_LEVEL"}], "notificationURI": "` + notifyTo + `"}`
	w = f.serve(t, http.MethodPost, collection, bad)
	in = yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, bad)
	if w.Code != http.StatusBadRequest || checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()) != nil ||
		!strings.Contains(w.Body.String(), "loadLevelThreshold") {
		t.Errorf("without loadLevelThreshold: %d %s", w.Code, w.Body)
	}
}

// smfCapture is an SMF that records the subscription requests.
type smfCapture struct {
	mu   sync.Mutex
	reqs []gen.NsmfEventExposure
}

func (s *smfCapture) SmfSubscribe(_ context.Context, root string, req gen.NsmfEventExposure) (*consumer.SmfCreated, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqs = append(s.reqs, req)
	return &consumer.SmfCreated{URI: root + "/nsmf-event-exposure/v1/subscriptions/1"}, nil
}

func (s *smfCapture) SmfRenew(context.Context, string, gen.NsmfEventExposure) (consumer.Renewed, error) {
	return consumer.Renewed{}, nil
}

func (s *smfCapture) SmfUnsubscribe(context.Context, string) ([]interop.Deviation, error) {
	return nil, nil
}

type oneSMF struct{}

func (oneSMF) Producers(string) []nfctx.Producer {
	return []nfctx.Producer{{NfInstanceID: "d7bf4781-0000-4000-8000-000000000001", NfType: "SMF", APIRoot: "http://smf.example.org:29502"}}
}

// TestSliceCollectorRequestsAndCallback: the collector's subscription is a valid TS 29.508
// NsmfEventExposure carrying the slice filter; its callback answers 204, 404
// SUBSCRIPTION_NOT_FOUND for an unknown correlation ID (and with no collector at all), and
// 400 for a malformed body, each a valid ProblemDetails.
func TestSliceCollectorRequestsAndCallback(t *testing.T) {
	smf := &smfCapture{}
	clk := clock.NewManual(p3t0)
	c := sliceload.New(sliceload.Options{
		Slices: []sliceload.Slice{{Snssai: gen.Snssai{Sst: 1, Sd: sdOf("010203")}, Capacity: 10}}, Producers: oneSMF{}, SMF: smf,
		NfInstanceID: nwdafInstanceID, CallbackRoot: "http://nwdaf.example.org:29520/nnwdaf-callback/v1",
		RequestedExpiry: time.Hour, SampleInterval: 10 * time.Second, Clock: clk,
		NewID: func() string { return corrID },
	})
	ctx, cancel := context.WithCancel(t.Context())
	go c.Run(ctx)
	if _, ok := clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("collector not waiting")
	}
	cancel()
	<-c.Done()
	smf.mu.Lock()
	reqs := smf.reqs
	smf.mu.Unlock()
	if len(reqs) != 1 {
		t.Fatalf("%d requests", len(reqs))
	}
	mustValid(t, nsmf, sNsmfEventExposure, reqs[0])
	if reqs[0].Snssai == nil || reqs[0].Snssai.Sst != 1 || *reqs[0].Snssai.Sd != "010203" ||
		reqs[0].NotifUri != "http://nwdaf.example.org:29520/nnwdaf-callback/v1/smf-slice-events/"+corrID {
		t.Errorf("request %+v", reqs[0])
	}

	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name   string
		sink   callback.SliceSink
		corr   string
		body   string
		status int
		cause  string
	}{
		{
			"unknown correlation ID", c, "not-a-subscription", `{"notifId": "x", "eventNotifs": [{"event": "PDU_SES_EST", "timeStamp": "2026-10-24T15:00:00Z"}]}`,
			404, problem.SubscriptionNotFound,
		},
		{"no collector", nil, corrID, `{"notifId": "x", "eventNotifs": []}`, 404, problem.SubscriptionNotFound},
		{"malformed", c, corrID, `{"eventNotifs": "PDU_SES_EST"}`, 400, problem.InvalidMsgFormat},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{{Name: callback.API, Versions: []string{callback.Version}}}})
			sbi.Group(e, callback.API, callback.Version).POST(callback.SMFSliceEventsPath, callback.SMFSliceEventNotify(tc.sink))
			f := &nfLoadFixture{e: e}
			w := f.serve(t, http.MethodPost, "/"+callback.API+"/"+callback.Version+"/smf-slice-events/"+tc.corr, tc.body)
			if w.Code != tc.status || w.Header().Get("Content-Type") != problem.ContentType {
				t.Fatalf("%d %s %s", w.Code, w.Header().Get("Content-Type"), w.Body)
			}
			var pd gen.ProblemDetails
			if err := json.Unmarshal(w.Body.Bytes(), &pd); err != nil || deref(pd.Cause) != tc.cause {
				t.Errorf("cause %q, want %q", deref(pd.Cause), tc.cause)
			}
			mustValid(t, common, sProblemDetails, pd)
		})
	}
}

// TestSliceLoadSubscriptionSliceSelector: a SLICE_LOAD_LEVEL subscription must name its slices
// (TS 23.288 V18.13.0 clause 6.3.1; TS 29.520 EventSubscription NOTE 1: "snssais" (snssaia in the
// Rel-18 YAML) or "anySlice" set to true). Missing: 400 MANDATORY_IE_MISSING naming snssaia; an
// empty list: 400 OPTIONAL_IE_INCORRECT; named: 201. Every answer conforms to the Rel-18 YAML.
func TestSliceLoadSubscriptionSliceSelector(t *testing.T) {
	const a = "/eventSubscriptions/0"
	collection := evRoot + subscriptionsTemplate
	for _, tc := range []struct {
		name, event string
		status      int
		cause       string
		param       string
	}{
		{"snssaia list", `{"event": "SLICE_LOAD_LEVEL", "snssaia": [{"sst": 1, "sd": "010203"}], "loadLevelThreshold": 40}`, 201, "", ""},
		{"anySlice true", `{"event": "SLICE_LOAD_LEVEL", "anySlice": true, "loadLevelThreshold": 40}`, 201, "", ""},
		{"no slice", `{"event": "SLICE_LOAD_LEVEL", "loadLevelThreshold": 40}`, 400, problem.MandatoryIEMissing, a + "/snssaia"},
		{"subscription: anySlice false alone", `{"event": "SLICE_LOAD_LEVEL", "anySlice": false, "loadLevelThreshold": 40}`, 400, problem.MandatoryIEMissing, a + "/snssaia"},
		{
			"periodic, no slice", `{"event": "SLICE_LOAD_LEVEL", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`,
			400, problem.MandatoryIEMissing, a + "/snssaia",
		},
		{"empty snssaia", `{"event": "SLICE_LOAD_LEVEL", "snssaia": [], "loadLevelThreshold": 40}`, 400, problem.MandatoryIEIncorrect, a + "/snssaia"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sf := sliceEngine(t) // its own store: the fixture's subscription IDs repeat
			ctx, cancel := context.WithCancel(t.Context())
			go sf.mgr.Run(ctx)
			t.Cleanup(func() { cancel(); <-sf.mgr.Done() })
			f := &nfLoadFixture{e: sf.e}
			body := `{"eventSubscriptions": [` + tc.event + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "s1"}`
			w := f.serve(t, http.MethodPost, collection, body)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			if tc.cause != "" {
				cause, params := invalidParams(t, w.Body.Bytes())
				if cause != tc.cause || !params[tc.param] || len(params) != 1 {
					t.Errorf("cause %q, invalidParams %v; want %s naming only %s", cause, params, tc.cause, tc.param)
				}
			}
		})
	}
}
