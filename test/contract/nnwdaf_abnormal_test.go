// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// ABNORMAL_BEHAVIOUR, aggregate any-UE PING_PONG_ACROSS_CELLS (analytics/abnormal):
// the AnalyticsInfo answers and a PERIODIC subscription's notification conform to the Rel-18 YAML,
// carry no SUPI, and the refusals carry their TS 29.500 causes. Offline proof of concept: the
// cell changes are synthetic, made at run time (no recorded source moves UEs across cells).

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/abnormal"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/gin-gonic/gin"
)

const (
	abTai    = `{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}`
	abTaiKey = "001-01-000001"
)

type abnormalFixture struct {
	nfLoadFixture
	w     *ueprivate.Windows
	supis []string
}

// abnormalEngine: windows of 15 min aligned at p3t0 (15:00); [15:00, 15:15) and [15:15, 15:30)
// hold 6 of 20 and 12 of 20 ping-ponging UEs; the clock ends at 15:31.
func abnormalEngine(t *testing.T) *abnormalFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0.Add(-time.Minute))
	w := ueprivate.New(ueprivate.Options{Now: clk.Now, Classifiers: map[string]ueprivate.Classifier{abnormal.ExceptionPingPong: ueprivate.PingPong(2)}})
	w.CollectionState(true, clk.Now()) // the AMF collection is complete throughout
	f := &abnormalFixture{w: w}
	clk.Advance(time.Minute + time.Second) // 15:00:01
	f.fill(clk, 6)
	f.fill(clk, 12)
	clk.Advance(time.Minute - time.Second) // 15:31
	engines := analytics.NewSet(abnormal.New(w))
	sent := &capture{arrived: make(chan struct{}, 16)}
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: sent, Clock: clk,
		NewID:              func() string { return "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e70" },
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
	f.nfLoadFixture = nfLoadFixture{e: e, clk: clk, mgr: mgr, sent: sent}
	return f
}

// fill puts 20 UEs into the window the clock is in, affected of them ping-ponging, and moves
// the clock one window on.
func (f *abnormalFixture) fill(clk *clock.Manual, affected int) {
	for i := range 20 {
		s := fmt.Sprintf("imsi-00101%010d", rand.Int64N(1e10))
		f.supis = append(f.supis, s)
		cells := []string{"A", "B"}
		if i < affected {
			cells = []string{"A", "B", "A", "B"}
		}
		for _, c := range cells {
			f.w.ObserveCell(s, abTaiKey, c)
		}
	}
	clk.Advance(15 * time.Minute)
}

func (f *abnormalFixture) noSupi(t *testing.T, body []byte) {
	t.Helper()
	for _, s := range f.supis {
		if strings.Contains(string(body), s[len("imsi-"):]) {
			t.Fatalf("a SUPI in a response or notification body (%d bytes; not printed)", len(body))
		}
	}
}

func TestAbnormalAnalyticsConformsToTS29520(t *testing.T) {
	f := abnormalEngine(t)
	period := `{"startTs": "` + p3t0.Format(time.RFC3339) + `", "endTs": "` + p3t0.Add(30*time.Minute).Format(time.RFC3339) + `"}`
	filter := `{"excepIds": ["PING_PONG_ACROSS_CELLS"], "networkArea": {"tais": [` + abTai + `]}}`
	for _, tc := range []struct {
		name, query string
		status      int
		cause       string
	}{
		{"served", analyticsQuery("event-id", "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20", "tgt-ue", `{"anyUe": true}`, "event-filter", filter, "ana-req", period), 200, ""},
		{
			"exptAnaType", analyticsQuery("event-id", "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20", "tgt-ue", `{"anyUe": true}`,
				"event-filter", `{"exptAnaType": "MOBILITY", "networkArea": {"tais": [`+abTai+`]}}`, "ana-req", period),
			400, problem.MandatoryQueryParamIncorrect,
		},
		{"abnormal: no event-filter", analyticsQuery("event-id", "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20", "tgt-ue", `{"anyUe": true}`, "ana-req", period), 400, problem.MandatoryQueryParamMissing},
		{
			"no area", analyticsQuery("event-id", "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20", "tgt-ue", `{"anyUe": true}`,
				"event-filter", `{"excepIds": ["PING_PONG_ACROSS_CELLS"]}`, "ana-req", period),
			400, problem.MandatoryQueryParamIncorrect,
		},
		{"a SUPI target", analyticsQuery("event-id", "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20", "tgt-ue", `{"supis": ["`+testids.SUPI(0)+`"]}`, "event-filter", filter, "ana-req", period), 400, ""},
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
				if cause, _ := invalidParams(t, w.Body.Bytes()); cause != tc.cause {
					t.Errorf("cause %q, want %q: %s", cause, tc.cause, w.Body)
				}
			}
			f.noSupi(t, w.Body.Bytes())
			if tc.status == 200 && (!strings.Contains(w.Body.String(), `"excep":{"excepId":"PING_PONG_ACROSS_CELLS","excepTrend":"UP"},"ratio":45`) ||
				strings.Contains(w.Body.String(), `"excepLevel"`) || strings.Contains(w.Body.String(), `"tm"`) || !strings.Contains(w.Body.String(), `"locArea"`)) {
				t.Errorf("answer %s", w.Body)
			}
		})
	}
}

// TestAbnormalSubscriptionConformsToTS29520: a PERIODIC subscription (15 min) is created and its
// notification, for the window completing in the period, is a valid notification.
func TestAbnormalSubscriptionConformsToTS29520(t *testing.T) {
	f := abnormalEngine(t)
	go f.mgr.Run(t.Context())
	t.Cleanup(func() { <-f.mgr.Done() })
	collection := evRoot + subscriptionsTemplate
	sub := func(extra string) string {
		return `{"eventSubscriptions": [{"event": "ABNORMAL_BEHAVIOUR", "notificationMethod": "PERIODIC", "repetitionPeriod": 1800,` +
			` "tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}], "networkArea": {"tais": [` + abTai + `]}` +
			extra + `}], "notificationURI": "` + notifyTo + `", "notifCorrId": "ab1", "supportedFeatures": "10"}`
	}
	bad := f.serve(t, http.MethodPost, collection, sub(`, "exptAnaType": "MOBILITY"`))
	if bad.Code != http.StatusBadRequest || !strings.Contains(bad.Body.String(), "exptAnaType") {
		t.Errorf("exptAnaType: %d %s", bad.Code, bad.Body)
	}
	body := sub("")
	w := f.serve(t, http.MethodPost, collection, body)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("201 does not conform: %v\n%s", err, w.Body)
	}
	// The immediate report (evtReq.immRep) covers the 2 min before 15:31: the window that completed
	// at 15:30, 12 of 20.
	imm := strings.Replace(body, `"notifCorrId": "ab1"`, `"notifCorrId": "ab2", "evtReq": {"immRep": true}`, 1)
	f2 := abnormalEngine(t)
	wi := f2.serve(t, http.MethodPost, collection, imm)
	in = yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, imm)
	if wi.Code != http.StatusCreated || checkResponse(t, in, wi.Code, wi.Header(), wi.Body.Bytes()) != nil ||
		!strings.Contains(wi.Body.String(), `"abnorBehavrs":[{"addtMeasInfo"`) || !strings.Contains(wi.Body.String(), `"ratio":60`) {
		t.Errorf("immediate report: %d %s", wi.Code, wi.Body)
	}
	f2.noSupi(t, wi.Body.Bytes())

	// The periodic report: two more windows complete in the period [15:31, 16:01).
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	f.fill(f.clk, 10) // the window [15:30, 15:45)... filled at 15:31
	f.fill(f.clk, 10) // [15:45, 16:00)
	f.clk.Advance(time.Minute)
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
	if !strings.Contains(string(notes[0]), `"ratio":50`) {
		t.Errorf("notification %s", notes[0])
	}
	f.noSupi(t, note)
}

// TestAbnormalNoAreaRefusal: ping-pong without networkArea is a valid
// Rel-18 request ("should be provided") that this NWDAF cannot serve (no whole-network ping-pong).
// Subscription: refused per event, failEventReports OTHER. AnalyticsInfo: refused at request level,
// MANDATORY_QUERY_PARAM_INCORRECT on the mandatory event-filter, with the capability reason. Never
// MANDATORY_IE_MISSING or UNAVAILABLE_DATA, never widened.
func TestAbnormalNoAreaRefusal(t *testing.T) {
	collection := evRoot + subscriptionsTemplate
	ping := `{"event": "ABNORMAL_BEHAVIOUR", "notificationMethod": "PERIODIC", "repetitionPeriod": 1800, ` +
		`"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}]`
	withArea := ping + `, "networkArea": {"tais": [` + abTai + `]}}`
	post := func(t *testing.T, events string) (int, []byte) {
		t.Helper()
		f := abnormalEngine(t)
		body := `{"eventSubscriptions": [` + events + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "na1", "supportedFeatures": "10"}`
		w := f.serve(t, http.MethodPost, collection, body)
		in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("response does not conform: %v\n%s", err, w.Body)
		}
		return w.Code, w.Body.Bytes()
	}
	t.Run("subscription: per-event OTHER", func(t *testing.T) {
		code, body := post(t, withArea+`, `+ping+`}`)
		var resp gen.NnwdafEventsSubscription
		if err := json.Unmarshal(body, &resp); err != nil || code != http.StatusCreated || resp.FailEventReports == nil ||
			len(*resp.FailEventReports) != 1 || (*resp.FailEventReports)[0].FailureCode != gen.NwdafFailureCodeOTHER ||
			(*resp.FailEventReports)[0].Event != gen.NwdafEventABNORMALBEHAVIOUR {
			t.Fatalf("%d %s", code, body)
		}
	})
	t.Run("subscription: the only event: 400 UNSPECIFIED_MSG_FAILURE", func(t *testing.T) {
		code, body := post(t, ping+`}`)
		if cause, _ := invalidParams(t, body); code != http.StatusBadRequest || cause != problem.UnspecifiedMsgFailure {
			t.Fatalf("%d %s", code, body)
		}
	})
	t.Run("AnalyticsInfo: request-level refusal", func(t *testing.T) {
		f := abnormalEngine(t)
		period := `{"startTs": "` + p3t0.Format(time.RFC3339) + `", "endTs": "` + p3t0.Add(30*time.Minute).Format(time.RFC3339) + `"}`
		target := aiRoot + analyticsTemplate + analyticsQuery("event-id", "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20", "tgt-ue", anyUeTarget,
			"event-filter", `{"excepIds": ["PING_PONG_ACROSS_CELLS"]}`, "ana-req", period)
		w := f.serve(t, http.MethodGet, target, "")
		in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("response does not conform: %v\n%s", err, w.Body)
		}
		cause, params := invalidParams(t, w.Body.Bytes())
		if w.Code != http.StatusBadRequest || cause != problem.MandatoryQueryParamIncorrect || !params["event-filter/networkArea"] ||
			!strings.Contains(w.Body.String(), "capability restriction") {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	})
}
