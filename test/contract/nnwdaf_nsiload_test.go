// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// NSI_LOAD_LEVEL: the AnalyticsInfo answers and the subscription and its notification against
// TS 29.520 Rel-18. The slice is named by nsiIdInfos (with an S-NSSAI) or anySlice; snssais,
// snssaia and nsiIds are refused; only the subsets NUM_OF_PDU_SESS_ESTBL and
// EXCEED_LOAD_LEVEL_THR_IND are served. Every refused attribute is answered 400 naming it, never
// ignored.

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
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
	nsiEvent = "NSI_LOAD_LEVEL"
	// invalidParams entries of the refused AnalyticsInfo requests.
	efParam     = "event-filter"
	efSubsetArg = efParam + "/listOfAnaSubsets/0"
)

// nsiFixture serves NSI_LOAD_LEVEL (and SLICE_LOAD_LEVEL, on the same samples) over sliceSamples.
func nsiFixture(t *testing.T) sliceFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0)
	src := sliceSamples{now: p3t0}
	ids := 0
	engines := analytics.NewSet(sliceload.NewEngine(src), sliceload.NewNsiEngine(src))
	sent := &capture{arrived: make(chan struct{}, 16)}
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: sent, Clock: clk,
		NewID: func() string {
			ids++
			return fmt.Sprintf("7b2e1d4f-0a3c-4e8b-9d6f-%012d", ids)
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
	return sliceFixture{e: e, clk: clk, mgr: mgr, sent: sent}
}

// nsiWant is one expected NsiLoadLevelInfo; pduSess nil: numOfPduSess absent.
type nsiWant struct {
	level   int
	pduSess *[2]float64 // number, variance
	exceed  *bool
}

func checkNsiInfos(t *testing.T, infos []gen.NsiLoadLevelInfo, want map[string]nsiWant) {
	t.Helper()
	if len(infos) != len(want) {
		t.Fatalf("%d nsiLoadLevelInfos, want %d: %+v", len(infos), len(want), infos)
	}
	for _, in := range infos {
		w, ok := want[sliceload.Key(in.Snssai)]
		if !ok {
			t.Errorf("unexpected slice %s", sliceload.Key(in.Snssai))
			continue
		}
		if in.LoadLevelInformation != w.level || in.NsiId != nil || in.NumOfUes != nil || in.ResUsage != nil {
			t.Errorf("%s: %+v, want level %d and no nsiId, numOfUes or resUsage", sliceload.Key(in.Snssai), in, w.level)
		}
		switch {
		case w.pduSess == nil && in.NumOfPduSess != nil:
			t.Errorf("%s: numOfPduSess %+v without the subset", sliceload.Key(in.Snssai), *in.NumOfPduSess)
		case w.pduSess != nil && (in.NumOfPduSess == nil ||
			math.Abs(float64(in.NumOfPduSess.Number)-w.pduSess[0]) > 1e-4 || math.Abs(float64(in.NumOfPduSess.Variance)-w.pduSess[1]) > 1e-4):
			t.Errorf("%s: numOfPduSess %+v, want %v", sliceload.Key(in.Snssai), in.NumOfPduSess, *w.pduSess)
		}
		if (w.exceed == nil) != (in.ExceedLoadLevelThrInd == nil) || (w.exceed != nil && *w.exceed != *in.ExceedLoadLevelThrInd) {
			t.Errorf("%s: exceedLoadLevelThrInd %v, want %v", sliceload.Key(in.Snssai), in.ExceedLoadLevelThrInd, w.exceed)
		}
	}
}

// TestNsiLoadAnalyticsConformsToTS29520: GET /analytics for NSI_LOAD_LEVEL. Served: nsiIdInfos
// (S-NSSAI), anySlice, listOfAnaSubsets NUM_OF_PDU_SESS_ESTBL. No slice identification: 400
// MANDATORY_QUERY_PARAM_MISSING / _INCORRECT. Refused with 400
// OPTIONAL_QUERY_PARAM_INCORRECT naming the attribute: snssais, snssaia,
// nsiIds, an nsiIdInfos entry without snssai, the other subsets, EXCEED_LOAD_LEVEL_THR_IND (no
// threshold in an EventFilter) and other filters.
func TestNsiLoadAnalyticsConformsToTS29520(t *testing.T) {
	f := &nfLoadFixture{e: nsiFixture(t).e}
	pdu := [2]float64{5, 2.0 / 3}
	const sliceA = `{"snssai": {"sst": 1, "sd": "010203"}}`
	bad := problem.MandatoryQueryParamIncorrect // the event-filter is mandatory for NSI_LOAD_LEVEL
	// The slice selector is mandatory (TS 29.520 EventFilter NOTE 1): without an event-filter the
	// conditional-but-required query parameter is missing; one naming no slice is incorrect
	// (TS 29.500 Table 5.2.7.2-1).
	selectorCause := map[string]string{
		"nsi: no event-filter":      problem.MandatoryQueryParamMissing,
		"nsi: empty event-filter":   problem.MandatoryQueryParamIncorrect,
		"nsi: anySlice false alone": problem.MandatoryQueryParamIncorrect,
	}
	for _, tc := range []struct {
		name   string
		filter string // "" for none
		status int
		param  string // the invalidParams entry of a 400
		want   map[string]nsiWant
	}{
		{"nsiIdInfos", `{"nsiIdInfos": [` + sliceA + `]}`, 200, "", map[string]nsiWant{sliceKeyA: {level: 50}}},
		{"anySlice", `{"anySlice": true}`, 200, "", map[string]nsiWant{sliceKeyA: {level: 50}, "2": {level: 25}}},
		{
			"NUM_OF_PDU_SESS_ESTBL", `{"nsiIdInfos": [` + sliceA + `], "listOfAnaSubsets": ["NUM_OF_PDU_SESS_ESTBL"]}`, 200, "",
			map[string]nsiWant{sliceKeyA: {level: 50, pduSess: &pdu}},
		},
		{"a slice not configured: 204", `{"nsiIdInfos": [{"snssai": {"sst": 3}}]}`, 204, "", nil},
		{"nsi: no event-filter", "", 400, efParam, nil},
		{"nsi: empty event-filter", `{}`, 400, efParam, nil},
		{"nsi: anySlice false alone", `{"anySlice": false}`, 400, efParam, nil},
		{"snssais", `{"snssais": [{"sst": 1, "sd": "010203"}]}`, 400, "event-filter/snssais", nil},
		{"snssaia", `{"anySlice": true, "snssaia": [{"sst": 1, "sd": "010203"}]}`, 400, "event-filter/snssaia", nil},
		{"nsiIds", `{"nsiIdInfos": [{"snssai": {"sst": 1, "sd": "010203"}, "nsiIds": ["nsi-1"]}]}`, 400, "event-filter/nsiIdInfos/0/nsiIds", nil},
		{"nsiIdInfos without snssai", `{"nsiIdInfos": [{}]}`, 400, "event-filter/nsiIdInfos/0/snssai", nil},
		{"NUM_OF_UE_REG", `{"anySlice": true, "listOfAnaSubsets": ["NUM_OF_UE_REG"]}`, 400, efSubsetArg, nil},
		{"RES_USAGE", `{"anySlice": true, "listOfAnaSubsets": ["RES_USAGE"]}`, 400, efSubsetArg, nil},
		{
			"EXCEED_LOAD_LEVEL_THR_IND without a threshold", `{"anySlice": true, "listOfAnaSubsets": ["EXCEED_LOAD_LEVEL_THR_IND"]}`,
			400, efSubsetArg, nil,
		},
		{"nfTypes", `{"anySlice": true, "nfTypes": ["SMF"]}`, 400, "event-filter/nfTypes", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := []string{"event-id", nsiEvent}
			if tc.filter != "" {
				kv = append(kv, efParam, tc.filter)
			}
			target := aiRoot + analyticsTemplate + analyticsQuery(kv...)
			w := f.serve(t, http.MethodGet, target, "")
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			if tc.param != "" {
				want := bad
				if c, ok := selectorCause[tc.name]; ok {
					want = c
				}
				cause, params := invalidParams(t, w.Body.Bytes())
				if cause != want || !params[tc.param] || len(params) != 1 {
					t.Errorf("cause %q, invalidParams %v; want %s naming only %s", cause, params, want, tc.param)
				}
			}
			if tc.want != nil {
				var d gen.AnalyticsData
				if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil || d.NsiLoadLevelInfos == nil {
					t.Fatalf("%v %s", err, w.Body)
				}
				checkNsiInfos(t, *d.NsiLoadLevelInfos, tc.want)
			}
		})
	}
}

// TestNsiLoadSubscriptionConformsToTS29520: a THRESHOLD subscription on nsiLevelThrds with both
// subsets is created (201) and notified with nsiLoadLevelInfos for the slice that reached the
// threshold, with numOfPduSess and exceedLoadLevelThrInd; a PERIODIC one is created too. Each
// refused request is answered 400 with the cause and the one invalidParams entry naming it.
func TestNsiLoadSubscriptionConformsToTS29520(t *testing.T) {
	sf := nsiFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	go sf.mgr.Run(ctx)
	t.Cleanup(func() { cancel(); <-sf.mgr.Done() })
	f := &nfLoadFixture{e: sf.e}
	collection := evRoot + subscriptionsTemplate
	sub := func(event string) string {
		return `{"eventSubscriptions": [` + event + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "nsi"}`
	}
	post := func(t *testing.T, body string) []byte {
		t.Helper()
		w := f.serve(t, http.MethodPost, collection, body)
		in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("%d does not conform: %v\n%s", w.Code, err, w.Body)
		}
		if w.Code != http.StatusCreated && w.Code != http.StatusBadRequest {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
		return append([]byte{byte('0' + w.Code/100)}, w.Body.Bytes()...)
	}

	created := post(t, sub(`{"event": "NSI_LOAD_LEVEL", "nsiIdInfos": [{"snssai": {"sst": 1, "sd": "010203"}}], "nsiLevelThrds": [40],`+
		` "listOfAnaSubsets": ["NUM_OF_PDU_SESS_ESTBL", "EXCEED_LOAD_LEVEL_THR_IND"]}`))
	if created[0] != '2' {
		t.Fatalf("threshold subscription: %s", created[1:])
	}
	if _, ok := sf.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	sf.clk.Advance(30 * time.Second)
	select {
	case <-sf.sent.arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no threshold notification")
	}
	sf.sent.mu.Lock()
	note := sf.sent.bodies[0]
	sf.sent.mu.Unlock()
	var notes []json.RawMessage
	if err := json.Unmarshal(note, &notes); err != nil || len(notes) != 1 {
		t.Fatalf("notification %s: %v", note, err)
	}
	if err := validate(schemaFor(t, evts, sNnwdafNotification), notes[0]); err != nil {
		t.Errorf("notification is not a valid %s: %v\n%s", sNnwdafNotification, err, notes[0])
	}
	var n gen.NnwdafEventsSubscriptionNotification
	if err := json.Unmarshal(notes[0], &n); err != nil || n.EventNotifications == nil || len(*n.EventNotifications) != 1 ||
		(*n.EventNotifications)[0].NsiLoadLevelInfos == nil {
		t.Fatalf("notification %s: %v", notes[0], err)
	}
	yes, pdu := true, [2]float64{5, 2.0 / 3}
	checkNsiInfos(t, *(*n.EventNotifications)[0].NsiLoadLevelInfos, map[string]nsiWant{sliceKeyA: {level: 50, pduSess: &pdu, exceed: &yes}})

	if c := post(t, sub(`{"event": "NSI_LOAD_LEVEL", "anySlice": true, "notificationMethod": "PERIODIC", "repetitionPeriod": 60,`+
		` "listOfAnaSubsets": ["NUM_OF_PDU_SESS_ESTBL"]}`)); c[0] != '2' {
		t.Errorf("periodic subscription: %s", c[1:])
	}

	const a = "/eventSubscriptions/0"
	slice := `"nsiIdInfos": [{"snssai": {"sst": 1, "sd": "010203"}}]`
	for _, tc := range []struct {
		name, event, cause, param string
	}{
		{"snssaia", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "nsiLevelThrds": [40], "snssaia": [{"sst": 1}]}`, problem.OptionalIEIncorrect, a + "/snssaia"},
		{"snssais", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "nsiLevelThrds": [40], "snssais": [{"sst": 1}]}`, problem.OptionalIEIncorrect, a + "/snssais"},
		{"loadLevelThreshold", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "nsiLevelThrds": [40], "loadLevelThreshold": 40}`, problem.OptionalIEIncorrect, a + "/loadLevelThreshold"},
		{
			"nsiIds", `{"event": "NSI_LOAD_LEVEL", "nsiIdInfos": [{"snssai": {"sst": 1}, "nsiIds": ["nsi-1"]}], "nsiLevelThrds": [40]}`,
			problem.MandatoryIEIncorrect, a + "/nsiIdInfos/0/nsiIds", // nsiIdInfos is mandatory (clause 4.2.2.2.2)
		},
		{"no slice", `{"event": "NSI_LOAD_LEVEL", "nsiLevelThrds": [40]}`, problem.MandatoryIEMissing, a + "/nsiIdInfos"},
		{"no threshold", `{"event": "NSI_LOAD_LEVEL", ` + slice + `}`, problem.MandatoryIEMissing, a + "/nsiLevelThrds"},
		{"two thresholds", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "nsiLevelThrds": [40, 60]}`, problem.MandatoryIEIncorrect, a + "/nsiLevelThrds"},
		{"threshold above 100", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "nsiLevelThrds": [101]}`, problem.MandatoryIEIncorrect, a + "/nsiLevelThrds/0"},
		{
			"threshold in a periodic subscription", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "nsiLevelThrds": [40]}`,
			problem.OptionalIEIncorrect, a + "/nsiLevelThrds",
		},
		{
			"EXCEED_LOAD_LEVEL_THR_IND in a periodic subscription",
			`{"event": "NSI_LOAD_LEVEL", ` + slice + `, "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "listOfAnaSubsets": ["EXCEED_LOAD_LEVEL_THR_IND"]}`,
			problem.OptionalIEIncorrect, a + "/listOfAnaSubsets/0",
		},
		{
			"NUM_OF_UE_REG", `{"event": "NSI_LOAD_LEVEL", ` + slice + `, "nsiLevelThrds": [40], "listOfAnaSubsets": ["NUM_OF_UE_REG"]}`,
			problem.OptionalIEIncorrect, a + "/listOfAnaSubsets/0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := post(t, sub(tc.event))
			if got[0] != '4' {
				t.Fatalf("accepted: %s", got[1:])
			}
			cause, params := invalidParams(t, got[1:])
			if cause != tc.cause || !params[tc.param] || len(params) != 1 {
				t.Errorf("cause %q, invalidParams %v; want %s naming only %s", cause, params, tc.cause, tc.param)
			}
		})
	}
}
