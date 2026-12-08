// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// A target attribute defined only in one context must be rejected in the other, not accepted and
// ignored. TS 29.520 defines snssais only in EventFilter (Nnwdaf_AnalyticsInfo event-filter), and
// snssaia, loadLevelThreshold and nfLoadLvlThds only in EventSubscription
// (Nnwdaf_EventsSubscription); anySlice, nfTypes, nfInstanceIds and nfSetIds are in both. Each
// case below is checked against the pinned Rel-18 YAMLs.

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

// invalidParams returns the cause and the invalidParams of a ProblemDetails body, by param.
func invalidParams(t *testing.T, body []byte) (string, map[string]bool) {
	t.Helper()
	var pd gen.ProblemDetails
	if err := json.Unmarshal(body, &pd); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	params := map[string]bool{}
	if pd.InvalidParams != nil {
		for _, p := range *pd.InvalidParams {
			params[p.Param] = true
		}
	}
	return deref(pd.Cause), params
}

// TestAnalyticsInfoRejectsSubscriptionOnlyFilters: in a GET /analytics event-filter, the
// EventSubscription-only attributes are refused with 400 naming them; the EventFilter attributes
// are served. The cause is MANDATORY_QUERY_PARAM_INCORRECT where the event-filter is conditionally
// mandatory for the event (LOAD_LEVEL_INFORMATION, TS 29.520 V18.15.0 clause 4.3.2.2.2) and
// OPTIONAL_QUERY_PARAM_INCORRECT where it is optional (NF_LOAD) (TS 29.500 Table 5.2.7.2-1).
func TestAnalyticsInfoRejectsSubscriptionOnlyFilters(t *testing.T) {
	slices := &nfLoadFixture{e: sliceEngine(t).e}
	nf := newNFLoadFixture(t)
	for _, tc := range []struct {
		name   string
		f      *nfLoadFixture
		query  string
		status int
		param  string // the invalidParams entry of a 400
	}{
		{
			"slice: snssaia is EventSubscription only", slices,
			analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"snssaia": [{"sst": 1, "sd": "010203"}]}`),
			http.StatusBadRequest, "event-filter/snssaia",
		},
		{
			"slice: loadLevelThreshold is EventSubscription only", slices,
			analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"loadLevelThreshold": 40}`),
			http.StatusBadRequest, "event-filter/loadLevelThreshold",
		},
		{
			"NF load: nfLoadLvlThds is EventSubscription only", nf,
			analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "event-filter", `{"nfLoadLvlThds": [{"nfLoadLevel": 50}]}`),
			http.StatusBadRequest, "event-filter/nfLoadLvlThds",
		},
		{
			"slice: snssais is served", slices,
			analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"snssais": [{"sst": 1, "sd": "010203"}]}`),
			http.StatusOK, "",
		},
		{
			"slice: anySlice is served", slices,
			analyticsQuery("event-id", "LOAD_LEVEL_INFORMATION", "event-filter", `{"anySlice": true}`),
			http.StatusOK, "",
		},
		{
			"NF load: nfTypes is served", nf,
			analyticsQuery("event-id", "NF_LOAD", "tgt-ue", anyUeTarget, "event-filter", `{"nfTypes": ["AMF", "SMF"]}`),
			http.StatusOK, "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := aiRoot + analyticsTemplate + tc.query
			w := tc.f.serve(t, http.MethodGet, target, "")
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			if tc.param != "" {
				cause, params := invalidParams(t, w.Body.Bytes())
				want := problem.OptionalQueryParamIncorrect
				if tc.f == slices {
					want = problem.MandatoryQueryParamIncorrect
				}
				if cause != want || !params[tc.param] || len(params) != 1 {
					t.Errorf("cause %q, invalidParams %v; want %s naming only %s", cause, params, want, tc.param)
				}
			}
		})
	}
}

// TestSubscriptionRejectsEventFilterOnlyFilters: in a POST /subscriptions, snssais (EventFilter
// only) in a SLICE_LOAD_LEVEL event subscription is refused with 400 OPTIONAL_IE_INCORRECT naming
// it, instead of a subscription for every slice.
func TestSubscriptionRejectsEventFilterOnlyFilters(t *testing.T) {
	f := &nfLoadFixture{e: sliceEngine(t).e}
	create := `{"eventSubscriptions": [{"event": "SLICE_LOAD_LEVEL", "snssais": [{"sst": 1, "sd": "010203"}], "loadLevelThreshold": 40}],` +
		` "notificationURI": "` + notifyTo + `", "notifCorrId": "n6"}`
	collection := evRoot + subscriptionsTemplate
	w := f.serve(t, http.MethodPost, collection, create)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400: %s", w.Code, w.Body)
	}
	in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, create)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("response does not conform: %v\n%s", err, w.Body)
	}
	cause, params := invalidParams(t, w.Body.Bytes())
	if cause != problem.OptionalIEIncorrect || !params["/eventSubscriptions/0/snssais"] || len(params) != 1 {
		t.Errorf("cause %q, invalidParams %v; want %s naming only /eventSubscriptions/0/snssais", cause, params, problem.OptionalIEIncorrect)
	}
}
