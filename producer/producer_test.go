// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package producer

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

const notifURI = `"notificationURI": "http://consumer.example.org/notify"`

// Expected summaries used by several cases.
const (
	rejectEvent0 = "400 MANDATORY_IE_INCORRECT [/eventSubscriptions/0/event]"
	// A valid event this NWDAF does not provide: UNSPECIFIED_MSG_FAILURE (TS 29.500 V18.10.0
	// Table 5.2.7.2-1 NOTE 2), not a semantically incorrect IE.
	notProvided0    = "400 UNSPECIFIED_MSG_FAILURE [/eventSubscriptions/0/event]"
	rejectAnalytics = "400 MANDATORY_QUERY_PARAM_INCORRECT [event-id]"
	eventIDMissing  = "400 MANDATORY_QUERY_PARAM_MISSING [event-id]"
	anaReqMalformed = "400 INVALID_MSG_FORMAT [ana-req]"
)

func request(t *testing.T, body string) *SubscriptionRequest {
	t.Helper()
	var r SubscriptionRequest
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return &r
}

// summary is "status cause [param ...]" of a ProblemDetails.
func summary(pd *gen.ProblemDetails) string {
	if pd == nil {
		return "<nil>"
	}
	var params []string
	if pd.InvalidParams != nil {
		for _, p := range *pd.InvalidParams {
			params = append(params, p.Param)
		}
	}
	cause := ""
	if pd.Cause != nil {
		cause = *pd.Cause
	}
	return fmt.Sprintf("%d %s %v", *pd.Status, cause, params)
}

func TestCreateSubscriptionValidationAndRejection(t *testing.T) {
	p := New(analytics.None{})
	for _, tc := range []struct{ name, body, want string }{
		{
			"valid, event not supported",
			`{"eventSubscriptions": [{"event": "NF_LOAD"}], ` + notifURI + `}`,
			notProvided0,
		},
		{
			"every unsupported event listed",
			`{"eventSubscriptions": [{"event": "NF_LOAD"}, {"event": "UE_MOBILITY"}, {"event": "FUTURE_EVENT"}], ` + notifURI + `}`,
			"400 UNSPECIFIED_MSG_FAILURE [/eventSubscriptions/0/event /eventSubscriptions/1/event /eventSubscriptions/2/event]",
		},
		{
			"eventSubscriptions missing", `{` + notifURI + `}`,
			"400 MANDATORY_IE_MISSING [/eventSubscriptions]",
		},
		{
			"eventSubscriptions null", `{"eventSubscriptions": null, ` + notifURI + `}`,
			"400 MANDATORY_IE_MISSING [/eventSubscriptions]",
		},
		{
			"eventSubscriptions empty", `{"eventSubscriptions": [], ` + notifURI + `}`,
			"400 MANDATORY_IE_INCORRECT [/eventSubscriptions]",
		},
		{
			"event missing", `{"eventSubscriptions": [{"event": "NF_LOAD"}, {"anySlice": true}], ` + notifURI + `}`,
			"400 MANDATORY_IE_MISSING [/eventSubscriptions/1/event]",
		},
		{
			"event empty", `{"eventSubscriptions": [{"event": ""}], ` + notifURI + `}`,
			rejectEvent0,
		},
		{
			"notificationURI missing", `{"eventSubscriptions": [{"event": "NF_LOAD"}]}`,
			"400 MANDATORY_IE_MISSING [/notificationURI]",
		},
		{
			"notificationURI relative", `{"eventSubscriptions": [{"event": "NF_LOAD"}], "notificationURI": "/notify"}`,
			"400 MANDATORY_IE_INCORRECT [/notificationURI]",
		},
		{
			"notificationURI not http", `{"eventSubscriptions": [{"event": "NF_LOAD"}], "notificationURI": "mailto:a@b.c"}`,
			"400 MANDATORY_IE_INCORRECT [/notificationURI]",
		},
		{
			"PERIODIC without repetitionPeriod",
			`{"eventSubscriptions": [{"event": "NF_LOAD", "notificationMethod": "PERIODIC"}], ` + notifURI + `}`,
			"400 MANDATORY_IE_MISSING [/eventSubscriptions/0/repetitionPeriod]",
		},
		{
			"PERIODIC with repetitionPeriod",
			`{"eventSubscriptions": [{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}], ` + notifURI + `}`,
			notProvided0,
		},
		{
			"excepRequs with exptAnaType",
			`{"eventSubscriptions": [{"event": "ABNORMAL_BEHAVIOUR", "excepRequs": [{"excepId": "UNEXPECTED_UE_LOCATION"}], "exptAnaType": "MOBILITY"}], ` + notifURI + `}`,
			"400 INVALID_MSG_FORMAT [/eventSubscriptions/0/excepRequs /eventSubscriptions/0/exptAnaType]",
		},
		{
			"supportedFeatures not hexadecimal",
			`{"eventSubscriptions": [{"event": "NF_LOAD"}], ` + notifURI + `, "supportedFeatures": "xyz"}`,
			"400 INVALID_MSG_FORMAT [/supportedFeatures]",
		},
		{
			"supportedFeatures hexadecimal", `{"eventSubscriptions": [{"event": "NF_LOAD"}], ` + notifURI + `, "supportedFeatures": "1F"}`,
			notProvided0,
		},
		{
			"missing before incorrect", `{"eventSubscriptions": [{"event": ""}]}`,
			"400 MANDATORY_IE_MISSING [/notificationURI]",
		},
		{
			"unknown attributes ignored",
			`{"eventSubscriptions": [{"event": "NF_LOAD", "futureAttr": 1}], ` + notifURI + `, "futureTop": {"a": 1}}`,
			notProvided0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := summary(p.CreateSubscription(request(t, tc.body))); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestUnsupportedEventReason(t *testing.T) {
	pd := New(nil).CreateSubscription(request(t, `{"eventSubscriptions": [{"event": "NF_LOAD"}], `+notifURI+`}`))
	if r := (*pd.InvalidParams)[0].Reason; r == nil || *r != ReasonEventNotSupported {
		t.Errorf("reason %v, want %q", r, ReasonEventNotSupported)
	}
}

func TestUpdateAndDeleteSubscription(t *testing.T) {
	p := New(analytics.None{})
	valid := request(t, `{"eventSubscriptions": [{"event": "NF_LOAD"}], `+notifURI+`}`)
	for _, tc := range []struct{ name, got, want string }{
		{"PUT valid body: no subscription exists", summary(p.UpdateSubscription("abc", valid)), "404 SUBSCRIPTION_NOT_FOUND []"},
		{
			"PUT invalid body: 400 before the lookup", summary(p.UpdateSubscription("abc", request(t, `{}`))),
			"400 MANDATORY_IE_MISSING [/eventSubscriptions /notificationURI]",
		},
		{"DELETE", summary(p.DeleteSubscription("abc")), "404 SUBSCRIPTION_NOT_FOUND []"},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, tc.got, tc.want)
		}
	}
}

func TestGetAnalytics(t *testing.T) {
	p := New(analytics.None{})
	q := func(kv ...string) string {
		v := url.Values{}
		for i := 0; i < len(kv); i += 2 {
			v.Add(kv[i], kv[i+1])
		}
		return v.Encode()
	}
	for _, tc := range []struct{ name, query, want string }{
		{"valid, analytics not supported", q("event-id", "NF_LOAD"), rejectAnalytics},
		{"unknown future event-id", q("event-id", "FUTURE_ANALYTICS"), rejectAnalytics},
		{
			"all parameters valid",
			q("event-id", "NF_LOAD", "ana-req", `{"startTs":"2026-10-19T00:00:00Z","endTs":"2026-10-19T01:00:00Z"}`,
				"event-filter", `{"nfTypes":["AMF"]}`, "tgt-ue", `{"anyUe":true}`, "supported-features", "0a"),
			rejectAnalytics,
		},
		{"event-id missing", q("ana-req", `{}`), eventIDMissing},
		{"no query", "", eventIDMissing},
		{"event-id empty", q("event-id", ""), rejectAnalytics},
		{"event-id twice", q("event-id", "NF_LOAD", "event-id", "UE_MOBILITY"), rejectAnalytics},
		{"ana-req not JSON", q("event-id", "NF_LOAD", "ana-req", "{startTs"), anaReqMalformed},
		{"event-filter wrong JSON type", q("event-id", "NF_LOAD", "event-filter", `{"nfTypes":"AMF"}`), "400 INVALID_MSG_FORMAT [event-filter]"},
		{"tgt-ue not an object", q("event-id", "NF_LOAD", "tgt-ue", `5`), "400 INVALID_MSG_FORMAT [tgt-ue]"},
		{"two malformed, both listed", q("event-id", "NF_LOAD", "ana-req", "x", "tgt-ue", "y"), "400 INVALID_MSG_FORMAT [ana-req tgt-ue]"},
		{"ana-req twice", q("event-id", "NF_LOAD", "ana-req", "{}", "ana-req", "{}"), anaReqMalformed},
		{
			"supported-features not hexadecimal", q("event-id", "NF_LOAD", "supported-features", "zz"),
			"400 OPTIONAL_QUERY_PARAM_INCORRECT [supported-features]",
		},
		{
			"unknown parameter ignored (TS 29.500 §5.2.9)", q("event-id", "NF_LOAD", "future-param", "1"),
			rejectAnalytics,
		},
		{"missing before format", q("ana-req", "x"), eventIDMissing},
		{"format before event-id", q("event-id", "", "ana-req", "x"), anaReqMalformed},
		{"bad URL encoding", "event-id=%zz", "400 INVALID_MSG_FORMAT []"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := summary(p.GetAnalytics(tc.query)); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestParseAnalyticsQueryDecodesParameters(t *testing.T) {
	v := url.Values{}
	v.Set("event-id", "NF_LOAD")
	v.Set("event-filter", `{"nfTypes":["AMF","SMF"]}`)
	v.Set("tgt-ue", `{"anyUe":true}`)
	v.Set("supported-features", "5")
	q, pd := ParseAnalyticsQuery(v.Encode())
	if pd != nil {
		t.Fatal(summary(pd))
	}
	if q.EventID != "NF_LOAD" || q.EventFilter == nil || q.EventFilter.NfTypes == nil ||
		!slices.Equal(*q.EventFilter.NfTypes, []gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF}) ||
		q.TgtUe == nil || q.TgtUe.AnyUe == nil || !*q.TgtUe.AnyUe ||
		!q.SupportedFeatures.Has(1) || !q.SupportedFeatures.Has(3) || q.SupportedFeatures.Has(2) || q.AnaReq != nil {
		t.Errorf("decoded %+v", q)
	}
}

// supportsAll stands in for a registry with engines: a Producer from New has nothing to
// serve such a request with, so it is answered 500 rather than with a made-up success.
type supportsAll struct{}

func (supportsAll) SupportsEvent(gen.NwdafEvent) bool  { return true }
func (supportsAll) SupportsAnalytics(gen.EventId) bool { return true }

func TestSupportedAnalyticsNotImplemented(t *testing.T) {
	p := New(supportsAll{})
	if got := summary(p.CreateSubscription(request(t, `{"eventSubscriptions": [{"event": "NF_LOAD"}], `+notifURI+`}`))); got != "500 "+problem.SystemFailure+" []" {
		t.Errorf("POST: %s", got)
	}
	if got := summary(p.GetAnalytics("event-id=NF_LOAD")); got != "500 "+problem.SystemFailure+" []" {
		t.Errorf("GET: %s", got)
	}
}
