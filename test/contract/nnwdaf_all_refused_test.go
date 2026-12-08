// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// A valid Nnwdaf_EventsSubscription request in which no requested event can be accepted: 400 Bad
// Request with cause UNSPECIFIED_MSG_FAILURE. The event values are
// valid, so MANDATORY_IE_INCORRECT does not apply, and neither TS 29.520 V18.15.0 Table 5.1.7.3-1
// nor TS 29.500 V18.10.0 Table 5.2.7.2-1 has a more specific cause (NOTE 2). No subscription is
// created and no Location is given (TS 23.288 V18.13.0 clause 7.2.2: "When the subscription is not
// accepted, an error response"). Partial acceptance is unchanged: 201 with failEventReports.

package contract

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

// refusalAnswer is one response of the refusal tests.
type refusalAnswer struct {
	code   int
	header http.Header
	body   []byte
}

// sendChecked serves a subscription request and checks the response against the Rel-18 YAML.
func sendChecked(t *testing.T, f *nfLoadFixture, method, target, b string) refusalAnswer {
	t.Helper()
	w := f.serve(t, method, target, b)
	tmpl := subscriptionsTemplate
	if method == http.MethodPut {
		tmpl = subscriptionTemplate
	}
	in := yamlInput(t, spec.NnwdafEvents, tmpl, method, target, jsonCT, b)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("response does not conform: %v\n%s", err, w.Body)
	}
	return refusalAnswer{w.Code, w.Header(), w.Body.Bytes()}
}

// assertRefused: a valid request no event of which is accepted is answered 400
// UNSPECIFIED_MSG_FAILURE (TS 29.500 V18.10.0 Table 5.2.7.2-1 NOTE 2: no more specific application
// error applies; the event values are not incorrect), with no Location.
func assertRefused(t *testing.T, r refusalAnswer) {
	t.Helper()
	var pd gen.ProblemDetails
	if err := json.Unmarshal(r.body, &pd); err != nil || r.code != http.StatusBadRequest {
		t.Fatalf("%d %v %s", r.code, err, r.body)
	}
	if pd.Cause == nil || *pd.Cause != problem.UnspecifiedMsgFailure || r.header.Get("Location") != "" {
		t.Fatalf("cause %v, Location %q, want %s and none: %s", pd.Cause, r.header.Get("Location"), problem.UnspecifiedMsgFailure, r.body)
	}
}

// ueMobilityEvent is a valid Rel-18 event this NWDAF does not provide.
const ueMobilityEvent = `{"event": "UE_MOBILITY"}`

// runningAbnormal is the abnormal fixture with its subscription manager running (so that an unknown
// subscription is answered 404).
func runningAbnormal(t *testing.T) *nfLoadFixture {
	t.Helper()
	f := &abnormalEngine(t).nfLoadFixture
	go f.mgr.Run(t.Context())
	t.Cleanup(func() { <-f.mgr.Done() })
	waitReady(t, f)
	return f
}

// waitReady waits until the manager has loaded the stored subscriptions: until then an unknown
// ID is answered 503 (the service's intended behaviour), afterwards 404. The probe ID is never
// issued, so the probe changes nothing.
func waitReady(t *testing.T, f *nfLoadFixture) {
	t.Helper()
	const probe = evRoot + "/subscriptions/6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5eff"
	deadline := time.Now().Add(5 * time.Second)
	for {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, probe, nil)
		w := httptest.NewRecorder()
		f.e.ServeHTTP(w, req)
		switch {
		case w.Code == http.StatusNotFound:
			return
		case w.Code != http.StatusServiceUnavailable:
			t.Fatalf("readiness probe: %d", w.Code)
		case time.Now().After(deadline):
			t.Fatal("the stored subscriptions were not loaded within 5 s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func subscriptionBody(events ...string) string {
	return `{"eventSubscriptions": [` + strings.Join(events, ", ") + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "ar1", "supportedFeatures": "10"}`
}

func TestAllEventsRefused(t *testing.T) {
	collection := evRoot + subscriptionsTemplate
	const abnormalID = "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e70" // the one ID the abnormal fixture issues
	target := evRoot + "/subscriptions/" + abnormalID
	ping := `{"event": "ABNORMAL_BEHAVIOUR", "notificationMethod": "PERIODIC", "repetitionPeriod": 1800, ` +
		`"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}]}`
	withArea := strings.TrimSuffix(ping, "}") + `, "networkArea": {"tais": [` + abTai + `]}}`
	for name, events := range map[string][]string{
		"ping-pong without area": {ping},
		"an event not provided":  {ueMobilityEvent},
		"two refusals":           {ping, ueMobilityEvent},
	} {
		t.Run(name, func(t *testing.T) {
			f := runningAbnormal(t)
			assertRefused(t, sendChecked(t, f, http.MethodPost, collection, subscriptionBody(events...)))
			// No subscription resource exists.
			if w := f.serve(t, http.MethodDelete, target, ""); w.Code != http.StatusNotFound {
				t.Fatalf("a resource exists after the refusal: DELETE %d", w.Code)
			}
		})
	}
	t.Run("partial acceptance unchanged: 201 with failEventReports", func(t *testing.T) {
		f := &abnormalEngine(t).nfLoadFixture
		r := sendChecked(t, f, http.MethodPost, collection, subscriptionBody(withArea, ping))
		var resp gen.NnwdafEventsSubscription
		if err := json.Unmarshal(r.body, &resp); err != nil || r.code != http.StatusCreated || resp.FailEventReports == nil ||
			len(*resp.FailEventReports) != 1 || (*resp.FailEventReports)[0].FailureCode != gen.NwdafFailureCodeOTHER {
			t.Fatalf("%d %v %+v", r.code, err, resp.FailEventReports)
		}
	})
	t.Run("update refusing every event: 400, the subscription is kept", func(t *testing.T) {
		f := runningAbnormal(t)
		if r := sendChecked(t, f, http.MethodPost, collection, subscriptionBody(withArea)); r.code != http.StatusCreated {
			t.Fatal(r.code)
		}
		assertRefused(t, sendChecked(t, f, http.MethodPut, target, subscriptionBody(ping)))
		if w := f.serve(t, http.MethodDelete, target, ""); w.Code != http.StatusNoContent {
			t.Fatalf("the subscription was not kept: %d", w.Code)
		}
	})
}
