// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Feature negotiation of ABNORMAL_BEHAVIOUR. The feature
// AbnormalBehaviour is number 5 of Nnwdaf_EventsSubscription (TS 29.520 V18.15.0 Table 5.1.8-1) and
// number 6 of Nnwdaf_AnalyticsInfo (Table 5.2.8-1); it is negotiated separately per API and per
// resource or request (TS 29.500 V18.10.0 clause 6.6.2), and the event is served only where it is
// supported (TS 29.520 clauses 4.2.2.2.2 and 4.3.2.2.2: "if the feature "AbnormalBehaviour" is
// supported and the event is "ABNORMAL_BEHAVIOUR""). Where it is not, the event is answered as one
// this NWDAF does not provide. The other features keep their earlier behaviour; EnAbnormalBehaviour
// is never supported.

package contract

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

// abPing is a valid PING_PONG_ACROSS_CELLS subscription event for abTai.
const abPing = `{"event": "ABNORMAL_BEHAVIOUR", "notificationMethod": "PERIODIC", "repetitionPeriod": 1800, ` +
	`"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}], "networkArea": {"tais": [` + abTai + `]}}`

// featureBody is a subscription of events with supportedFeatures (omitted when feats is "-").
func featureBody(feats string, events ...string) string {
	b := `{"eventSubscriptions": [` + strings.Join(events, ", ") + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "fb1"`
	if feats != "-" {
		b += `, "supportedFeatures": "` + feats + `"`
	}
	return b + `}`
}

func TestAbnormalFeatureSubscription(t *testing.T) {
	collection := evRoot + subscriptionsTemplate
	const id = "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e70"
	target := evRoot + "/subscriptions/" + id
	for name, feats := range map[string]string{
		"no supportedFeatures":             "-",
		"supportedFeatures without bit 5":  "25c0",
		"the AnalyticsInfo number (bit 6)": "20",
	} {
		t.Run("refused: "+name, func(t *testing.T) {
			f := runningAbnormal(t)
			assertRefused(t, sendChecked(t, f, http.MethodPost, collection, featureBody(feats, abPing)))
			if w := f.serve(t, http.MethodDelete, target, ""); w.Code != http.StatusNotFound {
				t.Fatalf("a resource exists after the refusal: DELETE %d", w.Code)
			}
		})
	}
	for feats, want := range map[string]string{"10": "10", "ffffffff": "25d0"} {
		t.Run("served with "+feats, func(t *testing.T) {
			f := runningAbnormal(t)
			r := sendChecked(t, f, http.MethodPost, collection, featureBody(feats, abPing))
			var resp gen.NnwdafEventsSubscription
			if err := json.Unmarshal(r.body, &resp); err != nil || r.code != http.StatusCreated {
				t.Fatalf("%d %v %s", r.code, err, r.body)
			}
			if resp.SupportedFeatures == nil || *resp.SupportedFeatures != want || resp.FailEventReports != nil {
				t.Errorf("supportedFeatures %v, failEventReports %v; want %s and none", resp.SupportedFeatures, resp.FailEventReports, want)
			}
		})
	}
	t.Run("an update that drops the feature: 400, the subscription is kept", func(t *testing.T) {
		f := runningAbnormal(t)
		if r := sendChecked(t, f, http.MethodPost, collection, featureBody("10", abPing)); r.code != http.StatusCreated {
			t.Fatal(r.code)
		}
		assertRefused(t, sendChecked(t, f, http.MethodPut, target, featureBody("-", abPing)))
		if r := sendChecked(t, f, http.MethodPut, target, featureBody("10", abPing)); r.code != http.StatusOK {
			t.Fatalf("an update keeping the feature: %d %s", r.code, r.body)
		}
		if w := f.serve(t, http.MethodDelete, target, ""); w.Code != http.StatusNoContent {
			t.Fatalf("the subscription was not kept: %d", w.Code)
		}
	})
	t.Run("not configured: the feature is not negotiated", func(t *testing.T) {
		f := newNFLoadFixture(t)
		body := featureBody("10", `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "tgtUe": {"anyUe": true}}`)
		r := sendChecked(t, f, http.MethodPost, collection, body)
		var resp gen.NnwdafEventsSubscription
		if err := json.Unmarshal(r.body, &resp); err != nil || r.code != http.StatusCreated ||
			resp.SupportedFeatures == nil || *resp.SupportedFeatures != "0" {
			t.Fatalf("%d %v %s: want 201 with supportedFeatures 0", r.code, err, r.body)
		}
	})
}

func TestAbnormalFeatureAnalyticsInfo(t *testing.T) {
	period := `{"startTs": "` + p3t0.Format(time.RFC3339) + `", "endTs": "` + p3t0.Add(30*time.Minute).Format(time.RFC3339) + `"}`
	filter := `{"excepIds": ["PING_PONG_ACROSS_CELLS"], "networkArea": {"tais": [` + abTai + `]}}`
	for _, tc := range []struct {
		name, feats string // feats "-": no supported-features
		status      int
		suppFeat    string
	}{
		{"no supported-features", "-", 400, ""},
		{"the EventsSubscription number (bit 5)", "10", 400, ""},
		{"bit 6", "20", 200, "20"},
		{"everything offered", "ffffffff", 200, "13a4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := abnormalEngine(t)
			kv := []string{
				producer.ParamEventID, "ABNORMAL_BEHAVIOUR", producer.ParamTgtUe, `{"anyUe": true}`,
				producer.ParamEventFilter, filter, producer.ParamAnaReq, period,
			}
			if tc.feats != "-" {
				kv = append(kv, producer.ParamSupportedFeatures, tc.feats)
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
			if tc.status != http.StatusOK {
				cause, params := invalidParams(t, w.Body.Bytes())
				if cause != problem.MandatoryQueryParamIncorrect || len(params) != 1 || !params[producer.ParamEventID] {
					t.Errorf("cause %q params %v: want %s on event-id", cause, params, problem.MandatoryQueryParamIncorrect)
				}
				return
			}
			var data gen.AnalyticsData
			if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil || data.SuppFeat == nil || *data.SuppFeat != tc.suppFeat {
				t.Errorf("suppFeat %v (%v), want %s", data.SuppFeat, err, tc.suppFeat)
			}
		})
	}
}
