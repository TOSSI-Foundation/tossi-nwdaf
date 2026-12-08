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
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

// fixedTally: 20 evaluated predictions, 17 correct.
type fixedTally struct{}

func (fixedTally) Tally([]analytics.ModelRef, time.Time, time.Time) (int, int) { return 20, 17 }

// TestAnalyticsAccuracyConformsToTS29520: with the AnalyticsAccuracy feature (36 in
// Nnwdaf_AnalyticsInfo, 47 in Nnwdaf_EventsSubscription), accuReq is answered with accuInfo in
// AnalyticsData and in the EventNotification, both valid against the Rel-18 YAMLs; without the
// feature accuReq is refused.
func TestAnalyticsAccuracyConformsToTS29520(t *testing.T) {
	f, now := predictFixtureWith(t, fixedTally{})
	anaReq := fmt.Sprintf(`{"startTs": %q, "endTs": %q}`, now.Add(time.Hour).Format(time.RFC3339), now.Add(2*time.Hour).Format(time.RFC3339))
	get := func(feat string) (int, []byte) {
		t.Helper()
		kv := []string{producer.ParamEventID, "NF_LOAD", producer.ParamTgtUe, anyUeTarget, "ana-req", anaReq, efParam, `{"accuReq": {"minNum": 10}}`}
		if feat != "" {
			kv = append(kv, "supported-features", feat)
		}
		target := aiRoot + analyticsTemplate + analyticsQuery(kv...)
		w := f.serve(t, http.MethodGet, target, "")
		in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("response does not conform: %v\n%s", err, w.Body)
		}
		return w.Code, w.Body.Bytes()
	}
	t.Run("AnalyticsInfo", func(t *testing.T) {
		code, body := get(features.Of(36).String())
		var d gen.AnalyticsData
		if err := json.Unmarshal(body, &d); err != nil || code != http.StatusOK || d.AccuInfo == nil ||
			d.AccuInfo.AccuracyVal != 85 || *d.AccuInfo.AccuSampleNbr != 20 {
			t.Fatalf("%d %v %s", code, err, body)
		}
		if code, body := get(""); code != http.StatusBadRequest {
			t.Errorf("accuReq without the feature: %d %s", code, body)
		}
		// Feature 47 is EventsSubscription's number; in AnalyticsInfo it is another feature.
		if code, body := get(features.Of(47).String()); code != http.StatusBadRequest {
			t.Errorf("accuReq with feature 47 of AnalyticsInfo: %d %s", code, body)
		}
	})
	t.Run("EventsSubscription", func(t *testing.T) {
		body := `{"eventSubscriptions": [{"event": "NF_LOAD", "tgtUe": {"anyUe": true}, "notificationMethod": "PERIODIC", "repetitionPeriod": 60,
			"extraReportReq": {"offsetPeriod": 3600}, "accuReq": {"accuDevThr": 80, "minNum": 10}}],
			"notificationURI": "` + notifyTo + `", "supportedFeatures": "` + features.Of(analytics.FeatureAnalyticsAccuracy).String() + `"}`
		w := f.serve(t, http.MethodPost, evRoot+subscriptionsTemplate, body)
		in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, evRoot+subscriptionsTemplate, body, "application/json")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil || w.Code != http.StatusCreated {
			t.Fatalf("create %d: %v\n%s", w.Code, err, w.Body)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go f.mgr.Run(ctx)
		t.Cleanup(func() { cancel(); <-f.mgr.Done() })
		if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
			t.Fatal("the scheduler is not waiting")
		}
		for i := 0; i < 2; i++ { // 2 × 30 s = the 60 s period
			f.clk.Advance(30 * time.Second)
			time.Sleep(20 * time.Millisecond)
		}
		select {
		case <-f.sent.arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("no notification")
		}
		f.sent.mu.Lock()
		note := f.sent.bodies[len(f.sent.bodies)-1]
		f.sent.mu.Unlock()
		var notes []json.RawMessage
		if err := json.Unmarshal(note, &notes); err != nil || len(notes) != 1 {
			t.Fatalf("notification %s: %v", note, err)
		}
		if err := validate(schemaFor(t, evts, sNnwdafNotification), notes[0]); err != nil {
			t.Errorf("notification is not a valid %s: %v\n%s", sNnwdafNotification, err, notes[0])
		}
		var n gen.NnwdafEventsSubscriptionNotification
		if err := json.Unmarshal(notes[0], &n); err != nil || n.EventNotifications == nil {
			t.Fatalf("%s: %v", notes[0], err)
		}
		en := (*n.EventNotifications)[0]
		if en.AccuInfo == nil || en.AccuInfo.AccuracyVal != 85 || en.AccuInfo.AnaAccuInd == nil ||
			*en.AccuInfo.AnaAccuInd != gen.MEET || en.NfLoadLevelInfos == nil {
			t.Errorf("event notification %s", notes[0])
		}
	})
}
