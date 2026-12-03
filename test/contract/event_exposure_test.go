// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// The southbound Event Exposure requests the NWDAF sends, checked against the
// 3GPP schemas of the operations that receive them. The renewal bodies are captured from the
// consumer as it sends them; the capturing server answers nothing the test relies on.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
)

const (
	corrID          = "1f6a3c52-8d0e-4f39-9a7b-5b2f0c9e4d11"
	nwdafInstanceID = "72874f82-aeb4-5e55-82b9-4707e6c33e61"
)

var eeExpiry = time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)

func amfRequest() gen.AmfCreateEventSubscription {
	return consumer.AmfSubscriptionRequest(consumer.AmfSubscriptionParams{
		Events: []gen.AmfEvent{
			{Type: "REGISTRATION_STATE_REPORT", ImmediateFlag: ptrTo(true)},
			{Type: "CONNECTIVITY_STATE_REPORT", ImmediateFlag: ptrTo(true)},
		},
		AnyUE: true, Trigger: gen.AmfEventTriggerCONTINUOUS, Expiry: eeExpiry,
		NotifyURI:     "http://nwdaf.example.org:29520/nnwdaf-callback/v1/amf-events/" + corrID,
		CorrelationID: corrID, NfID: nwdafInstanceID,
	})
}

func smfRequest() gen.NsmfEventExposure {
	return consumer.SmfSubscriptionRequest(consumer.SmfSubscriptionParams{
		Events: []gen.SmfEvent{gen.SmfEventPDUSESEST, gen.SmfEventPDUSESREL, gen.SmfEventUEIPCH, gen.SmfEventUPFINFO},
		AnyUE:  true, ImmediateReport: true, Expiry: eeExpiry,
		NotifyURI: "http://nwdaf.example.org:29520/nnwdaf-callback/v1/smf-events/" + corrID,
		NotifID:   corrID, NfID: nwdafInstanceID,
	})
}

func ptrTo[T any](v T) *T { return &v }

func mustValid(t *testing.T, file, schema string, v any) {
	t.Helper()
	doc, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := validate(schemaFor(t, file, schema), doc); err != nil {
		t.Errorf("%s is not a valid %s: %v\n%s", schema, schema, err, doc)
	}
}

// TestEventExposureSubscribeRequests: the create bodies of TS 29.518 §6.2.3.2.3.1 and
// TS 29.508 §5.2.2.2.3.1.
func TestEventExposureSubscribeRequests(t *testing.T) {
	// TS 29.500 §6.6.2: the consumer's supported features, in the request creating the resource.
	amf := amfRequest()
	mustValid(t, namf, "AmfCreateEventSubscription", amf)
	if amf.SupportedFeatures == nil || *amf.SupportedFeatures != "8" {
		t.Errorf("AMF supportedFeatures %v, want 8 (ES3XX)", amf.SupportedFeatures)
	}
	smf := smfRequest()
	mustValid(t, nsmf, sNsmfEventExposure, smf)
	if smf.SupportedFeatures == nil || *smf.SupportedFeatures != "30024" {
		t.Errorf("SMF supportedFeatures %v, want 30024 (PduSessionStatus, ES3XX, ServiceExperience, DnPerformance)",
			smf.SupportedFeatures)
	}
}

// TestEventExposureRenewRequests: the AMF update (TS 29.518 §6.2.3.3.3.2, a JSON Patch of
// AmfUpdateEventOptionItem) and the SMF replace (TS 29.508 §5.2.2.3.3.2, NsmfEventExposure).
func TestEventExposureRenewRequests(t *testing.T) {
	var mu sync.Mutex
	bodies := map[string][]byte{}
	contentTypes := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
		}
		mu.Lock()
		bodies[r.Method], contentTypes[r.Method] = body, r.Header.Get("Content-Type")
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	c, err := client.New(client.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ee := consumer.NewEventExposure(c)
	// Only the request is under test: the 204 is not a valid answer to either, and how the
	// consumer classifies it is covered by the datacollection tests.
	if _, err := ee.AmfRenew(context.Background(), srv.URL+"/namf-evts/v1/subscriptions/1", eeExpiry); err != nil {
		t.Logf("AMF update answer: %v", err)
	}
	if _, err := ee.SmfRenew(context.Background(), srv.URL+"/nsmf-event-exposure/v1/subscriptions/1", smfRequest()); err != nil {
		t.Logf("SMF replace answer: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if got := contentTypes[http.MethodPatch]; got != "application/json-patch+json" {
		t.Errorf("AMF update Content-Type %q, want application/json-patch+json", got)
	}
	var items []json.RawMessage
	if err := json.Unmarshal(bodies[http.MethodPatch], &items); err != nil || len(items) != 1 {
		t.Fatalf("AMF update body %s: %v", bodies[http.MethodPatch], err)
	}
	if err := validate(schemaFor(t, namf, "AmfUpdateEventOptionItem"), items[0]); err != nil {
		t.Errorf("AMF update item: %v\n%s", err, items[0])
	}
	if err := validate(schemaFor(t, nsmf, sNsmfEventExposure), bodies[http.MethodPut]); err != nil {
		t.Errorf("SMF replace body: %v\n%s", err, bodies[http.MethodPut])
	}
}
