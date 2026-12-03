// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package corecompat checks that the NWDAF's wire types and interop rules cope with
// what the TossiCore network functions actually send.
//
// The bodies in test/fixtures/core were produced by test/fixtures/core/generator,
// which serialises the NFs' OpenAPI library v2.2.5 models (the version TossiCore pins) with
// the same encoder the TossiCore NRF, AMF and SMF use. The status codes and headers below
// are the ones those NFs set (file and line references in internal/sbi/interop).
//
// These are fixture and in-process tests. They do not prove interoperation with a running
// TossiCore deployment; the real-NRF and compose suites in test/integration run against TossiCore
// images.
package corecompat

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/hand"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

const (
	nwdafID = "3fa1c2d4-5b6e-4f70-8a91-b2c3d4e5f601"
	amfID   = "8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b"
	nfp     = "NFProfile"
	notif   = "NotificationData"
)

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "fixtures", "core", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestTossiCoreBodiesAgainst3GPP documents which TossiCore bodies conform to the Rel-18
// schemas and why the others do not. The NWDAF must accept all of them anyway.
func TestTossiCoreBodiesAgainst3GPP(t *testing.T) {
	cases := []struct {
		fixture, file, schema string
		conformant            bool
		reason                string // substring of the validation error, for non-conformant bodies
	}{
		{"nrf_register_response.json", spec.NFManagement, nfp, false, `anyOf`},                         // Go field names: no fqdn / nfInstanceId seen
		{"nrf_patch_response.json", spec.NFManagement, nfp, false, `anyOf`},                            // same encoding
		{"nrf_status_notify_registered.json", spec.NFManagement, notif, false, "/completeNfProfile"},   // explicit null
		{"nrf_status_notify_deregistered.json", spec.NFManagement, notif, false, "/completeNfProfile"}, // explicit null
		{"nrf_subscription_created.json", spec.NFManagement, "SubscriptionData", false, "/subscriptionId"},
		{"amf_ee_created.json", spec.NamfEE, "AmfCreatedEventSubscription", true, ""}, // deviations are in status/headers
		{"smf_ee_not_implemented.json", spec.CommonData, "ProblemDetails", true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			err := spec.Validate(spec.Schema(t, tc.file, tc.schema), fixture(t, tc.fixture))
			switch {
			case tc.conformant && err != nil:
				t.Fatalf("expected a conformant body: %v", err)
			case !tc.conformant && err == nil:
				t.Fatalf("expected a non-conformant body (%s)", tc.reason)
			case !tc.conformant && !strings.Contains(err.Error(), tc.reason):
				t.Fatalf("non-conformant for an unexpected reason (want %q): %v", tc.reason, err)
			}
		})
	}
}

// TestMissingNfProfileRule isolates the TS 29.510 rule TossiCore breaks: with the explicit
// null removed, NF_REGISTERED without nfProfile is still invalid, NF_DEREGISTERED is valid.
func TestMissingNfProfileRule(t *testing.T) {
	strip := func(t *testing.T, name string) []byte {
		t.Helper()
		var m map[string]any
		if err := json.Unmarshal(fixture(t, name), &m); err != nil {
			t.Fatal(err)
		}
		delete(m, "completeNfProfile")
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	schema := spec.Schema(t, spec.NFManagement, notif)
	if err := spec.Validate(schema, strip(t, "nrf_status_notify_registered.json")); err == nil {
		t.Error("NF_REGISTERED without nfProfile must violate TS 29.510")
	}
	if err := spec.Validate(schema, strip(t, "nrf_status_notify_deregistered.json")); err != nil {
		t.Errorf("NF_DEREGISTERED without nfProfile is conformant, got %v", err)
	}
}

func TestDecodeNRFProfileResponses(t *testing.T) {
	for _, tc := range []struct {
		fixture       string
		wantNwdafInfo bool // the NRF drops nwdafInfo at NFRegister; a later PATCH can add it
	}{
		{"nrf_register_response.json", false},
		{"nrf_patch_response.json", true},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			body := fixture(t, tc.fixture)

			var g gen.NFProfile
			if err := interop.Decode(body, &g); err != nil {
				t.Fatalf("generated type: %v", err)
			}
			if g.NfInstanceId != nwdafID || g.NfType != gen.NFTypeNWDAF || g.NfStatus != gen.NFStatusREGISTERED {
				t.Errorf("generated: identity not read: %+v", g)
			}
			if g.HeartBeatTimer == nil || *g.HeartBeatTimer != 60 {
				t.Errorf("generated: heartBeatTimer not read (needed for the heartbeat loop)")
			}
			if g.NfServiceList == nil || len(*g.NfServiceList) != 2 {
				t.Fatalf("generated: nfServiceList not read")
			}
			for id, s := range *g.NfServiceList {
				if s.ServiceInstanceId != id || len(s.Versions) != 1 || s.Fqdn == nil {
					t.Errorf("generated: service %s incomplete: %+v", id, s)
				}
			}
			if got := g.NwdafInfo != nil && g.NwdafInfo.ServingNfTypeList != nil; got != tc.wantNwdafInfo {
				t.Errorf("generated: nwdafInfo present = %t, want %t", got, tc.wantNwdafInfo)
			}

			var h hand.NFProfile
			if err := interop.Decode(body, &h); err != nil {
				t.Fatalf("hand-written type: %v", err)
			}
			if h.NfInstanceId != nwdafID || h.NfType != hand.NFTypeNWDAF || h.HeartBeatTimer != 60 || len(h.NfServiceList) != 2 {
				t.Errorf("hand-written: profile not read: %+v", h)
			}
			if got := h.NwdafInfo != nil; got != tc.wantNwdafInfo {
				t.Errorf("hand-written: nwdafInfo present = %t, want %t", got, tc.wantNwdafInfo)
			}
		})
	}
}

func TestStatusNotificationWithoutProfile(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		event   string
		fetch   bool
		devs    []interop.Deviation
	}{
		{"nrf_status_notify_registered.json", interop.EventNFRegistered, true, []interop.Deviation{interop.MissingNfProfile}},
		{"nrf_status_notify_deregistered.json", interop.EventNFDeregistered, false, nil},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			body := fixture(t, tc.fixture)

			var g gen.NotificationData
			if err := interop.Decode(body, &g); err != nil {
				t.Fatalf("generated type: %v", err)
			}
			if string(g.Event) != tc.event || g.NfProfile != nil || g.CompleteNfProfile != nil {
				t.Fatalf("generated: unexpected decode %+v", g)
			}
			fetch, devs := interop.ProfileFetchNeeded(string(g.Event), g.NfProfile != nil || g.CompleteNfProfile != nil, g.ProfileChanges != nil)
			if fetch != tc.fetch || !reflect.DeepEqual(devs, tc.devs) {
				t.Errorf("ProfileFetchNeeded = (%t, %v), want (%t, %v)", fetch, devs, tc.fetch, tc.devs)
			}
			id, err := interop.NfInstanceID(g.NfInstanceUri)
			if err != nil || id != amfID {
				t.Errorf("NfInstanceID = %q, %v; want %s (used for the profile GET)", id, err, amfID)
			}

			var h hand.NotificationData
			if err := interop.Decode(body, &h); err != nil {
				t.Fatalf("hand-written type: %v", err)
			}
			if string(h.Event) != tc.event || h.NfProfile != nil {
				t.Errorf("hand-written: unexpected decode %+v", h)
			}
		})
	}
}

func TestDecodeNRFSubscriptionAndAMFCreated(t *testing.T) {
	var sub gen.SubscriptionData
	if err := interop.Decode(fixture(t, "nrf_subscription_created.json"), &sub); err != nil {
		t.Fatal(err)
	}
	if sub.SubscriptionId == nil || *sub.SubscriptionId != "0b6c0f0e-7a5d-4c1b-9e2f-3a4b5c6d7e8f" {
		t.Errorf("subscriptionId must be kept verbatim, hyphens included: %v", sub.SubscriptionId)
	}
	var hsub hand.SubscriptionData
	if err := interop.Decode(fixture(t, "nrf_subscription_created.json"), &hsub); err != nil {
		t.Fatal(err)
	}
	if hsub.SubscrCond == nil || hsub.SubscrCond.NfType != hand.NFTypeAMF {
		t.Errorf("hand-written subscrCond not read: %+v", hsub.SubscrCond)
	}

	var amf gen.AmfCreatedEventSubscription
	if err := interop.Decode(fixture(t, "amf_ee_created.json"), &amf); err != nil {
		t.Fatal(err)
	}
	if amf.SubscriptionId != "1" || amf.Subscription.NfId != nwdafID {
		t.Errorf("AMF created subscription not read: %+v", amf)
	}
}

// fakeTossiCore reproduces the status codes, headers and bodies of the TossiCore NRF, AMF and
// SMF for the operations the NWDAF uses.
func fakeTossiCore(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	respond := func(status int, location string, body []byte) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				t.Error(err)
			}
			if location != "" {
				w.Header().Set("Location", "http://"+r.Host+location)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			if _, err := w.Write(body); err != nil {
				t.Error(err)
			}
		}
	}
	// NRF NFRegister: 201 with Location (nf_management.go:809-814).
	mux.Handle("PUT /nnrf-nfm/v1/nf-instances/{id}", respond(http.StatusCreated,
		"/nnrf-nfm/v1/nf-instances/"+nwdafID, fixture(t, "nrf_register_response.json")))
	// NRF heartbeat / NFUpdate: 200 with the full profile (nf_management.go:147).
	mux.Handle("PATCH /nnrf-nfm/v1/nf-instances/{id}", respond(http.StatusOK, "", fixture(t, "nrf_patch_response.json")))
	// NRF NFStatusSubscribe: 201 without Location (nf_management.go:249).
	mux.Handle("POST /nnrf-nfm/v1/subscriptions", respond(http.StatusCreated, "", fixture(t, "nrf_subscription_created.json")))
	// AMF Namf_EventExposure create: 201 without Location (event_exposure.go:28).
	mux.Handle("POST /namf-evts/v1/subscriptions", respond(http.StatusCreated, "", fixture(t, "amf_ee_created.json")))
	// AMF delete: 200 "{}" (api_individual_subscription_document.go:43-44).
	mux.Handle("DELETE /namf-evts/v1/subscriptions/{id}", respond(http.StatusOK, "", []byte("{}")))
	// SMF: 501 for every Nsmf_EventExposure operation (routers.go:94-96).
	mux.Handle("POST /nsmf-event-exposure/v1/subscriptions", respond(http.StatusNotImplemented, "",
		fixture(t, "smf_ee_not_implemented.json")))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// reply is what the tests need from a response; do closes the body before returning.
type reply struct {
	status int
	header http.Header
	body   []byte
}

func do(t *testing.T, method, url string, body []byte) reply {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return reply{status: resp.StatusCode, header: resp.Header, body: b}
}

// TestTossiCoreResponseDeviationsOverHTTP applies the interop rules to real HTTP exchanges
// that reproduce the TossiCore behaviour, including the missing Location headers.
func TestTossiCoreResponseDeviationsOverHTTP(t *testing.T) {
	srv := fakeTossiCore(t)

	t.Run("NRF register: 201 with Location", func(t *testing.T) {
		r := do(t, http.MethodPut, srv.URL+"/nnrf-nfm/v1/nf-instances/"+nwdafID, nil)
		if interop.Classify(r.status) != interop.Success {
			t.Fatalf("status %d", r.status)
		}
		uri, devs, err := interop.ResourceURI(r.header.Get("Location"), "", srv.URL+"/nnrf-nfm/v1/nf-instances")
		if err != nil || devs != nil || !strings.HasSuffix(uri, "/nf-instances/"+nwdafID) {
			t.Errorf("ResourceURI = %q, %v, %v", uri, devs, err)
		}
		var p gen.NFProfile
		if err := interop.Decode(r.body, &p); err != nil || p.HeartBeatTimer == nil {
			t.Errorf("register response: %v / %+v", err, p)
		}
	})

	t.Run("NRF heartbeat: 200 with profile is a defined success", func(t *testing.T) {
		r := do(t, http.MethodPatch, srv.URL+"/nnrf-nfm/v1/nf-instances/"+nwdafID, []byte(`[]`))
		if interop.Classify(r.status) != interop.Success || interop.SuccessDeviation(r.status, 200, 204) != nil {
			t.Errorf("status %d", r.status)
		}
	})

	t.Run("NRF subscribe: 201 without Location, hyphenated id", func(t *testing.T) {
		coll := srv.URL + "/nnrf-nfm/v1/subscriptions"
		r := do(t, http.MethodPost, coll, nil)
		var sub gen.SubscriptionData
		if err := interop.Decode(r.body, &sub); err != nil || sub.SubscriptionId == nil {
			t.Fatalf("decode: %v", err)
		}
		uri, devs, err := interop.ResourceURI(r.header.Get("Location"), *sub.SubscriptionId, coll)
		want := []interop.Deviation{interop.MissingLocation, interop.RelativeResourceID}
		if err != nil || uri != coll+"/"+*sub.SubscriptionId || !reflect.DeepEqual(devs, want) {
			t.Errorf("ResourceURI = %q, %v, %v", uri, devs, err)
		}
	})

	t.Run("AMF EE create: 201 without Location, bare id", func(t *testing.T) {
		coll := srv.URL + "/namf-evts/v1/subscriptions"
		r := do(t, http.MethodPost, coll, nil)
		var created gen.AmfCreatedEventSubscription
		if err := interop.Decode(r.body, &created); err != nil {
			t.Fatal(err)
		}
		uri, devs, err := interop.ResourceURI(r.header.Get("Location"), created.SubscriptionId, coll)
		if err != nil || uri != coll+"/1" || len(devs) != 2 {
			t.Errorf("ResourceURI = %q, %v, %v", uri, devs, err)
		}
	})

	t.Run("AMF EE delete: 200 {} instead of 204", func(t *testing.T) {
		r := do(t, http.MethodDelete, srv.URL+"/namf-evts/v1/subscriptions/1", nil)
		if interop.Classify(r.status) != interop.Success {
			t.Fatalf("status %d", r.status)
		}
		if devs := interop.SuccessDeviation(r.status, http.StatusNoContent); len(devs) != 1 {
			t.Errorf("expected an unexpected-success-code deviation, got %v", devs)
		}
	})

	t.Run("SMF EE create: 501 is unsupported, not retryable", func(t *testing.T) {
		r := do(t, http.MethodPost, srv.URL+"/nsmf-event-exposure/v1/subscriptions", nil)
		if interop.Classify(r.status) != interop.Unsupported {
			t.Errorf("status %d classified %v", r.status, interop.Classify(r.status))
		}
		var pd gen.ProblemDetails
		if err := interop.Decode(r.body, &pd); err != nil || pd.Cause == nil || *pd.Cause != "NOT_IMPLEMENTED" {
			t.Errorf("problem details: %v / %+v", err, pd)
		}
	})
}
