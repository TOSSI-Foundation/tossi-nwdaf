// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package interop

import (
	"reflect"
	"testing"
)

func TestResourceURI(t *testing.T) {
	const amfColl = "https://amf.aether-5gc.svc.cluster.local:29518/namf-evts/v1/subscriptions"
	const nrfColl = "https://nrf:29510/nnrf-nfm/v1/subscriptions"
	cases := []struct {
		name, location, bodyID, coll, want string
		devs                               []Deviation
		wantErr                            bool
	}{
		{name: "3GPP: absolute Location", location: amfColl + "/abc", bodyID: amfColl + "/abc", coll: amfColl, want: amfColl + "/abc"},
		{
			name: "relative Location resolved", location: "/namf-evts/v1/subscriptions/7", coll: amfColl,
			want: "https://amf.aether-5gc.svc.cluster.local:29518/namf-evts/v1/subscriptions/7",
		},
		{
			name: "TossiCore AMF: no Location, bare integer id", bodyID: "1", coll: amfColl, want: amfColl + "/1",
			devs: []Deviation{MissingLocation, RelativeResourceID},
		},
		{
			name: "TossiCore NRF: no Location, UUID subscriptionId", bodyID: "0b6c0f0e-7a5d-4c1b-9e2f-3a4b5c6d7e8f", coll: nrfColl,
			want: nrfColl + "/0b6c0f0e-7a5d-4c1b-9e2f-3a4b5c6d7e8f", devs: []Deviation{MissingLocation, RelativeResourceID},
		},
		{
			name: "no Location, absolute id in body", bodyID: amfColl + "/9", coll: amfColl, want: amfColl + "/9",
			devs: []Deviation{MissingLocation},
		},
		{
			name: "id needing escaping", bodyID: "a b/c", coll: amfColl, want: amfColl + "/a%20b%2Fc",
			devs: []Deviation{MissingLocation, RelativeResourceID},
		},
		{name: "nothing to go on", coll: amfColl, devs: []Deviation{MissingLocation}, wantErr: true},
		{name: "relative collection", bodyID: "1", coll: "/namf-evts/v1/subscriptions", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, devs, err := ResourceURI(tc.location, tc.bodyID, tc.coll)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %t", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("uri = %q, want %q", got, tc.want)
			}
			if !reflect.DeepEqual(devs, tc.devs) {
				t.Errorf("deviations = %v, want %v", devs, tc.devs)
			}
		})
	}
}

func TestClassify(t *testing.T) {
	want := map[int]Outcome{
		200: Success, 201: Success, 204: Success, 307: Redirect, 308: Redirect,
		400: Rejected, 403: Rejected, 404: Rejected, 405: Unsupported, 429: Retryable,
		500: Retryable, 501: Unsupported, 502: Retryable, 503: Retryable, 504: Retryable,
	}
	for status, o := range want {
		if got := Classify(status); got != o {
			t.Errorf("Classify(%d) = %v, want %v", status, got, o)
		}
	}
}

func TestSuccessDeviation(t *testing.T) {
	// TossiCore AMF: DELETE answered 200 "{}" where TS 29.518 defines 204.
	if got := SuccessDeviation(200, 204); !reflect.DeepEqual(got, []Deviation{UnexpectedSuccessCode}) {
		t.Errorf("AMF DELETE 200: got %v", got)
	}
	// TossiCore NRF heartbeat: PATCH answered 200 with the profile; TS 29.510 defines 200 and 204.
	if got := SuccessDeviation(200, 200, 204); got != nil {
		t.Errorf("NRF PATCH 200: got %v", got)
	}
	// NRF NFRegister replacement: 200 is defined next to 201.
	if got := SuccessDeviation(200, 201, 200); got != nil {
		t.Errorf("NRF PUT 200: got %v", got)
	}
	// Errors are not success deviations.
	if got := SuccessDeviation(501, 201); got != nil {
		t.Errorf("501: got %v", got)
	}
}

func TestProfileFetchNeeded(t *testing.T) {
	cases := []struct {
		event               string
		hasProfile, changes bool
		fetch               bool
		devs                []Deviation
	}{
		{EventNFRegistered, false, false, true, []Deviation{MissingNfProfile}}, // TossiCore NRF
		{EventNFProfileChanged, false, false, true, []Deviation{MissingNfProfile}},
		{EventNFRegistered, true, false, false, nil}, // 3GPP-conformant NRF
		{EventNFProfileChanged, true, false, false, nil},
		// profileChanges alone is conformant for NF_PROFILE_CHANGED, but the NWDAF keeps no
		// profile to apply them to, so it still fetches one.
		{EventNFProfileChanged, false, true, true, nil},
		// profileChanges does not satisfy NF_REGISTERED.
		{EventNFRegistered, false, true, true, []Deviation{MissingNfProfile}},
		{EventNFDeregistered, false, false, false, nil}, // no profile needed: the NF is gone
	}
	for _, tc := range cases {
		fetch, devs := ProfileFetchNeeded(tc.event, tc.hasProfile, tc.changes)
		if fetch != tc.fetch || !reflect.DeepEqual(devs, tc.devs) {
			t.Errorf("%s hasProfile=%t profileChanges=%t: got (%t, %v), want (%t, %v)",
				tc.event, tc.hasProfile, tc.changes, fetch, devs, tc.fetch, tc.devs)
		}
	}
}

func TestNfInstanceID(t *testing.T) {
	good := map[string]string{
		"https://nrf:29510/nnrf-nfm/v1/nf-instances/8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b":       "8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b",
		"http://10.0.0.1/prefix/nnrf-nfm/v1/nf-instances/8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b/": "8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b",
	}
	for uri, want := range good {
		if got, err := NfInstanceID(uri); err != nil || got != want {
			t.Errorf("NfInstanceID(%q) = %q, %v", uri, got, err)
		}
	}
	for _, uri := range []string{"https://nrf:29510/nnrf-nfm/v1/nf-instances/", "https://nrf/other/v1/nf-instances/x", "::"} {
		if _, err := NfInstanceID(uri); err == nil {
			t.Errorf("NfInstanceID(%q) should fail", uri)
		}
	}
}

type countingRecorder map[string]int

func (c countingRecorder) ObservePeerDeviation(peer, kind string) { c[peer+"/"+kind]++ }

func TestRecordCountsEachKindOncePerMessage(t *testing.T) {
	Record(nil, "NRF", []Deviation{MissingLocation}) // a nil Recorder records nothing

	c := countingRecorder{}
	Record(c, "NRF", []Deviation{MissingLocation, RelativeResourceID, MissingLocation})
	Record(c, "NRF", nil)
	if want := (countingRecorder{"NRF/missing-location": 1, "NRF/relative-resource-id": 1}); !reflect.DeepEqual(c, want) {
		t.Fatalf("one message: %v, want %v", c, want)
	}
	Record(c, "NRF", []Deviation{MissingLocation}) // the next message counts again
	Record(c, "AMF", []Deviation{UnexpectedSuccessCode})
	if c["NRF/missing-location"] != 2 || c["AMF/unexpected-success-code"] != 1 || len(c) != 3 {
		t.Errorf("two messages: %v", c)
	}
}
