// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// TestServiceAPIRootIsStable: nfServiceList is a map; with two entries for the same
// service the lowest serviceInstanceId wins every time, so repeated discoveries do not
// report a spurious change of API root.
func TestServiceAPIRootIsStable(t *testing.T) {
	var p gen.NrfDiscNFProfile
	if err := json.Unmarshal([]byte(`{"nfInstanceId":"a1000000-0000-4000-8000-000000000001","nfType":"AMF","nfStatus":"REGISTERED",
		"nfServiceList":{
		  "z-evts":{"serviceInstanceId":"z-evts","serviceName":"namf-evts","scheme":"http","nfServiceStatus":"REGISTERED",
		            "versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}],"ipEndPoints":[{"ipv4Address":"10.0.0.9","port":29518}]},
		  "a-evts":{"serviceInstanceId":"a-evts","serviceName":"namf-evts","scheme":"http","nfServiceStatus":"REGISTERED",
		            "versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}],"ipEndPoints":[{"ipv4Address":"10.0.0.1","port":29518}]}}}`), &p); err != nil {
		t.Fatal(err)
	}
	for range 50 {
		if root, err := ServiceAPIRoot(p, gen.ServiceNameNamfEvts); err != nil || root != "http://10.0.0.1:29518" {
			t.Fatalf("ServiceAPIRoot = %q, %v; want the entry a-evts every time", root, err)
		}
	}
}

// TestServiceAPIRootApiPrefix: the TossiCore NRF v3.1.2 returns AMF and SMF profiles
// whose apiPrefix is the whole apiRoot; the SMF profile has no FQDN, endpoint or port besides
// it. Such an apiPrefix is used only when it is a usable http(s) apiRoot of the service's scheme;
// otherwise it is an error, never a path. A path-style apiPrefix (TS 29.510) is still appended to
// the authority.
func TestServiceAPIRootApiPrefix(t *testing.T) {
	const (
		smfLive = `{"nfInstanceId":"4ca692ec-e662-4de2-b90c-365e1f211b90","nfType":"SMF","nfStatus":"REGISTERED","ipv4Addresses":["smf"],
			"nfServices":[{"serviceInstanceId":"x","serviceName":"nsmf-event-exposure","scheme":"https","nfServiceStatus":"REGISTERED",
			"apiPrefix":%q,"versions":[{"apiVersionInUri":"v1","apiFullVersion":"https://smf:29502/nsmf-event-exposure/v1"}]}]}`
		amfLive = `{"nfInstanceId":"8f028760-dd91-5b19-8181-b45e2f446da6","nfType":"AMF","nfStatus":"REGISTERED","fqdn":"amf",
			"nfServices":[{"serviceInstanceId":"y","serviceName":"namf-evts","scheme":"https","nfServiceStatus":"REGISTERED","fqdn":"amf",
			"apiPrefix":%q,"ipEndPoints":[{"transport":"TCP","port":29518}],"versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}]}]}`
		pathStyle = `{"nfInstanceId":"a1000000-0000-4000-8000-000000000002","nfType":"AMF","nfStatus":"REGISTERED",
			"nfServices":[{"serviceInstanceId":"z","serviceName":"namf-evts","scheme":"https","nfServiceStatus":"REGISTERED","fqdn":"amf.example.org",
			"apiPrefix":%q,"ipEndPoints":[{"port":8443}],"versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}]}]}`
		noScheme = `{"nfInstanceId":"a1000000-0000-4000-8000-000000000003","nfType":"SMF","nfStatus":"REGISTERED","ipv4Addresses":["smf"],
			"nfServices":[{"serviceInstanceId":"w","serviceName":"nsmf-event-exposure","nfServiceStatus":"REGISTERED",
			"apiPrefix":%q,"versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}]}]}`
	)
	absolute := []interop.Deviation{interop.AbsoluteAPIPrefix}
	mismatch := []interop.Deviation{interop.AbsoluteAPIPrefix, interop.APIPrefixAuthorityMismatch}
	for _, tc := range []struct {
		name, profile, prefix string
		service               gen.ServiceName
		want                  string // "" = an error
		devs                  []interop.Deviation
	}{
		{"TossiCore SMF", smfLive, "https://smf:29502", gen.ServiceNameNsmfEventExposure, "https://smf:29502", absolute},
		{"TossiCore AMF", amfLive, "https://amf:29518/", gen.ServiceNameNamfEvts, "https://amf:29518", absolute},
		{"absolute with a path", amfLive, "https://amf:29518/core//", gen.ServiceNameNamfEvts, "https://amf:29518/core", absolute},
		{"absolute, no service scheme", noScheme, "http://smf:29502", gen.ServiceNameNsmfEventExposure, "http://smf:29502", absolute},
		{"absolute, other host", amfLive, "https://amf-1.example.org:29518", gen.ServiceNameNamfEvts, "https://amf-1.example.org:29518", mismatch},
		{"absolute, other port", amfLive, "https://amf:443", gen.ServiceNameNamfEvts, "https://amf:443", mismatch},
		{"absolute, default port not listed", amfLive, "https://amf", gen.ServiceNameNamfEvts, "https://amf", mismatch},
		{"absolute, scheme differs from the service's", amfLive, "http://amf:29518", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, not http(s)", amfLive, "ftp://amf:29518", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, not http(s), no service scheme", noScheme, "ftp://smf:29502", gen.ServiceNameNsmfEventExposure, "", nil},
		{"absolute, opaque", amfLive, "https:amf:29518", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, no host", amfLive, "https:///nnwdaf", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, port but no host", amfLive, "https://:29518", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, userinfo", amfLive, "https://user:secret@amf:29518", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, query", amfLive, "https://amf:29518?x=1", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, empty query", amfLive, "https://amf:29518?", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, fragment", amfLive, "https://amf:29518#f", gen.ServiceNameNamfEvts, "", nil},
		{"absolute, unparsable", amfLive, "https://amf:port", gen.ServiceNameNamfEvts, "", nil},
		{"path prefix", pathStyle, "/core/amf", gen.ServiceNameNamfEvts, "https://amf.example.org:8443/core/amf", nil},
		{"path prefix, slashes normalised", pathStyle, "core//amf/", gen.ServiceNameNamfEvts, "https://amf.example.org:8443/core/amf", nil},
		{"path prefix, only slashes", pathStyle, "//", gen.ServiceNameNamfEvts, "https://amf.example.org:8443", nil},
		{"no prefix", pathStyle, "", gen.ServiceNameNamfEvts, "https://amf.example.org:8443", nil},
		{"path prefix, query", pathStyle, "/core?x=1", gen.ServiceNameNamfEvts, "", nil},
		{"path prefix, fragment", pathStyle, "/core#f", gen.ServiceNameNamfEvts, "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p gen.NrfDiscNFProfile
			if err := json.Unmarshal([]byte(fmt.Sprintf(tc.profile, tc.prefix)), &p); err != nil {
				t.Fatal(err)
			}
			root, devs, err := ServiceEndpoint(p, tc.service)
			if tc.want == "" {
				if err == nil {
					t.Fatalf("ServiceEndpoint = %q, %v; want an error", root, devs)
				}
				if again, err2 := ServiceAPIRoot(p, tc.service); err2 == nil {
					t.Errorf("ServiceAPIRoot = %q; want the error too", again)
				}
				return
			}
			if err != nil || root != tc.want || !slices.Equal(devs, tc.devs) {
				t.Errorf("ServiceEndpoint = %q, %v, %v; want %q, %v", root, devs, err, tc.want, tc.devs)
			}
			if again, err := ServiceAPIRoot(p, tc.service); err != nil || again != root {
				t.Errorf("ServiceAPIRoot = %q, %v; want %q", again, err, root)
			}
		})
	}
}

// TestServiceEndpointPrefersNfServiceList: the TossiCore NRF v3.1.2 returns both nfServiceList and
// nfServices; the entry of nfServiceList is used.
func TestServiceEndpointPrefersNfServiceList(t *testing.T) {
	var p gen.NrfDiscNFProfile
	if err := json.Unmarshal([]byte(`{"nfInstanceId":"8f028760-dd91-5b19-8181-b45e2f446da6","nfType":"AMF","nfStatus":"REGISTERED",
		"nfServiceList":{"y":{"serviceInstanceId":"y","serviceName":"namf-evts","scheme":"https","nfServiceStatus":"REGISTERED",
		  "apiPrefix":"https://amf:29518","versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}]}},
		"nfServices":[{"serviceInstanceId":"y","serviceName":"namf-evts","scheme":"https","nfServiceStatus":"REGISTERED",
		  "apiPrefix":"https://amf-legacy:29518","versions":[{"apiVersionInUri":"v1","apiFullVersion":"1.0.0"}]}]}`), &p); err != nil {
		t.Fatal(err)
	}
	if root, _, err := ServiceEndpoint(p, gen.ServiceNameNamfEvts); err != nil || root != "https://amf:29518" {
		t.Errorf("ServiceEndpoint = %q, %v; want the nfServiceList entry", root, err)
	}
}

// TestDiscoverNeedsSearchResult: a 2xx answer without nfInstances (no body,
// "{}", 204) is an error, so a reconciliation does not count it as a miss of every producer; an
// empty list, also as an explicit null, is a valid empty result.
func TestDiscoverNeedsSearchResult(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		ok     bool
	}{
		{"no body", http.StatusOK, "", false},
		{"empty object", http.StatusOK, "{}", false},
		{"204", http.StatusNoContent, "", false},
		{"not an object", http.StatusOK, "[]", false},
		{"empty list", http.StatusOK, `{"validityPeriod":100,"nfInstances":[]}`, true},
		{"explicit null", http.StatusOK, `{"validityPeriod":100,"nfInstances":null}`, true},
		{"Go field names", http.StatusOK, `{"ValidityPeriod":100,"NfInstances":[]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.body != "" {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(tc.status)
				if _, err := w.Write([]byte(tc.body)); err != nil {
					t.Errorf("write answer: %v", err)
				}
			}))
			t.Cleanup(srv.Close)
			c, err := client.New(client.Options{Timeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			res, err := NewNRF(srv.URL, c).Discover(context.Background(), gen.NFTypeAMF, gen.ServiceNameNamfEvts, "")
			if (err == nil) != tc.ok {
				t.Fatalf("Discover = %+v, %v; want ok=%t", res, err, tc.ok)
			}
			if tc.ok && len(res.Profiles) != 0 {
				t.Errorf("profiles %v, want none", res.Profiles)
			}
		})
	}
}
