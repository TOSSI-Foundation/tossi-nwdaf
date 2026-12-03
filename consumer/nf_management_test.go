// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// Unit tests: profile building only; no network.

func parse(t *testing.T, register string) *factory.Configuration {
	t.Helper()
	t.Setenv("NF_ID", "")
	content := `
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}, {mcc: "315", mnc: "010"}]
  nrfUri: https://nrf:29510
  sbi: {scheme: http, port: 29520` + register + `}
`
	cfg, err := factory.Parse([]byte(content), "test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Configuration
}

func TestBuildNFProfileWithFQDN(t *testing.T) {
	c := parse(t, "") // default advertised name
	p := BuildNFProfile(c)

	if p.NfType != gen.NFTypeNWDAF || p.NfStatus != gen.NFStatusREGISTERED || p.NfInstanceId != c.ResolvedNfInstanceId {
		t.Errorf("identity: %+v", p)
	}
	if p.Fqdn == nil || *p.Fqdn != "nwdaf.aether-5gc.svc.cluster.local" || p.Ipv4Addresses != nil {
		t.Errorf("address: fqdn=%v ipv4=%v", p.Fqdn, p.Ipv4Addresses)
	}
	if p.PlmnList == nil || len(*p.PlmnList) != 2 || (*p.PlmnList)[1].Mnc != "010" {
		t.Errorf("plmnList: %+v", p.PlmnList)
	}
	if p.NwdafInfo == nil || p.NwdafInfo.ServingNfTypeList == nil ||
		len(*p.NwdafInfo.ServingNfTypeList) != 2 || p.NwdafInfo.EventIds != nil || p.NwdafInfo.NwdafEvents != nil {
		t.Errorf("nwdafInfo: %+v (eventIds and nwdafEvents must be absent while no analytics is supported)", p.NwdafInfo)
	}
	if p.NfServiceList == nil || len(*p.NfServiceList) != 2 {
		t.Fatalf("nfServiceList: %+v", p.NfServiceList)
	}
	want := map[string]string{"nnwdaf-eventssubscription": "1.3.3", "nnwdaf-analyticsinfo": "1.3.5"}
	for id, s := range *p.NfServiceList {
		if s.ServiceInstanceId != id || !strings.HasPrefix(id, c.ResolvedNfInstanceId+"-") {
			t.Errorf("service instance id %q", id)
		}
		if v := want[string(s.ServiceName)]; len(s.Versions) != 1 || s.Versions[0].ApiFullVersion != v || s.Versions[0].ApiVersionInUri != "v1" {
			t.Errorf("%s versions %+v, want %s", s.ServiceName, s.Versions, v)
		}
		if s.Fqdn == nil || *s.Fqdn != "nwdaf.aether-5gc.svc.cluster.local" || s.Scheme != gen.Http {
			t.Errorf("%s endpoint: fqdn=%v scheme=%s", s.ServiceName, s.Fqdn, s.Scheme)
		}
		if s.IpEndPoints == nil || *(*s.IpEndPoints)[0].Port != 29520 || (*s.IpEndPoints)[0].Ipv4Address != nil {
			t.Errorf("%s ipEndPoints %+v", s.ServiceName, s.IpEndPoints)
		}
	}
	wire, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), `"nfServices"`) {
		t.Error("the deprecated nfServices attribute must not be sent (TS 29.510: use nfServiceList)")
	}
}

func TestBuildNFProfileWithIPv4(t *testing.T) {
	p := BuildNFProfile(parse(t, ", registerIPv4: 10.42.0.17"))
	if p.Fqdn != nil || p.Ipv4Addresses == nil || (*p.Ipv4Addresses)[0] != "10.42.0.17" {
		t.Errorf("address: fqdn=%v ipv4=%v", p.Fqdn, p.Ipv4Addresses)
	}
	for _, s := range *p.NfServiceList {
		if s.Fqdn != nil || (*s.IpEndPoints)[0].Ipv4Address == nil || *(*s.IpEndPoints)[0].Ipv4Address != "10.42.0.17" {
			t.Errorf("%s endpoint for an IPv4 address: %+v", s.ServiceName, s)
		}
	}
}

func TestBuildNFProfileFollowsServiceList(t *testing.T) {
	c := parse(t, "")
	c.ServiceNameList = []string{"nnwdaf-analyticsinfo"}
	p := BuildNFProfile(c)
	if len(*p.NfServiceList) != 1 {
		t.Fatalf("services: %+v", *p.NfServiceList)
	}
}

// TestNwdafInfoAdvertisesEngines: with analytics engines configured, nwdafInfo lists them,
// with the Rel-18 names of each service: SLICE_LOAD_LEVEL for Nnwdaf_EventsSubscription,
// LOAD_LEVEL_INFORMATION for Nnwdaf_AnalyticsInfo.
func TestNwdafInfoAdvertisesEngines(t *testing.T) {
	t.Setenv("NF_ID", "")
	cfg, err := factory.Parse([]byte(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: https://nrf:29510
  sbi: {scheme: http}
  analytics:
    engines: [NF_LOAD, SLICE_LOAD_LEVEL]
    sliceLoad: {slices: [{sst: 1, sd: "010203", capacity: 100}]}
`), "test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	info := BuildNFProfile(cfg.Configuration).NwdafInfo
	if info.NwdafEvents == nil || info.EventIds == nil {
		t.Fatalf("nwdafInfo %+v", info)
	}
	if got := *info.NwdafEvents; len(got) != 2 || got[0] != gen.NwdafEventNFLOAD || got[1] != gen.NwdafEventSLICELOADLEVEL {
		t.Errorf("nwdafEvents %v", got)
	}
	if got := *info.EventIds; len(got) != 2 || got[0] != gen.EventIdNFLOAD || got[1] != gen.EventIdLOADLEVELINFORMATION {
		t.Errorf("eventIds %v", got)
	}
}
