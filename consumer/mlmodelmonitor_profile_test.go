// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

import (
	"encoding/json"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

func profileOf(t *testing.T, analytics string) gen.NFProfile {
	t.Helper()
	t.Setenv("NF_ID", "")
	cfg, err := factory.Parse([]byte(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: https://nrf:29510
  sbi: {scheme: http, port: 29520}
`+analytics), "test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return BuildNFProfile(cfg.Configuration)
}

func servicesOf(p gen.NFProfile) map[string]gen.NFService {
	out := map[string]gen.NFService{}
	for _, s := range *p.NfServiceList {
		out[string(s.ServiceName)] = s
	}
	return out
}

// TestProfileAdvertisesMLModelMonitorWhenServed: with predictions from an MTLF the NWDAF serves
// Nnwdaf_MLModelMonitor (factory.MLModelMonitorProvided) and its NRF profile lists it, version v1
// / 1.0.2, its own service instance, on the SBI endpoint; without an MTLF, or without
// predictions, neither. The two configured services are unchanged either way.
func TestProfileAdvertisesMLModelMonitorWhenServed(t *testing.T) {
	const engines = "  analytics:\n    engines: [NF_LOAD]\n    history: {enabled: true}\n"
	for _, c := range []struct {
		name, analytics string
		want            bool
	}{
		{"no analytics", "", false},
		{"statistics only", engines, false},
		{"predictions, no MTLF", engines + "    prediction: {enabled: true}\n", false},
		{"predictions from an MTLF, disabled", engines + "    prediction: {enabled: false, mtlf: {apiRoot: http://nwdaf-mtlf:8080}}\n", false},
		{"predictions from an MTLF", engines + "    prediction: {enabled: true, mtlf: {apiRoot: http://nwdaf-mtlf:8080}}\n", true},
	} {
		p := profileOf(t, c.analytics)
		s := servicesOf(p)
		if _, ok := s["nnwdaf-eventssubscription"]; !ok {
			t.Errorf("%s: eventssubscription missing", c.name)
		}
		if _, ok := s["nnwdaf-analyticsinfo"]; !ok {
			t.Errorf("%s: analyticsinfo missing", c.name)
		}
		m, ok := s["nnwdaf-mlmodelmonitor"]
		if ok != c.want {
			t.Errorf("%s: mlmodelmonitor advertised %v, want %v", c.name, ok, c.want)
			continue
		}
		if !ok {
			if len(s) != 2 {
				t.Errorf("%s: services %v", c.name, s)
			}
			continue
		}
		if len(m.Versions) != 1 || m.Versions[0].ApiVersionInUri != "v1" || m.Versions[0].ApiFullVersion != "1.0.2" ||
			m.ServiceInstanceId != p.NfInstanceId+"-mlmon" || m.NfServiceStatus != gen.NFServiceStatusREGISTERED ||
			m.IpEndPoints == nil || len(*m.IpEndPoints) != 1 || (*(*m.IpEndPoints)[0].Port) != 29520 {
			b, err := json.Marshal(m)
			t.Errorf("%s: service %s (%v)", c.name, b, err)
		}
	}
}
