// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"encoding/json"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

const schemeHTTPS = "https"

// TestRegistrationBodiesConformToTS29510 validates what the NWDAF sends to the NRF: the
// NF profile (with an FQDN and with an IPv4 address) and the two PATCH documents.
func TestRegistrationBodiesConformToTS29510(t *testing.T) {
	t.Setenv("NF_ID", "")
	for _, tc := range []struct{ name, register string }{
		{"FQDN (default)", ""},
		{"IPv4 address", ", registerIPv4: 10.42.0.17"},
		{schemeHTTPS, ""},
		{"analytics advertised", "}\n  analytics: {engines: [NF_LOAD, SLICE_LOAD_LEVEL], sliceLoad: {slices: [{sst: 1, capacity: 10}]}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme, tls := "http", ""
			if tc.name == schemeHTTPS {
				scheme, tls = schemeHTTPS, ", tls: {pem: nrf_registration_test.go, key: nrf_registration_test.go}"
			}
			cfg, err := factory.Parse([]byte(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: https://nrf:29510
  sbi: {scheme: `+scheme+tc.register+tls+`}
`), "contract.yaml")
			if err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(consumer.BuildNFProfile(cfg.Configuration))
			if err != nil {
				t.Fatal(err)
			}
			if err := spec.Validate(spec.Schema(t, spec.NFManagement, "NFProfile"), body); err != nil {
				t.Fatalf("NF profile does not conform to TS 29.510: %v\n%s", err, body)
			}
		})
	}

	info := gen.NwdafInfo{ServingNfTypeList: &[]gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF}}
	for name, item := range map[string]gen.PatchItem{
		"heartbeat":     {Op: gen.PatchOperationReplace, Path: "/nfStatus", Value: gen.NFStatusREGISTERED},
		"nwdafInfo add": {Op: gen.PatchOperationAdd, Path: "/nwdafInfo", Value: info},
	} {
		t.Run("PatchItem "+name, func(t *testing.T) {
			body, err := json.Marshal(item)
			if err != nil {
				t.Fatal(err)
			}
			if err := spec.Validate(spec.Schema(t, spec.CommonData, "PatchItem"), body); err != nil {
				t.Fatalf("%v\n%s", err, body)
			}
		})
	}
}
