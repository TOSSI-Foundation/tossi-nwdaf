// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

// TestStatusSubscriptionConformsToTS29510 validates the NFStatusSubscribe body the NWDAF
// sends against SubscriptionData of the original TS 29.510 YAML.
func TestStatusSubscriptionConformsToTS29510(t *testing.T) {
	for _, nfType := range []gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF} {
		sub, err := consumer.StatusSubscriptionRequest(nfType, "http://10.42.0.17:29510/nnwdaf-callback/v1/nf-status-notify",
			"72874f82-aeb4-5e55-82b9-4707e6c33e61", time.Date(2026, 10, 19, 0, 0, 0, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(sub)
		if err != nil {
			t.Fatal(err)
		}
		if err := spec.Validate(spec.Schema(t, spec.NFManagement, "SubscriptionData"), body); err != nil {
			t.Fatalf("%s: SubscriptionData does not conform to TS 29.510: %v\n%s", nfType, err, body)
		}
	}
}

// TestDiscoveryQueryConformsToTS29510 checks that every query parameter the NWDAF sends in
// NFDiscover is defined for GET /nf-instances in the TS 29.510 YAML, and
// that the Event Exposure service names are ServiceName values.
func TestDiscoveryQueryConformsToTS29510(t *testing.T) {
	doc := spec.Doc(t, spec.NFDiscovery)
	item := doc.Paths.Find("/nf-instances")
	if item == nil || item.Get == nil {
		t.Fatal("GET /nf-instances not in the NFDiscovery YAML")
	}
	defined := map[string]bool{}
	for _, p := range item.Get.Parameters {
		defined[p.Value.Name] = true
	}
	for _, name := range []string{"target-nf-type", "requester-nf-type", "requester-nf-instance-id", "service-names"} {
		if !defined[name] {
			t.Errorf("query parameter %s is not defined for NFDiscover", name)
		}
	}
	for nfType, service := range consumer.EventExposureService {
		if !nfType.Valid() || !service.Valid() {
			t.Errorf("%s / %s is not a valid NFType / ServiceName", nfType, service)
		}
	}
	for _, s := range []gen.ServiceName{gen.ServiceNameNamfEvts, gen.ServiceNameNsmfEventExposure} {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if err := spec.Validate(spec.Schema(t, spec.NFManagement, "ServiceName"), b); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
}
