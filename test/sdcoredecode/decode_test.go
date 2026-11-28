// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

// Package sdcoredecode decodes the NWDAF's outbound NRF requests with the model library
// the SD-Core NRF v3.1.2 itself uses (omec-project/openapi v2.2.4, the version in its
// go.mod) and the same call (openapi.Decode, management/api_subscriptions_collection.go:50).
// A body this decoder refuses is answered 400 by the real NRF, whatever the fake NRF does.
// It is a separate module so that the NWDAF itself does not depend on omec openapi.
package sdcoredecode

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
)

const (
	notifyURI = "http://nwdaf.aether-5gc.svc.cluster.local:29520/nnwdaf-callback/v1/nf-status-notify"
	nwdafID   = "72874f82-aeb4-5e55-82b9-4707e6c33e61"
)

func TestStatusSubscriptionDecodesAtSDCoreNRF(t *testing.T) {
	// The NF type is an internal type of the NWDAF module: pass untyped constants.
	build := map[string]func() (any, error){
		"namf-evts": func() (any, error) {
			r, err := consumer.StatusSubscriptionRequest("AMF", notifyURI, nwdafID, time.Now().Add(time.Hour))
			return r, err
		},
		"nsmf-event-exposure": func() (any, error) {
			r, err := consumer.StatusSubscriptionRequest("SMF", notifyURI, nwdafID, time.Now().Add(time.Hour))
			return r, err
		},
	}
	for service, f := range build {
		nfType := service
		req, err := f()
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		var got models.SubscriptionData
		if err = openapi.Decode(&got, body, "application/json"); err != nil {
			t.Fatalf("%s: the SD-Core NRF would answer 400: %v\nbody: %s", nfType, err, body)
		}
		cond, err := json.Marshal(got.SubscrCond)
		if err != nil {
			t.Fatal(err)
		}
		// The NRF matches notifications on the stored subscrCond.serviceName
		// (context/management_data.go addServiceNameCond).
		if want := `{"serviceName":"` + service + `"}`; string(cond) != want {
			t.Errorf("%s: stored subscrCond %s, want %s", nfType, cond, want)
		}
	}
}

// TestNfTypeCondRefusedBySDCoreNRF records why the NWDAF does not use NfTypeCond: this
// decoder finds {"nfType": ...} to match three oneOf schemas.
// If a later NRF accepts it, this test fails and the choice can be revisited.
func TestNfTypeCondRefusedBySDCoreNRF(t *testing.T) {
	body := `{"nfStatusNotificationUri":"` + notifyURI + `","subscrCond":{"nfType":"AMF"}}`
	var got models.SubscriptionData
	err := openapi.Decode(&got, []byte(body), "application/json")
	if err == nil || !strings.Contains(err.Error(), "more than one schema in oneOf(SubscrCond)") {
		t.Errorf("Decode of an NfTypeCond: %v, want the oneOf ambiguity error", err)
	}
}
