// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"encoding/json"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestUesInTrackingAreaConformsToTS29518: the UES_IN_AREA_REPORT subscription the NWDAF sends
// for a tracking area (an AmfEventArea with presenceInfo.trackingAreaList of one TAI), and the
// report the AMF fork answers (numberOfUes for that area, anyUe, no UE identity), conform to the
// Rel-18 Namf_EventExposure YAML.
func TestUesInTrackingAreaConformsToTS29518(t *testing.T) {
	tais := []gen.Tai{{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}}
	flag := true
	req := consumer.AmfSubscriptionRequest(consumer.AmfSubscriptionParams{
		Events: []gen.AmfEvent{{
			Type: gen.UESINAREAREPORT, ImmediateFlag: &flag,
			AreaList: &[]gen.AmfEventArea{{PresenceInfo: &gen.PresenceInfo{TrackingAreaList: &tais}}},
		}},
		AnyUE: true, Trigger: gen.AmfEventTriggerCONTINUOUS, NotifyURI: notifyTo, CorrelationID: "c1",
		NfID: "6a1b2c3d-0000-4000-8000-0000000000a1",
	})
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := validate(schemaFor(t, namf, "AmfCreateEventSubscription"), body); err != nil {
		t.Errorf("subscription does not conform: %v\n%s", err, body)
	}
	report := `{"notifyCorrelationId":"c1","reportList":[{"type":"UES_IN_AREA_REPORT","state":{"active":true},` +
		`"timeStamp":"2026-11-13T12:00:05Z","anyUe":true,"numberOfUes":2,"areaList":[{"presenceInfo":{"trackingAreaList":` +
		`[{"plmnId":{"mcc":"001","mnc":"01"},"tac":"000001"}]}}]}]}`
	if err := validate(schemaFor(t, namf, "AmfEventNotification"), []byte(report)); err != nil {
		t.Errorf("AMF fork report does not conform: %v", err)
	}
}
