// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// D-ALL-7 = P1 (owner decision, 2026-10-30): raw UE-level notification payloads have zero-day
// retention at rest. A notification or immediate report is processed in memory (subscription
// check, decode, counting) and not persisted; nothing the NWDAF stores holds a UE identity.

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// ueMarker stands for a UE identity in the test bodies (not an IMSI).
const ueMarker = "ue-identity-marker"

// TestNotificationsNotPersisted: the store has no raw-notification collection; an AMF immediate
// report and notification carrying a UE identity are accepted and counted, a resend is still
// recognised as a duplicate, and no stored record holds the identity.
func TestNotificationsNotPersisted(t *testing.T) {
	if _, ok := reflect.TypeFor[store.Store]().MethodByName("Notifications"); ok {
		t.Error("the store still has a raw-notification collection (Notifications)")
	}
	h := start(t, setup{
		amfMode: modeTossiCore, smfMode: modeTossiCore, amfEnabled: true,
		before: func(h *harness) {
			h.amf.reports = []gen.AmfEventReport{{
				Type: evRegistration, State: gen.AmfEventState{Active: true}, TimeStamp: t0, AnyUe: ptr(true),
				Supi: ptr(ueMarker), RmInfoList: &[]gen.RmInfo{{RmState: rmRegistered, AccessType: access3GPP}},
			}}
		},
	})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	amfCorr := h.sub(store.KindAMFEventExposure).CorrID
	amf := `{"notifyCorrelationId":"` + amfCorr + `","reportList":[{"type":"REGISTRATION_STATE_REPORT","state":{"active":true},` +
		`"timeStamp":"2026-10-19T12:00:05Z","anyUe":true,"supi":"` + ueMarker + `","gpsi":"msisdn-` + ueMarker + `",` +
		`"rmInfoList":[{"rmState":"DEREGISTERED","accessType":"3GPP_ACCESS"}]}]}`
	for range 2 {
		if pd := h.m.AmfNotification(context.Background(), amfCorr, []byte(amf), notification[gen.AmfEventNotification](t, amf)); pd != nil {
			t.Fatalf("AMF notification: %+v", *pd)
		}
	}
	if got := h.rec.get(h.rec.notifs); got["AMF_EE/accepted"] != 1 || got["AMF_EE/duplicate"] != 1 {
		t.Errorf("AMF notifications counted %v, want accepted 1, duplicate 1", got)
	}

	// Every record the store keeps, as JSON: none holds the UE identity.
	subs, err := h.st.Subscriptions().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	nbs, err := h.st.NBSubscriptions().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	all, err := json.Marshal([]any{subs, nbs})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(all), ueMarker) {
		t.Errorf("a stored record holds the UE identity: %s", all)
	}
}
