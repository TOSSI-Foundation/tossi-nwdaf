// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestAMFReportStatesCounted: the UE states of stored AMF reports are
// counted by kind, event, access, state and source, without a UE identity; a repeated
// notification (not stored again), an unknown subscription, an event that was not subscribed and
// an SMF notification add nothing; a state outside the fixed set is counted as "other".
func TestAMFReportStatesCounted(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	immediate := h.rec.get(h.rec.states) // the 201's immediate reports, counted with source immediate
	for k := range immediate {
		if !strings.HasSuffix(k, "/"+store.SourceImmediate) {
			t.Errorf("before any notification: %s", k)
		}
	}

	n := 0
	notify := func(corr, typ, info string) {
		t.Helper()
		n++
		raw := fmt.Sprintf(`{"notifyCorrelationId":%q,"reportList":[{"type":%q,"state":{"active":true},`+
			`"timeStamp":"2026-10-25T12:00:%02dZ","anyUe":true,"supi":"imsi-001010000000002",%s}]}`, corr, typ, n, info)
		var x gen.AmfEventNotification
		if err := json.Unmarshal([]byte(raw), &x); err != nil {
			t.Fatal(err)
		}
		_ = h.m.AmfNotification(context.Background(), corr, []byte(raw), x)
	}
	rm := func(state string) string {
		return fmt.Sprintf(`"rmInfoList":[{"rmState":%q,"accessType":%q}]`, state, access3GPP)
	}
	notify(s.CorrID, evRegistration, rm("REGISTERED"))
	notify(s.CorrID, evRegistration, rm("DEREGISTERED"))
	n-- // the same notification again: a duplicate, not stored twice
	notify(s.CorrID, evRegistration, rm("DEREGISTERED"))
	notify(s.CorrID, "CONNECTIVITY_STATE_REPORT", `"cmInfoList":[{"cmState":"CONNECTED","accessType":"3GPP_ACCESS"}]`)
	notify(s.CorrID, evRegistration, `"rmInfoList":[{"rmState":"REGISTERED","accessType":"3GPP_ACCESS"},{"rmState":"DEREGISTERED","accessType":"NON_3GPP_ACCESS"}]`)
	notify(s.CorrID, evRegistration, rm("SOMETHING_NEW"))
	notify(s.CorrID, "LOCATION_REPORT", rm("REGISTERED")) // not subscribed: event "other", no state
	notify("unknown-corr", evRegistration, rm("DEREGISTERED"))
	_ = h.m.SmfNotification(context.Background(), s.CorrID, []byte(`{}`),
		gen.NsmfEventExposureNotification{NotifId: s.CorrID, EventNotifs: []gen.NsmfEventNotification{}})

	got := h.rec.get(h.rec.states)
	for k, v := range immediate {
		got[k] -= v
		if got[k] == 0 {
			delete(got, k)
		}
	}
	want := map[string]int{
		"AMF_EE/REGISTRATION_STATE_REPORT/3GPP_ACCESS/REGISTERED/notify":       2,
		"AMF_EE/REGISTRATION_STATE_REPORT/3GPP_ACCESS/DEREGISTERED/notify":     1,
		"AMF_EE/REGISTRATION_STATE_REPORT/NON_3GPP_ACCESS/DEREGISTERED/notify": 1,
		"AMF_EE/REGISTRATION_STATE_REPORT/3GPP_ACCESS/other/notify":            1,
		"AMF_EE/CONNECTIVITY_STATE_REPORT/3GPP_ACCESS/CONNECTED/notify":        1,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("state counts %v, want %v", got, want)
	}
	for k := range h.rec.get(h.rec.states) {
		if strings.Contains(k, "imsi") {
			t.Errorf("a UE identity in a label: %s", k)
		}
	}
	if st := h.rec.get(h.rec.notifs); st["AMF_EE/duplicate"] != 1 || st["AMF_EE/unknown_subscription"] != 1 {
		t.Errorf("notification results %v", st)
	}
}

// access3GPP is TS 29.571 AccessType 3GPP_ACCESS.
const access3GPP = "3GPP_ACCESS"

func TestAMFStates(t *testing.T) {
	reg := gen.AmfEventReport{Type: gen.REGISTRATIONSTATEREPORT, RmInfoList: &[]gen.RmInfo{
		{AccessType: access3GPP, RmState: gen.RmStateREGISTERED}, {AccessType: "NON_3GPP_ACCESS", RmState: gen.RmStateDEREGISTERED},
	}}
	con := gen.AmfEventReport{Type: gen.CONNECTIVITYSTATEREPORT, CmInfoList: &[]gen.CmInfo{{AccessType: access3GPP, CmState: gen.IDLE}}}
	loc := gen.AmfEventReport{Type: "LOCATION_REPORT", RmInfoList: &[]gen.RmInfo{{RmState: gen.RmStateREGISTERED}}}
	if got := fmt.Sprint(amfStates(reg), amfStates(con), amfStates(loc), amfStates(gen.AmfEventReport{Type: gen.REGISTRATIONSTATEREPORT})); got != "[{3GPP_ACCESS REGISTERED} {NON_3GPP_ACCESS DEREGISTERED}] [{3GPP_ACCESS IDLE}] [] []" {
		t.Errorf("amfStates: %s", got)
	}
}
