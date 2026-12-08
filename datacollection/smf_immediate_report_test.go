// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// With dataCollection.smf.immediateReport, the SMF's 201 may carry the immediate reports in
// eventNotifs (TS 29.508 §4.2.3.2, ImmeRep). They are processed like the AMF's: counted as
// reports, not as notifications, and not stored (privacy rule: no raw UE-level payload at rest).

import (
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestSMFImmediateReportsCounted: the eventNotifs of the SMF's 201 are counted per event, as
// immediate reports; nothing is counted as a notification.
func TestSMFImmediateReportsCounted(t *testing.T) {
	h := start(t, setup{
		smfMode: modeSpec, smfEnabled: true,
		opts: func(o *Options) { o.SMF.ImmediateReport = true },
		before: func(h *harness) {
			h.smf.smfImmediate = []gen.NsmfEventNotification{
				{Event: gen.SmfEventPDUSESEST, TimeStamp: t0},
				{Event: gen.SmfEventPDUSESEST, TimeStamp: t0},
			}
		},
	})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	if got := h.rec.get(h.rec.reports); got["SMF_EE/PDU_SES_EST"] != 2 {
		t.Errorf("reports %v, want the two immediate PDU_SES_EST reports", got)
	}
	if got := h.rec.get(h.rec.notifs); len(got) != 0 {
		t.Errorf("notification counts %v, want none for immediate reports", got)
	}
}
