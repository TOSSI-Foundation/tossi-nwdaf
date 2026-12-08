// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sessionrecon"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

const (
	rxDNN  = "internet"
	rxSMFA = "5a1c0d2e-0000-4000-8000-00000000000a"
	rxSMFB = "5a1c0d2e-0000-4000-8000-00000000000b"
)

// rxSubs: the data collection's subscriptions; only active or renewing SMF_EE ones count.
func rxSubs(withB bool) func() []store.Subscription {
	return func() []store.Subscription {
		out := []store.Subscription{
			{Kind: store.KindSMFEventExposure, ProducerNfInstanceID: rxSMFA, State: store.StateActive},
			{Kind: store.KindAMFEventExposure, ProducerNfInstanceID: "amf-x", State: store.StateActive},
			{Kind: store.KindSMFEventExposure, ProducerNfInstanceID: "smf-pending", State: store.StatePending},
			{Kind: store.KindSMFEventExposure, ProducerNfInstanceID: "", State: store.StateActive},
		}
		if withB {
			out = append(out, store.Subscription{Kind: store.KindSMFEventExposure, ProducerNfInstanceID: rxSMFB, State: store.StateRenewing})
		}
		return out
	}
}

// rxScenario: one complete window, 6 affected and 7 other UEs, all from SMF A, with the runtime's
// PastSkew, producer report and reconciliation target. SMF A's counter is the generated truth, 19
// (6 x 2 + 7). With s2d, one control UE's establishment is lost on the way and another control
// UE's is delivered twice, the copy with timeStamp + 1 ms within a second (a non-exact duplicate,
// so not removed): the totals still agree (19), but the truth 6 of 13 is collected as 7 of 12.
func rxScenario(t *testing.T, withB, s2d bool) ueprivate.FrequencyCounts {
	t.Helper()
	t0 := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	now := t0.Add(-time.Minute)
	f := ueprivate.NewFrequency(ueprivate.FrequencyOptions{Window: 15 * time.Minute, Grace: 2 * time.Minute, PastSkew: reconExpPastSkew, Now: func() time.Time { return now }})
	f.CollectionState(true, t0.Add(-2*time.Minute))
	if _, err := f.Activate(rxDNN, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	pdu := 5
	est := func(i int, d time.Duration) {
		now = t0.Add(d)
		f.ObserveEstablishment(ueprivate.Establishment{Subscription: "corr-1", Producer: rxSMFA, SUPI: testids.SUPI(i), DNN: rxDNN, PDUSessionID: &pdu, At: now})
	}
	for i := range 6 {
		est(i, time.Minute)
		est(i, 5*time.Minute)
	}
	for i := 6; i < 13; i++ {
		if s2d && i == 6 {
			continue // lost
		}
		est(i, 6*time.Minute)
		if s2d && i == 7 {
			est(i, 6*time.Minute+time.Millisecond) // the non-exact duplicate
		}
	}
	reportSMFProducers(f, rxSubs(withB), now)
	now = t0.Add(18 * time.Minute)
	const n = 19 // SMF A's counter: the establishments generated
	if st, ok := reconTargetOf(f).(sessionrecon.SMFTarget); ok {
		st.ReconcileSMF(rxDNN, t0, map[string]int{rxSMFA: n})
	} else {
		reconTargetOf(f).Reconcile(rxDNN, t0, n)
	}
	return f.Released(rxDNN, 10*time.Minute, t0, t0.Add(time.Hour))
}
