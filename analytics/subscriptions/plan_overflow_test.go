// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

import (
	"math"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
)

// TestPeriodsDoNotWrap: a DurationSec too large for time.Duration saturates instead
// of wrapping round to a short period (18446744134 s × 1e9 wraps to about 60 s).
func TestPeriodsDoNotWrap(t *testing.T) {
	const huge = `18446744134`
	for name, raw := range map[string][]byte{
		"repetitionPeriod": body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": `+huge+`}`, ""),
		"evtReq.repPeriod": body(`{"event": "NF_LOAD"}`, `, "evtReq": {"notifMethod": "PERIODIC", "repPeriod": `+huge+`}`),
	} {
		t.Run(name, func(t *testing.T) {
			p, pd := Build(raw, analytics.NewSet(&fakeEngine{load: 10}), t0, 10*time.Second)
			if pd != nil {
				t.Fatalf("%+v", *pd)
			}
			if got := p.Events[0].Period; got != time.Duration(math.MaxInt64) {
				t.Errorf("FINDING: period %s, want the saturated maximum", got)
			}
		})
	}
}
