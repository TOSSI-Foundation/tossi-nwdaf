// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestSnapshotKeepsTheArmedTimer: a snapshot (Subscriptions) is a read: the loop keeps its armed
// wait instead of arming a new one per read. Re-arming would leave the old timer pending, so a
// test could advance the clock on the abandoned timer before the loop had re-armed (the loop
// would then sleep past the advance and a test such as TestStoreDeleteRepeated could time out
// under load), and every read would move the deadline of the next store pass.
func TestSnapshotKeepsTheArmedTimer(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	before := len(h.clk.Pending())
	for range 20 {
		h.m.Subscriptions()
	}
	if after := len(h.clk.Pending()); after != before {
		t.Fatalf("%d pending timers after 20 snapshots, %d before: each read armed a new timer", after, before)
	}
	// The armed timer still drives the loop: advancing on it runs the next pass.
	d, ok := h.clk.WaitForTimer(time.Second)
	if !ok {
		t.Fatal("no armed timer")
	}
	h.clk.Advance(d)
	h.eventually("the loop served the pass", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
}
