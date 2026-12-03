// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

// Defect N1 (V1 readiness review): an SMF that restarts at the same API root, with a new NF
// instance ID (the TossiCore SMF takes one at every start), has lost the slice subscriptions; the
// tracker must not keep its stale count until a renewal happens to get 404.

import (
	"context"
	"testing"
	"time"

	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
)

// The instance IDs of the SMF at smf1 before and after its restart.
const (
	oldID  = "smf-a-1"
	newID2 = "smf-a-2"
	// otherID is the SMF at smf2, which does not restart.
	otherID = "smf-b"
)

// setInstances sets the followed SMFs with explicit instance IDs, as discovery lists them.
func (p *producers) setInstances(ps ...nfctx.Producer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.smfs = nil
	for _, q := range ps {
		q.NfType = smfType
		p.smfs = append(p.smfs, q)
	}
}

// TestSMFRestartSameAPIRoot: the SMF at smf1 restarts with a new instance ID. While the NRF
// still lists the old profile, both instance IDs are at smf1. The slice subscriptions at smf1
// start again at once (new correlation IDs, count from the new immediate report, no sample until
// it has settled); the old correlation IDs are unknown; the SMF at smf2 is not touched. Those
// subscriptions were made while the old profile was still listed, so when it goes they are made
// once more (the old instance may have served them), and then nothing starts again.
func TestSMFRestartSameAPIRoot(t *testing.T) {
	f := newFixture(t)
	f.prod.setInstances(nfctx.Producer{NfInstanceID: oldID, APIRoot: smf1}, nfctx.Producer{NfInstanceID: otherID, APIRoot: smf2})
	f.pass()
	oldA, other := f.corrOf(t, sliceA, smf1), f.corrOf(t, sliceA, smf2)
	f.notify(t, oldA, events(est, est, est))
	f.notify(t, other, events(est))
	f.step(10 * time.Second)
	if a, ok := lastSample(t, f.c, 0); !ok || a.Sessions != 4 {
		t.Fatalf("before the restart: %+v %t, want 4", a, ok)
	}
	creates := len(f.smf.creates) // 2 SMFs × 2 slices

	// The SMF restarts: a new instance ID at smf1, the old profile still listed.
	f.prod.setInstances(nfctx.Producer{NfInstanceID: oldID, APIRoot: smf1}, nfctx.Producer{NfInstanceID: newID2, APIRoot: smf1},
		nfctx.Producer{NfInstanceID: otherID, APIRoot: smf2})
	f.step(10 * time.Second)
	newA := f.corrOf(t, sliceA, smf1)
	if newA == oldA || len(f.smf.creates) != creates+2 {
		t.Fatalf("not subscribed again after the restart: corr %s → %s, %d creates, want %d", oldA, newA, len(f.smf.creates), creates+2)
	}
	for i := creates; i < len(f.smf.creates); i++ {
		if f.smf.roots[i] != smf1 {
			t.Errorf("create %d at %s, want only smf1", i, f.smf.roots[i])
		}
	}
	if f.corrOf(t, sliceA, smf2) != other {
		t.Error("the subscription at smf2 was started again")
	}
	if pd := f.c.Notification(context.Background(), oldA, events(rel)); pd == nil {
		t.Error("the old correlation ID is still accepted")
	}
	if a, ok := lastSample(t, f.c, 0); ok && a.At.Equal(f.clk.Now()) {
		t.Errorf("a sample before the new subscription has settled: %+v", a)
	}

	// The new immediate report: the count is rebuilt from it.
	f.notify(t, newA, events(est))
	f.step(10 * time.Second)
	if a, ok := lastSample(t, f.c, 0); !ok || a.Sessions != 2 || !a.At.Equal(f.clk.Now()) {
		t.Errorf("after the restart: %+v %t, want 2 (1 at smf1, 1 at smf2)", a, ok)
	}

	// The old profile expires: the smf1 subscriptions are made once more, then kept.
	f.prod.setInstances(nfctx.Producer{NfInstanceID: newID2, APIRoot: smf1}, nfctx.Producer{NfInstanceID: otherID, APIRoot: smf2})
	f.step(10 * time.Second)
	again := f.corrOf(t, sliceA, smf1)
	f.step(10 * time.Second)
	if len(f.smf.creates) != creates+4 || again == newA || f.corrOf(t, sliceA, smf1) != again || f.corrOf(t, sliceA, smf2) != other {
		t.Errorf("when the old profile went: %d creates (want %d), corr %s → %s → %s", len(f.smf.creates), creates+4, newA, again, f.corrOf(t, sliceA, smf1))
	}
}

// TestStartWithTwoInstancesAtOneAPIRoot: started while discovery lists two instance IDs at one
// API root (an SMF restarted shortly before), the collector subscribes once per slice and does not
// start again on later passes.
func TestStartWithTwoInstancesAtOneAPIRoot(t *testing.T) {
	f := newFixture(t)
	f.prod.setInstances(nfctx.Producer{NfInstanceID: oldID, APIRoot: smf1}, nfctx.Producer{NfInstanceID: newID2, APIRoot: smf1})
	f.pass()
	corr := f.corrOf(t, sliceA, smf1)
	f.step(10 * time.Second)
	f.step(10 * time.Second)
	if len(f.smf.creates) != 2 || f.corrOf(t, sliceA, smf1) != corr {
		t.Errorf("%d creates, corr %s → %s; want one subscription per slice, kept", len(f.smf.creates), corr, f.corrOf(t, sliceA, smf1))
	}
}

// TestSharedAddressInstanceLeaves: started while a restarted SMF's old profile is still listed
// at smf1, the subscription may have reached the old instance (it answers until it stops). When
// the old ID leaves, the subscription is deleted where it was and made again, once; the count is
// rebuilt from the new immediate report and the old correlation ID is unknown.
func TestSharedAddressInstanceLeaves(t *testing.T) {
	f := newFixture(t)
	f.prod.setInstances(nfctx.Producer{NfInstanceID: oldID, APIRoot: smf1}, nfctx.Producer{NfInstanceID: newID2, APIRoot: smf1})
	f.pass()
	corr := f.corrOf(t, sliceA, smf1)
	f.notify(t, corr, events(est, est))
	f.step(10 * time.Second)

	f.prod.setInstances(nfctx.Producer{NfInstanceID: newID2, APIRoot: smf1})
	f.step(10 * time.Second)
	again := f.corrOf(t, sliceA, smf1)
	if again == corr || len(f.smf.creates) != 4 || len(f.smf.unsubs) != 2 {
		t.Fatalf("corr %s → %s, %d creates, %d unsubscribes; want made again per slice, the old ones deleted", corr, again, len(f.smf.creates), len(f.smf.unsubs))
	}
	if pd := f.c.Notification(context.Background(), corr, events(est)); pd == nil {
		t.Error("the old correlation ID is still accepted")
	}
	f.notify(t, again, events(est))
	f.step(10 * time.Second)
	if a, ok := lastSample(t, f.c, 0); !ok || a.Sessions != 1 {
		t.Errorf("after: %+v %t, want 1 from the new immediate report", a, ok)
	}
	f.step(10 * time.Second)
	if len(f.smf.creates) != 4 || f.corrOf(t, sliceA, smf1) != again {
		t.Errorf("started again later: %d creates", len(f.smf.creates))
	}
}
