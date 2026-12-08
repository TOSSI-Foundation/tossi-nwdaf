// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// The update path for an engine without a dry run (no analytics.Replacer): the old state is
// given back before the store write. If the store then answers ErrNotFound (the record was
// deleted under the NWDAF), every lease must be given back exactly once. The engine's release
// functions here are deliberately not idempotent, so a second release shows.

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type countingEngine struct {
	*fakeEngine
	calls    atomic.Int64
	refuse   map[int64]bool
	holders  atomic.Int64
	releases atomic.Int64
}

func (c *countingEngine) Activate(analytics.Query) (func(), *gen.InvalidParam) {
	if c.refuse[c.calls.Add(1)] {
		return nil, &gen.InvalidParam{Param: "x"}
	}
	c.holders.Add(1)
	return func() { c.holders.Add(-1); c.releases.Add(1) }, nil
}

type goneOnUpdate struct{ store.NBSubscriptions }

func (goneOnUpdate) Update(context.Context, store.NBSubscription) (store.NBSubscription, error) {
	return store.NBSubscription{}, store.ErrNotFound
}

func TestLegacyUpdateStoreGoneReleasesOnce(t *testing.T) {
	h := newHarness(t)
	// Activate calls: 1 create; 2 make-before-break (refused: the legacy path); 3 replace's activate.
	eng := &countingEngine{fakeEngine: h.eng, refuse: map[int64]bool{2: true}}
	h.m = New(Options{Store: goneOnUpdate{h.store.NBSubscriptions()}, Engines: analytics.NewSet(eng), Notifier: h.notif, Clock: h.clk, MinPeriod: h.m.o.MinPeriod})
	id, _ := h.create(stagedBody)
	_, pd := h.m.UpdateRaw(context.Background(), id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 120}`, ""))
	t.Logf("update: %d; activations %d, releases %d, held %d", statusOf(pd), eng.calls.Load(), eng.releases.Load(), eng.holders.Load())
	if statusOf(pd) != http.StatusNotFound {
		t.Errorf("update: %d, want 404", statusOf(pd))
	}
	if n := eng.holders.Load(); n != 0 {
		t.Errorf("FINDING: engine state held %d times after the subscription is gone, want 0 (a lease given back twice shows as negative)", n)
	}
	if n := eng.releases.Load(); n != 2 {
		t.Errorf("releases %d, want 2 (the old lease and the new one, once each)", n)
	}
}
