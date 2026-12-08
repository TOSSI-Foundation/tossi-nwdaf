// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Regression tests: requests that arrive while the manager loads the
// stored subscriptions at start (CreateRaw is not gated on the load). The store's List is held
// at fixed points, so the interleaving is deterministic; every wait has a timeout, so an
// implementation that serialises the load with the requests does not dead-lock the test.

package contract

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// gateStore holds the first List: before reading until snap is closed, and before returning
// until ret is closed. snapped is closed once the read is done.
type gateStore struct {
	store.NBSubscriptions
	once                        sync.Once
	entered, snap, snapped, ret chan struct{}
}

func newGateStore() *gateStore {
	return &gateStore{
		NBSubscriptions: memory.New(memory.Options{}).NBSubscriptions(),
		entered:         make(chan struct{}), snap: make(chan struct{}), snapped: make(chan struct{}), ret: make(chan struct{}),
	}
}

func waitOr(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

func (g *gateStore) List(ctx context.Context) ([]store.NBSubscription, error) {
	first := false
	g.once.Do(func() { first = true; close(g.entered) })
	if !first {
		return g.NBSubscriptions.List(ctx)
	}
	waitOr(g.snap, 500*time.Millisecond)
	all, err := g.NBSubscriptions.List(ctx)
	close(g.snapped)
	waitOr(g.ret, 500*time.Millisecond)
	return all, err
}

// waitLoaded: an unknown ID answers 503 until the load is done, then 404.
func waitLoaded(t *testing.T, f *tooFrequentFixture) {
	t.Helper()
	for range 200 {
		if f.raw(http.MethodDelete, subURI("6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5eff"), "") == http.StatusNotFound {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the load did not finish")
}

// TestLoadCreate: a POST is committed after the load started and before it read the
// store. Afterwards the subscription is deleted; every Periodic Time must be free.
func TestLoadCreate(t *testing.T) {
	g := newGateStore()
	f, _ := hookFixtureStore(t, g)
	if !waitOr(g.entered, 2*time.Second) {
		t.Fatal("load did not start")
	}
	post, during := concurrently(func() int { return f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600) })
	close(g.snap)
	close(g.ret)
	code := <-post
	waitLoaded(t, f)
	t.Logf("POST during the load: %d (completed while the load held the store: %v); in memory %v", code, during, f.mgr.Subscriptions())
	if code != 201 {
		t.Fatalf("post: %d", code)
	}
	if c := f.raw(http.MethodDelete, subURI(rfA), ""); c != http.StatusNoContent {
		t.Fatalf("delete: %d", c)
	}
	assertAllFree(t, f.freq)
}

// TestLoadCreateDelete: a POST and a DELETE of the same subscription between the load's
// read of the store and its use. A subscription whose DELETE was answered 204 must not come back.
func TestLoadCreateDelete(t *testing.T) {
	g := newGateStore()
	f, _ := hookFixtureStore(t, g)
	if !waitOr(g.entered, 2*time.Second) {
		t.Fatal("load did not start")
	}
	post, _ := concurrently(func() int { return f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600) })
	close(g.snap)
	waitOr(g.snapped, time.Second)
	del, _ := concurrently(func() int { return f.raw(http.MethodDelete, subURI(rfA), "") })
	close(g.ret)
	pc, dc := <-post, <-del
	waitLoaded(t, f)
	mem := f.mgr.Subscriptions()
	t.Logf("POST %d, DELETE %d during the load; in memory afterwards %v", pc, dc, mem)
	if dc == http.StatusNoContent && slices.Contains(mem, rfA) {
		t.Error("FINDING: a subscription deleted with 204 is served again after the load (ghost)")
	}
	if slices.Contains(mem, rfA) {
		if c := f.raw(http.MethodDelete, subURI(rfA), ""); c != http.StatusNoContent {
			t.Fatalf("cleanup delete: %d", c)
		}
	}
	assertAllFree(t, f.freq)
}
