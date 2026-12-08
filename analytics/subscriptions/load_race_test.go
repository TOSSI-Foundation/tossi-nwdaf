// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// Requests that arrive while the manager loads the stored subscriptions at start. The
// store's first List is held at fixed points (before reading, after reading), so each
// interleaving is deterministic. Every wait has a timeout, so an implementation that serialises
// the load with the requests makes the request wait instead of dead-locking the test.

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type gatedList struct {
	store.NBSubscriptions
	once                        sync.Once
	entered, snap, snapped, ret chan struct{}
	delay                       time.Duration // the first List takes this long (honouring ctx)
}

func gate(inner store.NBSubscriptions) *gatedList {
	return &gatedList{NBSubscriptions: inner, entered: make(chan struct{}), snap: make(chan struct{}), snapped: make(chan struct{}), ret: make(chan struct{})}
}

func within(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

func (g *gatedList) List(ctx context.Context) ([]store.NBSubscription, error) {
	first := false
	g.once.Do(func() { first = true; close(g.entered) })
	if !first {
		return g.NBSubscriptions.List(ctx)
	}
	if g.delay > 0 {
		select {
		case <-time.After(g.delay):
		case <-ctx.Done():
			close(g.snapped)
			return nil, ctx.Err()
		}
	}
	within(g.snap, 500*time.Millisecond)
	all, err := g.NBSubscriptions.List(ctx)
	close(g.snapped)
	within(g.ret, 500*time.Millisecond)
	return all, err
}

// async runs op and gives its result, or reports after 300 ms that it is still waiting.
func async[T any](op func() T) (<-chan T, bool) {
	ch := make(chan T, 1)
	go func() { ch <- op() }()
	select {
	case v := <-ch:
		out := make(chan T, 1)
		out <- v
		return out, true
	case <-time.After(300 * time.Millisecond):
		return ch, false
	}
}

func code(pd *gen.ProblemDetails) int {
	if pd == nil {
		return 0
	}
	return deref(pd.Status)
}

var periodic60 = body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, "")

// loadHarness: a manager on a gated store; Load runs in the background.
func loadHarness(t *testing.T, g func(*gatedList)) (*harness, *gatedList, <-chan error) {
	t.Helper()
	h := newHarness(t)
	gl := gate(h.store.NBSubscriptions())
	if g != nil {
		g(gl)
	}
	h.m = New(Options{
		Store: gl, Engines: h.m.o.Engines, Notifier: h.notif, Clock: h.clk, NewID: h.m.o.NewID,
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 2,
		StoreTimeout: time.Second,
	})
	done := make(chan error, 1)
	go func() { done <- h.m.Load(context.Background()) }()
	if !within(gl.entered, 2*time.Second) {
		t.Fatal("the load did not start")
	}
	return h, gl, done
}

// TestLifecyclePostDuringLoad: a POST committed after the load started and before it read the store.
// The subscription must be held once, as the POST created it (not replaced by the load).
func TestLifecyclePostDuringLoad(t *testing.T) {
	h, gl, done := loadHarness(t, nil)
	type res struct {
		id string
		pd *gen.ProblemDetails
	}
	post, during := async(func() res { id, _, pd := h.m.CreateRaw(context.Background(), periodic60); return res{id, pd} })
	close(gl.snap)
	close(gl.ret)
	r := <-post
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("POST %d (completed while the load was reading: %v); held %v", code(r.pd), during, h.m.Subscriptions())
	if r.pd != nil {
		t.Fatalf("post: %+v", *r.pd)
	}
	h.m.mu.Lock()
	n := len(h.m.subs)
	h.m.mu.Unlock()
	if n != 1 {
		t.Errorf("held %d subscriptions, want 1", n)
	}
}

// TestLifecycleDeleteAfterPostDuringLoad: a POST and its DELETE (204) between the load's read and its
// use. The deleted subscription must not come back, and must never be notified.
func TestLifecycleDeleteAfterPostDuringLoad(t *testing.T) {
	h, gl, done := loadHarness(t, nil)
	type res struct {
		id string
		pd *gen.ProblemDetails
	}
	post, _ := async(func() res { id, _, pd := h.m.CreateRaw(context.Background(), periodic60); return res{id, pd} })
	close(gl.snap)
	within(gl.snapped, time.Second)
	del, _ := async(func() *gen.ProblemDetails { return h.m.Delete(context.Background(), "sub-1") })
	close(gl.ret)
	pr, dr := <-post, <-del
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	held := h.m.Subscriptions()
	t.Logf("POST %d, DELETE %d (0 = success) during the load; held afterwards %v", code(pr.pd), code(dr), held)
	if pr.pd == nil && dr == nil && contains(held, pr.id) {
		t.Error("FINDING: a subscription deleted with 204 is held again after the load (ghost)")
	}
	// Run the scheduler (Run loads again: a repeated load) and let a period pass.
	h.run()
	h.tick(61 * time.Second)
	time.Sleep(50 * time.Millisecond)
	if dr == nil && h.notif.count() > 0 {
		t.Errorf("FINDING: %d notification(s) sent for a subscription deleted with 204", h.notif.count())
	}
	if dr != nil && code(dr) != http.StatusServiceUnavailable {
		t.Errorf("DELETE during the load: %d, want 204 or 503", code(dr))
	}
}

// TestLifecyclePutDuringLoad: a POST before the load reads the store, then a PUT (200) before the load
// uses what it read. The held subscription must be the PUT's, and a further PUT must succeed.
func TestLifecyclePutDuringLoad(t *testing.T) {
	h, gl, done := loadHarness(t, nil)
	type res struct {
		id string
		pd *gen.ProblemDetails
	}
	post, _ := async(func() res { id, _, pd := h.m.CreateRaw(context.Background(), periodic60); return res{id, pd} })
	close(gl.snap)
	within(gl.snapped, time.Second)
	updated := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 120}`, "")
	put, _ := async(func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), "sub-1", updated); return pd })
	close(gl.ret)
	pr, ur := <-post, <-put
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("POST %d, PUT %d during the load", code(pr.pd), code(ur))
	if pr.pd != nil {
		t.Fatalf("post: %+v", *pr.pd)
	}
	h.m.mu.Lock()
	s := h.m.subs[pr.id]
	h.m.mu.Unlock()
	if ur == nil && (s == nil || string(s.raw) != string(updated)) {
		t.Error("FINDING: a PUT answered 200 during the load is reverted by the load (lost update)")
	}
	again := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 180}`, "")
	if _, pd := h.m.UpdateRaw(context.Background(), pr.id, again); pd != nil {
		t.Errorf("FINDING: a later PUT fails: %d %s", code(pd), deref(pd.Detail))
	}
}

// TestLifecycleStoredDeleteDuringLoad: a DELETE of a stored subscription before the load has read it is
// answered 503 and does not complete: the subscription is held after the load.
func TestLifecycleStoredDeleteDuringLoad(t *testing.T) {
	h := newHarness(t)
	id, _ := h.create(periodic60)
	gl := gate(h.store.NBSubscriptions())
	h.m = New(Options{Store: gl, Engines: h.m.o.Engines, Notifier: h.notif, Clock: h.clk, MinPeriod: 10 * time.Second, StoreTimeout: time.Second})
	done := make(chan error, 1)
	go func() { done <- h.m.Load(context.Background()) }()
	within(gl.entered, 2*time.Second)
	if c := code(h.m.Delete(context.Background(), id)); c != http.StatusServiceUnavailable {
		t.Errorf("DELETE during the load: %d, want 503", c)
	}
	if c := code(func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), id, periodic60); return pd }()); c != http.StatusServiceUnavailable {
		t.Errorf("PUT during the load: %d, want 503", c)
	}
	close(gl.snap)
	close(gl.ret)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !contains(h.m.Subscriptions(), id) {
		t.Error("the subscription is gone although its DELETE was answered 503 (not completed)")
	}
	if pd := h.m.Delete(context.Background(), id); pd != nil {
		t.Errorf("DELETE after the load: %d", code(pd))
	}
}

// TestLifecycleSlowStoreLoad: the store's first List outlasts StoreTimeout, so the load fails and is
// retried. A POST meanwhile is either completed (201, held once after the retry) or answered
// 503 without a stored record; it never waits longer than about StoreTimeout.
func TestLifecycleSlowStoreLoad(t *testing.T) {
	h, _, done := loadHarness(t, func(g *gatedList) { g.delay = 3 * time.Second })
	start := time.Now()
	id, _, pd := h.m.CreateRaw(context.Background(), periodic60)
	waited := time.Since(start)
	err := <-done
	t.Logf("first load: %v; POST during it: %d after %v", err, code(pd), waited.Round(10*time.Millisecond))
	if waited > 2500*time.Millisecond {
		t.Errorf("the POST waited %v", waited)
	}
	if err := h.m.Load(context.Background()); err != nil { // the retry
		t.Fatal(err)
	}
	recs, lerr := h.store.NBSubscriptions().List(context.Background())
	if lerr != nil {
		t.Fatal(lerr)
	}
	switch {
	case pd == nil && (len(recs) != 1 || len(h.m.Subscriptions()) != 1):
		t.Errorf("POST 201: %d records, %d held", len(recs), len(h.m.Subscriptions()))
	case pd != nil && (code(pd) != http.StatusServiceUnavailable || len(recs) != 0):
		t.Errorf("POST %d with %d records (503 must leave nothing)", code(pd), len(recs))
	}
	_ = id
}
