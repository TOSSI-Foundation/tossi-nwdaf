// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// Subscription end races with the lifecycle lock: interleavings forced by holding m.life from the
// test, so that a consumer's request queues on it before (or after) the NWDAF's own change. Go's
// channel wait queue is FIFO, so the order in which the two wait is the order in which they run.
// Each test accepts both outcomes that are consistent and fails only on an inconsistent one.

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

func (h *harness) holdLife()    { h.m.life <- struct{}{} }
func (h *harness) releaseLife() { <-h.m.life }

// TestLifecyclePutQueuedBeforeEnd: a PUT waits for m.life, then the NWDAF decides to end the
// subscription (maxReportNbr 1 reached) and waits behind it. The PUT runs first and is answered
// 200; the end decided for the old version must not delete the updated subscription.
func TestLifecyclePutQueuedBeforeEnd(t *testing.T) {
	h, _ := hookHarness(t, nil)
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 1}`))
	h.waitTimer()
	h.holdLife()
	updated := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}`, `, "evtReq": {"maxReportNbr": 3}`)
	put, _ := async(func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), id, updated); return pd })
	// The last report is due. Write-ahead: its count is stored before it is sent, so it waits
	// for m.life behind the PUT, and the PUT supersedes it. The end of the old version must not
	// delete the updated subscription.
	h.clk.Advance(10 * time.Second)
	time.Sleep(100 * time.Millisecond)
	h.releaseLife()
	pd := <-put
	time.Sleep(100 * time.Millisecond)
	if pd == nil && h.notif.count() != 0 {
		t.Errorf("the superseded version sent %d report(s) after the PUT", h.notif.count())
	}
	t.Logf("PUT queued before the end: %d (0 = 200); held %v, stored %v", code(pd), h.held(id), h.stored(id))
	switch {
	case pd == nil && (!h.held(id) || !h.stored(id)):
		t.Error("FINDING: the PUT was answered 200, then the end decided for the old version deleted the updated subscription")
	case pd != nil && code(pd) != http.StatusNotFound:
		t.Errorf("PUT %d, want 200 or 404", code(pd))
	}
}

// TestLifecyclePutQueuedBeforeExpiry: the same with monDur. The PUT extends monDur; the expiry decided
// for the old version must not delete the extended subscription.
func TestLifecyclePutQueuedBeforeExpiry(t *testing.T) {
	h, _ := hookHarness(t, nil)
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`,
		`, "evtReq": {"monDur": "`+t0.Add(90*time.Second).Format(time.RFC3339)+`"}`))
	h.tick(60 * time.Second)
	h.waitNotifications(1)
	h.holdLife()
	extended := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`,
		`, "evtReq": {"monDur": "`+t0.Add(time.Hour).Format(time.RFC3339)+`"}`)
	put, _ := async(func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), id, extended); return pd })
	h.clk.Advance(30 * time.Second) // monDur of the old version reached: the expiry waits for m.life
	time.Sleep(100 * time.Millisecond)
	h.releaseLife()
	pd := <-put
	time.Sleep(100 * time.Millisecond)
	t.Logf("PUT (monDur extended) queued before the expiry: %d (0 = 200); held %v, stored %v", code(pd), h.held(id), h.stored(id))
	switch {
	case pd == nil && (!h.held(id) || !h.stored(id)):
		t.Error("FINDING: the PUT extending monDur was answered 200, then the expiry of the old version deleted it")
	case pd != nil && code(pd) != http.StatusNotFound:
		t.Errorf("PUT %d, want 200 or 404", code(pd))
	}
}

// TestLifecycleConcurrentDeletes: two DELETEs of one subscription wait for m.life together. One is
// answered 204; the other finds it gone and must be answered 404 (TS 29.520 §5.1.3.3.3.2), not
// a second 204.
func TestLifecycleConcurrentDeletes(t *testing.T) {
	h, _ := hookHarness(t, nil)
	h.run()
	id, _ := h.create(periodic60)
	h.holdLife()
	d1, _ := async(func() *gen.ProblemDetails { return h.m.Delete(context.Background(), id) })
	d2, _ := async(func() *gen.ProblemDetails { return h.m.Delete(context.Background(), id) })
	h.releaseLife()
	c1, c2 := code(<-d1), code(<-d2)
	t.Logf("two concurrent DELETEs: %d and %d (0 = 204)", c1, c2)
	if (c1 == 0) == (c2 == 0) || c1+c2 != http.StatusNotFound {
		t.Errorf("FINDING: concurrent DELETEs answered %d and %d (0 = 204), want one 204 and one 404", c1, c2)
	}
	if h.held(id) || h.stored(id) {
		t.Error("the subscription survived its DELETE")
	}
}

// TestLifecycleCancelledWhileWaiting: a request whose context ends while it waits for m.life gets 503
// at once and leaves nothing behind (no record, nothing held, nothing deleted).
func TestLifecycleCancelledWhileWaiting(t *testing.T) {
	h, _ := hookHarness(t, nil)
	h.run()
	id, _ := h.create(periodic60)
	h.holdLife()
	ctx, cancel := context.WithCancel(context.Background())
	type res struct {
		post, put, del int
	}
	ch := make(chan res, 1)
	go func() {
		_, _, p := h.m.CreateRaw(ctx, periodic60)
		_, u := h.m.UpdateRaw(ctx, id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 120}`, ""))
		d := h.m.Delete(ctx, id)
		ch <- res{code(p), code(u), code(d)}
	}()
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	cancel()
	r := <-ch
	h.releaseLife()
	t.Logf("cancelled while waiting: POST %d, PUT %d, DELETE %d after %v", r.post, r.put, r.del, time.Since(start).Round(time.Millisecond))
	if r.post != http.StatusServiceUnavailable || r.put != http.StatusServiceUnavailable || r.del != http.StatusServiceUnavailable {
		t.Errorf("want 503 for all three: %+v", r)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Errorf("waited %v after the cancellation", time.Since(start))
	}
	recs, err := h.store.NBSubscriptions().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	h.m.mu.Lock()
	s := h.m.subs[id]
	h.m.mu.Unlock()
	if len(recs) != 1 || len(h.m.Subscriptions()) != 1 || s == nil || string(s.raw) != string(periodic60) {
		t.Errorf("a 503 changed something: %d records, held %v", len(recs), h.m.Subscriptions())
	}
}

// TestLifecycleShutdownWhileWaiting: the scheduler's own store write (the report count) waits for
// m.life when Run's context ends; Run must still return promptly (no dead-lock on shutdown).
func TestLifecycleShutdownWhileWaiting(t *testing.T) {
	h, _ := hookHarness(t, nil)
	h.run()
	h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 5}`))
	h.waitTimer()
	h.holdLife()
	defer h.releaseLife()
	// Write-ahead: the counted report's store write waits for m.life before the report is sent.
	// Shutdown must still end Run.
	h.clk.Advance(10 * time.Second)
	time.Sleep(100 * time.Millisecond)
	if n := h.notif.count(); n != 0 {
		t.Errorf("%d report(s) sent before their count could be stored", n)
	}
	h.stop()
	if !within(h.m.Done(), 2*time.Second) {
		t.Fatal("Run did not return while a scheduler store write waited for m.life")
	}
}
