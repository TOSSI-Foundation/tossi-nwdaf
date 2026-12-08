// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// The pending end: an end the NWDAF decided whose store delete failed. Its retry
// races consumer requests on m.life (either order), it must not hold back the other
// subscriptions' reports, it meets an expiry at most once, and it must survive a restart.

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

const periodic10 = `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`

// pendingEnd creates a subscription with maxReportNbr 1 whose end's deletes fail until the test
// says otherwise (st.n); it returns when the one report is delivered and the end is pending.
func pendingEnd(t *testing.T) (*harness, *failDeletes, string) {
	t.Helper()
	h, st := failingEndStore(t, 1_000_000)
	h.run()
	id, _ := h.create(body(periodic10, `, "evtReq": {"maxReportNbr": 1}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	deadline := time.Now().Add(5 * time.Second)
	for st.attempts.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	h.m.mu.Lock()
	s := h.m.subs[id]
	ending := s != nil && s.ending
	h.m.mu.Unlock()
	if !ending {
		t.Fatalf("no pending end (delete attempts %d)", st.attempts.Load())
	}
	return h, st, id
}

// TestPendingEndPutQueuedBeforeRetry: the delete keeps failing; a PUT waits for m.life, then the
// retry queues behind it. The PUT is answered 200 and the new version is kept and reports; the
// retry, decided for the old version, is superseded.
func TestPendingEndPutQueuedBeforeRetry(t *testing.T) {
	h, st, id := pendingEnd(t)
	h.waitTimer()
	h.holdLife()
	put, _ := async(func() *gen.ProblemDetails {
		_, pd := h.m.UpdateRaw(context.Background(), id, body(periodic10, `, "evtReq": {"maxReportNbr": 3}`))
		return pd
	})
	before := st.attempts.Load()
	h.clk.Advance(30 * time.Second) // the retry waits for m.life behind the PUT
	time.Sleep(100 * time.Millisecond)
	h.releaseLife()
	pd := <-put
	time.Sleep(100 * time.Millisecond)
	t.Logf("PUT queued before the retry: %d (0 = 200); held %v, stored %v; delete attempts by the retry %d",
		code(pd), h.held(id), h.stored(id), st.attempts.Load()-before)
	if pd != nil {
		t.Fatalf("PUT %d, want 200 (the delete never succeeds)", code(pd))
	}
	if !h.held(id) || !h.stored(id) {
		t.Fatal("FINDING: the retry of the old version's end removed the renewed subscription")
	}
	if n := st.attempts.Load() - before; n != 0 {
		t.Errorf("the superseded retry still tried %d delete(s)", n)
	}
	h.tick(10 * time.Second)
	h.waitNotifications(2)
}

// TestPendingEndRetryBeforePut: the retry holds m.life first and succeeds; the PUT queued
// behind it finds the subscription gone: 404, nothing held or stored, no further report.
func TestPendingEndRetryBeforePut(t *testing.T) {
	h, st, id := pendingEnd(t)
	h.waitTimer()
	st.n.Store(0) // the retry's delete succeeds
	h.holdLife()
	h.clk.Advance(30 * time.Second) // the retry queues first
	time.Sleep(100 * time.Millisecond)
	put, _ := async(func() *gen.ProblemDetails {
		_, pd := h.m.UpdateRaw(context.Background(), id, body(periodic10, `, "evtReq": {"maxReportNbr": 3}`))
		return pd
	})
	h.releaseLife()
	pd := <-put
	time.Sleep(100 * time.Millisecond)
	t.Logf("retry queued before the PUT: PUT %d; held %v, stored %v", code(pd), h.held(id), h.stored(id))
	if code(pd) != http.StatusNotFound {
		t.Errorf("PUT %d, want 404 (the retry applied the end first)", code(pd))
	}
	if h.held(id) || h.stored(id) {
		t.Error("the subscription survived its applied end")
	}
	for range 3 {
		h.tick(10 * time.Second)
	}
	if n := h.notif.count(); n != 1 {
		t.Errorf("%d notifications for maxReportNbr 1", n)
	}
}

// TestPendingEndDeleteQueuedBeforeRetry: the consumer's DELETE runs before the retry: 204; the
// retry is superseded (no second delete), nothing is left.
func TestPendingEndDeleteQueuedBeforeRetry(t *testing.T) {
	h, st, id := pendingEnd(t)
	h.waitTimer()
	st.n.Store(0) // deletes succeed from here
	failed := st.attempts.Load()
	h.holdLife()
	del, _ := async(func() *gen.ProblemDetails { return h.m.Delete(context.Background(), id) })
	h.clk.Advance(30 * time.Second)
	time.Sleep(100 * time.Millisecond)
	h.releaseLife()
	pd := <-del
	time.Sleep(100 * time.Millisecond)
	t.Logf("DELETE queued before the retry: %d (0 = 204); held %v, stored %v; delete attempts %d", code(pd), h.held(id), h.stored(id), st.attempts.Load())
	if pd != nil {
		t.Errorf("DELETE %d, want 204", code(pd))
	}
	if h.held(id) || h.stored(id) {
		t.Error("the subscription is still there")
	}
	if n := st.attempts.Load() - failed; n != 1 {
		t.Errorf("%d delete attempts after the DELETE was queued, want 1 (the DELETE; the retry superseded)", n)
	}
	if again := h.m.Delete(context.Background(), id); code(again) != http.StatusNotFound {
		t.Errorf("a second DELETE: %d, want 404", code(again))
	}
}

// TestPendingEndDoesNotDelayOthers: one subscription's end fails for ever; another, periodic
// every 10 s, is reported at every period.
func TestPendingEndDoesNotDelayOthers(t *testing.T) {
	h, _, ended := pendingEnd(t)
	other, _ := h.create(body(periodic10, ""))
	for i := 1; i <= 5; i++ {
		h.tick(10 * time.Second)
		h.waitNotifications(1 + i)
	}
	per := perSubscription(h.notif)
	if per[ended] != 1 || per[other] != 5 {
		t.Errorf("FINDING: notifications per subscription %v, want 1 for the pending end and 5 for the other", per)
	}
	t.Logf("notifications per subscription %v (5 periods); pending end held %v", per, h.held(ended))
}

// TestPendingEndMeetsExpiry: maxReportNbr reached and monDur passed while the end is pending:
// one end is applied, once.
func TestPendingEndMeetsExpiry(t *testing.T) {
	h, st := failingEndStore(t, 1)
	h.run()
	id, _ := h.create(body(periodic10, `, "evtReq": {"maxReportNbr": 1, "monDur": "`+t0.Add(15*time.Second).Format(time.RFC3339)+`"}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	for range 3 {
		h.tick(10 * time.Second)
	}
	time.Sleep(50 * time.Millisecond)
	t.Logf("pending end and monDur: delete attempts %d; held %v, stored %v; %d notification(s)", st.attempts.Load(), h.held(id), h.stored(id), h.notif.count())
	if h.held(id) || h.stored(id) {
		t.Error("not ended")
	}
	if n := st.attempts.Load(); n != 2 {
		t.Errorf("%d delete attempts, want 2 (the failed end, then one retry)", n)
	}
	if h.notif.count() != 1 {
		t.Errorf("%d notifications", h.notif.count())
	}
}

// TestPendingEndAcrossRestart: maxReportNbr 1 is reached and every delete fails until the NWDAF
// restarts. After the restart (the store works again) the subscription must not report again.
func TestPendingEndAcrossRestart(t *testing.T) {
	h, _, id := pendingEnd(t)
	h.stop()
	<-h.m.Done()

	h2 := &harness{t: t, eng: h.eng, notif: newNotifier(), clk: h.clk, store: h.store}
	h2.m = h2.newManager() // the plain store: deletes work again
	h2.run()
	for range 3 {
		h2.tick(10 * time.Second)
	}
	time.Sleep(50 * time.Millisecond)
	t.Logf("after a restart with the end pending: %d further notification(s); held %v, stored %v", h2.notif.count(), h2.held(id), h2.stored(id))
	if n := h2.notif.count(); n != 0 {
		t.Errorf("FINDING: maxReportNbr 1 was reached before the restart; %d further report(s) after it", n)
	}
	if h2.held(id) || h2.stored(id) {
		t.Error("the ended subscription was loaded again")
	}
}

// perSubscription counts the notifications received per subscription ID.
func perSubscription(n *fakeNotifier) map[string]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string]int{}
	for _, body := range n.got {
		for _, x := range body {
			out[x.SubscriptionId]++
		}
	}
	return out
}
