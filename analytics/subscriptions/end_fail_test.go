// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// An end the NWDAF decided (maxReportNbr reached, the consumer answered 404) whose store delete
// fails: the subscription must not be notified again, and the end must be retried until it is
// applied.

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// failDeletes fails the first n Deletes.
type failDeletes struct {
	store.NBSubscriptions
	n        atomic.Int64
	attempts atomic.Int64
}

func (f *failDeletes) Delete(ctx context.Context, id string, rev int64) error {
	f.attempts.Add(1)
	if f.n.Add(-1) >= 0 {
		return errors.New("injected delete failure")
	}
	return f.NBSubscriptions.Delete(ctx, id, rev)
}

func failingEndHarness(t *testing.T, fails int64) *harness {
	h, _ := failingEndStore(t, fails)
	return h
}

func failingEndStore(t *testing.T, fails int64) (*harness, *failDeletes) {
	t.Helper()
	h := newHarness(t)
	st := &failDeletes{NBSubscriptions: h.store.NBSubscriptions()}
	st.n.Store(fails)
	h.m = New(Options{
		Store: st, Engines: analytics.NewSet(h.eng), Notifier: h.notif, Clock: h.clk, NewID: h.m.o.NewID,
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 2,
		StoreTimeout: time.Second,
	})
	return h, st
}

// TestEndFailedMaxReports: maxReportNbr 1; the delete after the last report fails once.
func TestEndFailedMaxReports(t *testing.T) {
	h := failingEndHarness(t, 1)
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 1}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	for range 3 {
		h.tick(10 * time.Second)
	}
	time.Sleep(50 * time.Millisecond)
	t.Logf("maxReportNbr 1, first delete failed: %d notification(s); held %v, stored %v", h.notif.count(), h.held(id), h.stored(id))
	if n := h.notif.count(); n != 1 {
		t.Errorf("FINDING: %d notifications for maxReportNbr 1 (the end's delete failed once)", n)
	}
	if h.held(id) || h.stored(id) {
		t.Error("the end was not retried: the subscription is still there")
	}
}

// TestEndFailedConsumer404: the consumer answers 404; the delete fails once. The consumer must
// not be notified again.
func TestEndFailedConsumer404(t *testing.T) {
	h := failingEndHarness(t, 1)
	h.notif.status = http.StatusNotFound
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, ""))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	for range 3 {
		h.tick(10 * time.Second)
	}
	time.Sleep(50 * time.Millisecond)
	t.Logf("consumer 404, first delete failed: %d notification(s); held %v, stored %v", h.notif.count(), h.held(id), h.stored(id))
	if n := h.notif.count(); n != 1 {
		t.Errorf("FINDING: the consumer answered 404 and was notified %d times", n)
	}
	if h.held(id) || h.stored(id) {
		t.Error("the end was not retried: the subscription is still there")
	}
}

// TestEndFailedThenPut: the end's delete keeps failing (the end stays pending); a PUT then renews
// the subscription (a new version). The PUT supersedes the pending end: the new version is kept
// and reports again.
func TestEndFailedThenPut(t *testing.T) {
	h := failingEndHarness(t, 1000)
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 1}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	time.Sleep(50 * time.Millisecond)
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 2}`)); pd != nil {
		t.Fatalf("PUT after a failed end: %d %s", code(pd), deref(pd.Detail))
	}
	h.tick(10 * time.Second)
	h.waitNotifications(2)
	t.Logf("after the PUT: %d notification(s); held %v", h.notif.count(), h.held(id))
	if !h.held(id) {
		t.Error("the renewed subscription was ended by the old version's pending end")
	}
}

// TestEndPendingRetryIsPaced: the end's delete fails every time. The pending end is retried at
// the scheduler's normal pace (about once per evaluation interval), not in a busy loop.
func TestEndPendingRetryIsPaced(t *testing.T) {
	h, st := failingEndStore(t, 1_000_000)
	h.run()
	h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 1}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	time.Sleep(200 * time.Millisecond) // real time: a busy loop would make thousands of attempts
	early := st.attempts.Load()
	for range 4 {
		h.tick(30 * time.Second)
	}
	n := st.attempts.Load()
	t.Logf("permanent delete failure: %d attempt(s) in 200 ms of real time, %d after 4 evaluation intervals; %d notification(s)", early, n, h.notif.count())
	if early > 5 || n > 12 {
		t.Errorf("FINDING: the pending end is retried in a busy loop (%d, then %d attempts)", early, n)
	}
	if h.notif.count() != 1 {
		t.Errorf("%d notifications for maxReportNbr 1", h.notif.count())
	}
}
