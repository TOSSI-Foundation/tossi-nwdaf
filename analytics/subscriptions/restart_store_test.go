// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// Repeated restarts while the store fails. TS 23.502 V18.14.0 Table
// 4.15.1-1: the event subscription "ceases to exist" after maxReportNbr reports, so no restart may
// lead to more. TS 29.500 V18.10.0 clause 6.2.3: after a 404 the producer "should not keep on
// sending notification requests".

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

// flakyStore fails Update and/or Delete while the corresponding flag is set.
type flakyStore struct {
	store.NBSubscriptions
	failUpdate, failDelete atomic.Bool
}

var errInjected = errors.New("injected store failure")

func (f *flakyStore) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	if f.failUpdate.Load() {
		return store.NBSubscription{}, errInjected
	}
	return f.NBSubscriptions.Update(ctx, next)
}

func (f *flakyStore) Delete(ctx context.Context, id string, rev int64) error {
	if f.failDelete.Load() {
		return errInjected
	}
	return f.NBSubscriptions.Delete(ctx, id, rev)
}

// life is one NWDAF process lifetime on the shared store, clock and notifier.
func (h *harness) life(st store.NBSubscriptions) (stop func()) {
	h.m = New(Options{
		Store: st, Engines: analytics.NewSet(h.eng), Notifier: h.notif, Clock: h.clk, NewID: h.m.o.NewID,
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 2,
		StoreTimeout: time.Second,
	})
	ctx, cancel := context.WithCancel(context.Background())
	go h.m.Run(ctx)
	h.waitTimer()
	m := h.m
	return func() { cancel(); <-m.Done() }
}

// ticks advances n periods of 10 s, letting each settle.
func (h *harness) ticks(n int) {
	for range n {
		h.tick(10 * time.Second)
	}
	time.Sleep(30 * time.Millisecond)
}

// TestRestartsNeverExceedMaxReports: maxReportNbr 3. For every combination of failing Update and
// Delete (from after the first report until the end), with 1 or 3 restarts while the store fails,
// then the store repaired and one more lifetime: never more than 3 notifications in total.
func TestRestartsNeverExceedMaxReports(t *testing.T) {
	for _, c := range []struct {
		name                string
		failUpdate, failDel bool
		restarts            int
	}{
		{"update fails", true, false, 1},
		{"delete fails", false, true, 1},
		{"both fail", true, true, 1},
		{"update fails, 3 restarts", true, false, 3},
		{"both fail, 3 restarts", true, true, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			st := &flakyStore{NBSubscriptions: h.store.NBSubscriptions()}
			stop := h.life(st)
			h.create(body(periodic10, `, "evtReq": {"maxReportNbr": 3}`))
			h.ticks(1)
			h.waitNotifications(1)
			st.failUpdate.Store(c.failUpdate)
			st.failDelete.Store(c.failDel)
			h.ticks(4)
			for range c.restarts {
				stop()
				stop = h.life(st)
				h.ticks(4)
			}
			st.failUpdate.Store(false)
			st.failDelete.Store(false)
			stop()
			stop = h.life(st)
			h.ticks(4)
			stop()
			t.Logf("%s: %d notification(s) for maxReportNbr 3", c.name, h.notif.count())
			if n := h.notif.count(); n > 3 {
				t.Errorf("FINDING: %d notifications for maxReportNbr 3", n)
			}
		})
	}
}

// TestConsumerGoneAcrossRestarts: the consumer answers 404 and the end's delete fails. After any
// number of restarts the consumer is not notified again (Update still works: the end can be
// recorded).
func TestConsumerGoneAcrossRestarts(t *testing.T) {
	h := newHarness(t)
	st := &flakyStore{NBSubscriptions: h.store.NBSubscriptions()}
	stop := h.life(st)
	id, _ := h.create(body(periodic10, ""))
	h.notif.status = http.StatusNotFound
	st.failDelete.Store(true)
	h.ticks(1)
	h.waitNotifications(1)
	h.ticks(3)
	for range 3 {
		stop()
		stop = h.life(st)
		h.ticks(3)
	}
	stop()
	t.Logf("404, delete failing, 3 restarts: %d notification(s); stored %v", h.notif.count(), h.stored(id))
	if n := h.notif.count(); n != 1 {
		t.Errorf("FINDING: the consumer answered 404 and was notified %d times across restarts", n)
	}
}

// TestConsumerGoneStoreDown: the consumer answers 404 while the store fails entirely. Nothing can
// be recorded; this test documents what remains: at most one further notification per restart
// while the store stays down, none once it is back.
func TestConsumerGoneStoreDown(t *testing.T) {
	h := newHarness(t)
	st := &flakyStore{NBSubscriptions: h.store.NBSubscriptions()}
	stop := h.life(st)
	id, _ := h.create(body(periodic10, ""))
	h.notif.status = http.StatusNotFound
	st.failDelete.Store(true)
	st.failUpdate.Store(true)
	h.ticks(1)
	h.waitNotifications(1)
	h.ticks(3)
	stop()
	stop = h.life(st)
	h.ticks(3)
	st.failDelete.Store(false)
	st.failUpdate.Store(false)
	h.ticks(3)
	stop()
	stop = h.life(st)
	h.ticks(3)
	stop()
	t.Logf("404, store down, one restart, then the store back and a second restart: %d notification(s); stored %v", h.notif.count(), h.stored(id))
	if n := h.notif.count(); n > 2 {
		t.Errorf("%d notifications: more than one per restart while the store was down", n)
	}
	if h.stored(id) {
		t.Error("the record survived after the store came back")
	}
}
