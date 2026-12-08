// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// The scheduler's own store writes: the report count (persistReports, only with
// maxReportNbr) and the end of a subscription the NWDAF decides (maxReportNbr reached, the
// consumer dropped, monDur), each racing a consumer's PUT. The store holds one operation at a
// fixed point, so each interleaving is deterministic.

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// hookStore holds the first Update whose body matches updateMatch after it is applied, and the
// first Delete before it is applied, until release is closed (at most 2 s).
type hookStore struct {
	store.NBSubscriptions
	updateMatch        string
	holdDelete         bool
	uOnce, dOnce       sync.Once
	committed, deleted chan struct{}
	release            chan struct{}
}

func newHookStore(inner store.NBSubscriptions) *hookStore {
	return &hookStore{NBSubscriptions: inner, committed: make(chan struct{}), deleted: make(chan struct{}), release: make(chan struct{})}
}

func (s *hookStore) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	out, err := s.NBSubscriptions.Update(ctx, next)
	if s.updateMatch != "" && err == nil && strings.Contains(string(next.Body), s.updateMatch) {
		first := false
		s.uOnce.Do(func() { first = true })
		if first {
			close(s.committed)
			within(s.release, 2*time.Second)
		}
	}
	return out, err
}

func (s *hookStore) Delete(ctx context.Context, id string, rev int64) error {
	if s.holdDelete {
		first := false
		s.dOnce.Do(func() { first = true })
		if first {
			close(s.deleted)
			within(s.release, 2*time.Second)
		}
	}
	return s.NBSubscriptions.Delete(ctx, id, rev)
}

// hookHarness: a manager on a hook store, StoreTimeout 1 s.
func hookHarness(t *testing.T, cfg func(*hookStore)) (*harness, *hookStore) {
	t.Helper()
	h := newHarness(t)
	hs := newHookStore(h.store.NBSubscriptions())
	if cfg != nil {
		cfg(hs)
	}
	h.m = New(Options{
		Store: hs, Engines: analytics.NewSet(h.eng), Notifier: h.notif, Clock: h.clk, NewID: h.m.o.NewID,
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 2,
		StoreTimeout: time.Second,
	})
	return h, hs
}

func (h *harness) held(id string) bool { return contains(h.m.Subscriptions(), id) }

func (h *harness) stored(id string) bool {
	_, err := h.store.NBSubscriptions().Get(context.Background(), id)
	return err == nil
}

// TestLifecycleReportCountDuringPut: the report count is written (maxReportNbr 5) and, before the
// manager has taken the new revision, a PUT arrives. The PUT must not fail with a revision
// conflict the consumer did not cause.
func TestLifecycleReportCountDuringPut(t *testing.T) {
	h, hs := hookHarness(t, func(s *hookStore) { s.updateMatch = `"reports":1` })
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 5}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	if !within(hs.committed, 2*time.Second) {
		t.Fatal("the report count was not written")
	}
	updated := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}`, `, "evtReq": {"maxReportNbr": 5}`)
	put, _ := async(func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), id, updated); return pd })
	close(hs.release)
	pd := <-put
	t.Logf("PUT while the report count was being stored: %d (0 = 200)", code(pd))
	if pd != nil {
		t.Errorf("FINDING: the PUT got %d %s (the NWDAF's own report-count write made its revision stale)", code(pd), deref(pd.Detail))
	}
	if pd := func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), id, updated); return pd }(); pd != nil {
		t.Errorf("a later PUT: %d", code(pd))
	}
}

// TestLifecycleEndThenPut: the NWDAF ends a subscription (maxReportNbr 1 reached) and its store delete
// is under way when a PUT arrives. Either the end wins (the PUT gets 404) or the PUT wins (200
// and the subscription is kept); a 200 for a subscription that is then deleted is a lost update.
func TestLifecycleEndThenPut(t *testing.T) {
	h, hs := hookHarness(t, func(s *hookStore) { s.holdDelete = true })
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 1}`))
	h.tick(10 * time.Second)
	h.waitNotifications(1)
	if !within(hs.deleted, 2*time.Second) {
		t.Fatal("the end was not started")
	}
	updated := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}`, `, "evtReq": {"maxReportNbr": 3}`)
	put, _ := async(func() *gen.ProblemDetails { _, pd := h.m.UpdateRaw(context.Background(), id, updated); return pd })
	close(hs.release)
	pd := <-put
	time.Sleep(50 * time.Millisecond)
	t.Logf("PUT during the end: %d (0 = 200); held %v, stored %v", code(pd), h.held(id), h.stored(id))
	switch {
	case pd == nil && (!h.held(id) || !h.stored(id)):
		t.Error("FINDING: a PUT answered 200 while the NWDAF ended the subscription; the updated subscription is gone (lost update)")
	case pd != nil && code(pd) != http.StatusNotFound:
		t.Errorf("PUT %d, want 200 or 404", code(pd))
	case pd != nil && (h.held(id) || h.stored(id)):
		t.Error("PUT 404 but the subscription is still there")
	}
}
