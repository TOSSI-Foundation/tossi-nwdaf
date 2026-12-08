// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// Store writes whose outcome is unknown. The store contract (internal/store:
// ErrUnknownOutcome, and the mongo Update's ErrConflict after a retried write that had already
// been applied) leaves it to the caller to read again. A write that landed although the call
// failed must not leave the subscription with a stale revision (every later write then conflicts:
// no report is ever sent again and every PUT is answered 500), and the count of reports must
// survive the failure paths so that no restart leads to more than maxReportNbr reports
// (TS 23.502 V18.14.0 Table 4.15.1-1).

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// ambiguousStore applies the next armed write and then reports it as failed with err (the
// mongo store's ErrUnknownOutcome, or the ErrConflict of a retried write already applied).
// failGet makes the next armed number of Gets fail (the read-back is not possible either).
type ambiguousStore struct {
	store.NBSubscriptions
	updates, creates atomic.Int64 // armed writes
	failGets         atomic.Int64
	err              error
	// failReports: Updates whose stored count equals this value fail before being applied
	// (-1: none).
	failReports atomic.Int64
}

func newAmbiguous(st store.NBSubscriptions, err error) *ambiguousStore {
	a := &ambiguousStore{NBSubscriptions: st, err: err}
	a.failReports.Store(-1)
	return a
}

func (a *ambiguousStore) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	if n := a.failReports.Load(); n >= 0 {
		var r record
		if json.Unmarshal(next.Body, &r) == nil && int64(r.Reports) == n {
			return store.NBSubscription{}, errInjected
		}
	}
	out, err := a.NBSubscriptions.Update(ctx, next)
	if err == nil && a.updates.Add(-1) >= 0 {
		return store.NBSubscription{}, a.err
	}
	return out, err
}

func (a *ambiguousStore) Create(ctx context.Context, n store.NBSubscription) (store.NBSubscription, error) {
	out, err := a.NBSubscriptions.Create(ctx, n)
	if err == nil && a.creates.Add(-1) >= 0 {
		return store.NBSubscription{}, a.err
	}
	return out, err
}

func (a *ambiguousStore) Get(ctx context.Context, id string) (store.NBSubscription, error) {
	if a.failGets.Add(-1) >= 0 {
		return store.NBSubscription{}, store.ErrUnavailable
	}
	return a.NBSubscriptions.Get(ctx, id)
}

func storedReports(t *testing.T, h *harness, id string) int {
	t.Helper()
	rec, err := h.store.NBSubscriptions().Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var r record
	if err := json.Unmarshal(rec.Body, &r); err != nil {
		t.Fatal(err)
	}
	return r.Reports
}

// TestAmbiguousWriteAheadDoesNotWedge: the write-ahead of the first report is applied but
// answered as failed. The subscription keeps reporting, its count stays exact, and a PUT works.
func TestAmbiguousWriteAheadDoesNotWedge(t *testing.T) {
	for _, c := range []struct {
		name     string
		err      error
		failGets int64 // read-backs that fail as well
	}{
		{"unknown outcome, read back", store.ErrUnknownOutcome, 0},
		{"conflict of an applied retry, read back", store.ErrConflict, 0},
		{"unknown outcome, read-back fails too", store.ErrUnknownOutcome, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			st := newAmbiguous(h.store.NBSubscriptions(), c.err)
			stop := h.life(st)
			defer func() { stop() }()
			id, _ := h.create(body(periodic10, `, "evtReq": {"maxReportNbr": 5}`))
			st.updates.Store(1)
			st.failGets.Store(c.failGets)
			h.ticks(4)
			if n := h.notif.count(); n < 2 {
				t.Fatalf("FINDING: %d report(s) after one ambiguous write: the stale revision blocks every later write", n)
			}
			if got, n := storedReports(t, h, id), h.notif.count(); got != n {
				t.Errorf("stored count %d, %d delivered", got, n)
			}
			if _, pd := h.m.UpdateRaw(context.Background(), id, body(periodic10, "")); pd != nil {
				t.Errorf("FINDING: PUT after an ambiguous write: %d %s", statusOf(pd), deref(pd.Detail))
			}
		})
	}
}

// TestAmbiguousPutApplied: a PUT whose store write is applied but answered as failed is answered
// as applied (200) when the read-back shows the new request; memory and store then agree.
func TestAmbiguousPutApplied(t *testing.T) {
	h := newHarness(t)
	st := newAmbiguous(h.store.NBSubscriptions(), store.ErrUnknownOutcome)
	stop := h.life(st)
	defer func() { stop() }()
	id, _ := h.create(body(periodic10, ""))
	st.updates.Store(1)
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(periodic10, `, "notifCorrId": "corr-2"`)); pd != nil {
		t.Fatalf("FINDING: applied PUT answered %d", statusOf(pd))
	}
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(periodic10, "")); pd != nil {
		t.Fatalf("later PUT: %d", statusOf(pd))
	}
}

// TestAmbiguousCreate: a create whose store write is applied but answered as failed is answered
// 201 with the stored ID (the read-back shows it), so no stored subscription exists whose ID the
// consumer never received. When the read-back shows nothing, 500 and nothing is held.
func TestAmbiguousCreate(t *testing.T) {
	h := newHarness(t)
	st := newAmbiguous(h.store.NBSubscriptions(), store.ErrUnknownOutcome)
	stop := h.life(st)
	defer func() { stop() }()
	st.creates.Store(1)
	id, _, pd := h.m.CreateRaw(context.Background(), body(periodic10, ""))
	if pd != nil {
		all, err := h.store.NBSubscriptions().List(context.Background())
		t.Fatalf("FINDING: create answered %d although %d record(s) were stored (%v)", statusOf(pd), len(all), err)
	}
	if !h.stored(id) || !h.held(id) {
		t.Fatal("created subscription not stored and held")
	}
}

// TestRevertKeepsReportCount: a staged update whose engine refuses after a successful dry run is
// reverted in the store; the revert keeps the number of reports already sent.
func TestRevertKeepsReportCount(t *testing.T) {
	h := newHarness(t)
	eng := &lyingEngine{fakeEngine: h.eng, refuse: map[int64]bool{2: true, 3: true}}
	h.m = New(Options{Store: h.store.NBSubscriptions(), Engines: analytics.NewSet(eng), Notifier: h.notif, Clock: h.clk, MinPeriod: h.m.o.MinPeriod})
	id, _ := h.create(stagedBody)
	h.m.mu.Lock()
	h.m.subs[id].reports = 2 // two reports sent
	h.m.mu.Unlock()
	updated := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 120}`, "")
	if _, pd := h.m.UpdateRaw(context.Background(), id, updated); statusOf(pd) != http.StatusInternalServerError {
		t.Fatalf("update: %d, want 500", statusOf(pd))
	}
	if got := storedReports(t, h, id); got != 2 {
		t.Errorf("FINDING: reverted record holds %d reports, 2 were sent (a restart allows them again)", got)
	}
}

// TestCountRestoredAfterStoreRecovers: a report that is not delivered while the put-back of its
// write-ahead count fails is retried once the store works again, so a later restart does not lose
// a report.
func TestCountRestoredAfterStoreRecovers(t *testing.T) {
	h := newHarness(t)
	st := newAmbiguous(h.store.NBSubscriptions(), nil)
	stop := h.life(st)
	defer func() { stop() }()
	id, _ := h.create(body(periodic10, `, "evtReq": {"maxReportNbr": 3}`))
	h.ticks(1)
	h.waitNotifications(1)
	h.notif.mu.Lock()
	h.notif.status = http.StatusInternalServerError
	h.notif.mu.Unlock()
	st.failReports.Store(1) // the put-back to 1 fails
	h.ticks(1)
	if got := storedReports(t, h, id); got != 2 {
		t.Fatalf("precondition: stored %d, want the write-ahead 2", got)
	}
	st.failReports.Store(-1)
	h.m.expire(context.Background(), h.clk.Now())
	if got := storedReports(t, h, id); got != 1 {
		t.Errorf("FINDING: stored count %d after the store recovered, 1 delivered (a restart loses a report)", got)
	}
}
