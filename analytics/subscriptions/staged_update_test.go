// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// The defensive branch of the staged update. An engine whose
// dry run (CanReplace) says yes but whose Activate then refuses must leave the subscription as it
// was: 500, the old engine state held, and the store put back to the old request.

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

type lyingEngine struct {
	*fakeEngine
	calls   atomic.Int64 // Activate calls
	refuse  map[int64]bool
	holders atomic.Int64
}

func (l *lyingEngine) Activate(analytics.Query) (func(), *gen.InvalidParam) {
	n := l.calls.Add(1)
	if l.refuse[n] {
		return nil, &gen.InvalidParam{Param: "x"}
	}
	l.holders.Add(1)
	var done atomic.Bool
	return func() {
		if done.CompareAndSwap(false, true) {
			l.holders.Add(-1)
		}
	}, nil
}

func (l *lyingEngine) CanReplace(_, _ []analytics.Query) (bool, int, *gen.InvalidParam) {
	return true, -1, nil
}

func TestStagedUpdateDryRunDisagrees(t *testing.T) {
	h := newHarness(t)
	// Activate calls: 1 create; 2 make-before-break (refused); 3 replace's activate (refused);
	// 4 replace takes the old state again.
	eng := &lyingEngine{fakeEngine: h.eng, refuse: map[int64]bool{2: true, 3: true}}
	h.m = New(Options{Store: h.store.NBSubscriptions(), Engines: analytics.NewSet(eng), Notifier: h.notif, Clock: h.clk, MinPeriod: h.m.o.MinPeriod})
	id, _ := h.create(stagedBody)
	updated := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 120}`, "")
	_, pd := h.m.UpdateRaw(context.Background(), id, updated)
	if statusOf(pd) != http.StatusInternalServerError {
		t.Fatalf("update: %d, want 500", statusOf(pd))
	}
	if n := eng.holders.Load(); n != 1 {
		t.Errorf("engine state held %d times, want 1 (the old state)", n)
	}
	rec, err := h.store.NBSubscriptions().Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var r record
	if err := json.Unmarshal(rec.Body, &r); err != nil {
		t.Fatal(err)
	}
	var got, want any
	if json.Unmarshal(r.Request, &got) != nil || json.Unmarshal(stagedBody, &want) != nil {
		t.Fatal("unreadable request")
	}
	if g, w := mustJSON(t, got), mustJSON(t, want); g != w {
		t.Errorf("store not put back to the old request: %s", g)
	}
	// The subscription still works: a later update succeeds (its revision is current).
	if _, pd := h.m.UpdateRaw(context.Background(), id, updated); pd != nil {
		t.Errorf("later update: %d %s", statusOf(pd), deref(pd.Detail))
	}
}

var stagedBody = body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, "")

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
