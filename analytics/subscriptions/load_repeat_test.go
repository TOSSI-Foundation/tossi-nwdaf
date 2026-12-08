// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

import (
	"context"
	"testing"
	"time"
)

// TestLifecycleRepeatedLoad: a second Load (a retry after a partial failure, or a test calling it again)
// keeps every held subscription as it is (same object, same revision and version, state kept),
// adds nothing twice, and does not bring back one deleted in between.
func TestLifecycleRepeatedLoad(t *testing.T) {
	h := newHarness(t)
	a, _ := h.create(periodic60)
	b, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 120}`, ""))
	h.m = h.newManager() // a restart on the same store
	for i := range 3 {
		if err := h.m.Load(context.Background()); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if pd := h.m.Delete(context.Background(), b); pd != nil {
				t.Fatalf("delete: %d", code(pd))
			}
		}
	}
	h.m.mu.Lock()
	sa := h.m.subs[a]
	n := len(h.m.subs)
	h.m.mu.Unlock()
	if n != 1 || sa == nil {
		t.Fatalf("after three loads and a DELETE: %d held, want only %s", n, a)
	}
	before := *sa
	if err := h.m.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.m.mu.Lock()
	same := h.m.subs[a] == sa && sa.rev == before.rev && sa.version == before.version
	h.m.mu.Unlock()
	if !same {
		t.Error("a repeated load replaced or changed a held subscription")
	}
	h.run() // Run loads once more
	h.tick(60 * time.Second)
	h.waitNotifications(1)
	if h.notif.count() != 1 {
		t.Errorf("%d notifications after 60 s, want 1 (only %s)", h.notif.count(), a)
	}
}
