// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package subscriptions

// Defect N2 (V1 readiness review): after an NWDAF restart, a stored subscription must not be
// answered 404 before the manager has loaded it. A DELETE answered 404 in that window left the
// subscription alive.

import (
	"context"
	"net/http"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestBeforeLoadIsUnavailable: a restarted manager that has not loaded the store answers PUT and
// DELETE of a stored subscription 503 (TS 29.500: the service is temporarily unavailable), and
// keeps the record; once loaded, the DELETE succeeds, and an unknown ID is 404.
func TestBeforeLoadIsUnavailable(t *testing.T) {
	h := newHarness(t)
	raw := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, "")
	id, _ := h.create(raw)

	// A restart: a new manager on the same store, not yet run.
	h.m = h.newManager()
	if _, pd := h.m.UpdateRaw(context.Background(), id, raw); statusOf(pd) != http.StatusServiceUnavailable {
		t.Errorf("PUT before load: status %d, want 503", statusOf(pd))
	}
	if pd := h.m.Delete(context.Background(), id); statusOf(pd) != http.StatusServiceUnavailable {
		t.Errorf("DELETE before load: status %d, want 503", statusOf(pd))
	}
	if _, err := h.store.NBSubscriptions().Get(context.Background(), id); err != nil {
		t.Fatalf("the stored subscription is gone before load: %v", err)
	}

	h.run()
	if pd := h.m.Delete(context.Background(), id); pd != nil {
		t.Errorf("DELETE after load: status %d", statusOf(pd))
	}
	if pd := h.m.Delete(context.Background(), "unknown"); statusOf(pd) != http.StatusNotFound {
		t.Errorf("DELETE of an unknown ID after load: status %d, want 404", statusOf(pd))
	}
}

// statusOf is the status of a ProblemDetails, 0 for none.
func statusOf(pd *gen.ProblemDetails) int {
	if pd == nil || pd.Status == nil {
		return 0
	}
	return *pd.Status
}
