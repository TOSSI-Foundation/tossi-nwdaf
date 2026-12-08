// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// A request whose events are all valid but none is provided by this NWDAF is not a semantically
// incorrect mandatory IE: 400 UNSPECIFIED_MSG_FAILURE (TS 29.500 V18.10.0 Table 5.2.7.2-1 NOTE 2).
// A semantically incorrect mandatory IE keeps MANDATORY_IE_INCORRECT.

import (
	"context"
	"net/http"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

func TestAllEventsNotProvidedCause(t *testing.T) {
	h := newHarness(t)
	notProvided := body(`{"event": "UE_MOBILITY", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, "")
	_, _, pd := h.m.CreateRaw(context.Background(), notProvided)
	if pd == nil || deref(pd.Status) != http.StatusBadRequest || deref(pd.Cause) != problem.UnspecifiedMsgFailure {
		t.Fatalf("POST, no event provided: %+v, want 400 %s", pd, problem.UnspecifiedMsgFailure)
	}
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, ""))
	if _, upd := h.m.UpdateRaw(context.Background(), id, notProvided); upd == nil || deref(upd.Cause) != problem.UnspecifiedMsgFailure {
		t.Errorf("PUT, no event provided: %+v, want %s", upd, problem.UnspecifiedMsgFailure)
	}
	// A semantically incorrect mandatory IE (repetitionPeriod of a PERIODIC event below the minimum).
	_, _, pd = h.m.CreateRaw(context.Background(), body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 5}`, ""))
	if pd == nil || deref(pd.Cause) != problem.MandatoryIEIncorrect {
		t.Errorf("incorrect mandatory IE: %+v, want %s", pd, problem.MandatoryIEIncorrect)
	}
}
