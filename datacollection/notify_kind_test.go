// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestNotifyDecodesPerKind: Notify decodes with the kind's own notification type. A body that is
// not of that type returns the decoding error and counts nothing (the callback answers it as a
// body it could not read); a kind the manager does not have is 404; a decodable body follows the
// rules of AmfNotification / SmfNotification.
func TestNotifyDecodesPerKind(t *testing.T) {
	h := start(t, setup{})
	ctx := context.Background()
	var typeErr *json.UnmarshalTypeError
	for _, tc := range []struct {
		kind  store.Kind
		raw   string
		field string
	}{
		{store.KindAMFEventExposure, `{"notifyCorrelationId":5}`, "notifyCorrelationId"},
		// notifId is a string in the SMF type: a number does not decode.
		{store.KindSMFEventExposure, `{"notifId":5,"eventNotifs":[]}`, "notifId"},
		{store.KindSMFEventExposure, `[]`, ""},
	} {
		pd, err := h.m.Notify(ctx, tc.kind, "c", []byte(tc.raw))
		if pd != nil || !errors.As(err, &typeErr) || typeErr.Field != tc.field {
			t.Errorf("%s %s: %+v, %v; want the decoding error of field %q", tc.kind, tc.raw, pd, err, tc.field)
		}
	}
	if got := h.rec.get(h.rec.notifs); len(got) != 0 {
		t.Errorf("undecodable bodies were counted: %v", got)
	}
	if pd, err := h.m.Notify(ctx, "UDM_EE", "c", []byte(`{}`)); err != nil || pd == nil || *pd.Status != http.StatusNotFound {
		t.Errorf("unknown kind: %+v, %v; want 404", pd, err)
	}
	if pd, err := h.m.Notify(ctx, store.KindSMFEventExposure, "c", []byte(`{"notifId":"c"}`)); err != nil || pd == nil ||
		*pd.Status != http.StatusBadRequest || *pd.Cause != problem.MandatoryIEMissing {
		t.Errorf("SMF without eventNotifs: %+v, %v; want 400 MANDATORY_IE_MISSING", pd, err)
	}
	if got := h.rec.get(h.rec.notifs); len(got) != 1 || got["SMF_EE/invalid"] != 1 {
		t.Errorf("counts %v, want only SMF_EE/invalid 1", got)
	}
}
