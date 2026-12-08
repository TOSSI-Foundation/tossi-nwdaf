// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package contract

// Extensible enumeration values: an evtReq.notifMethod value the pinned enumeration does not
// define is ignored (TS 29.500 V18.10.0 clause 6.6.2): 201 as without it, and the answer, which
// must conform to the YAML, does not claim it. A value of the wrong type is still a malformed
// message.

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

func TestUnknownNotifMethodSubscription(t *testing.T) {
	f := newNFLoadFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	go f.mgr.Run(ctx)
	t.Cleanup(func() { cancel(); <-f.mgr.Done() })
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	collection := evRoot + subscriptionsTemplate
	individual := collection + "/3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c"
	sub := func(evtReq string) string {
		return `{"eventSubscriptions": [{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "tgtUe": {"anyUe": true}, "nfTypes": ["AMF"]}],` +
			` "notificationURI": "` + notifyTo + `", "notifCorrId": "c1", "evtReq": ` + evtReq + `}`
	}
	send := func(method, target, tmpl, body string) (int, []byte) {
		w := f.serve(t, method, target, body)
		in := yamlInput(t, spec.NnwdafEvents, tmpl, method, target, jsonCT, body)
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Errorf("%s: the answer does not conform: %v\n%s", method, err, w.Body)
		}
		return w.Code, w.Body.Bytes()
	}
	for _, v := range []string{"SOME_FUTURE_METHOD", "THRESHOLD"} {
		code, out := send(http.MethodPost, collection, subscriptionsTemplate, sub(`{"notifMethod": "`+v+`"}`))
		t.Logf("POST notifMethod %s: %d", v, code)
		if code != http.StatusCreated {
			t.Errorf("FINDING: POST notifMethod %s: %d %s, want 201", v, code, out)
			continue
		}
		if strings.Contains(string(out), v) {
			t.Errorf("POST notifMethod %s: the ignored value is echoed: %s", v, out)
		}
		code, out = send(http.MethodPut, individual, subscriptionTemplate, sub(`{"notifMethod": "`+v+`", "immRep": false}`))
		t.Logf("PUT notifMethod %s: %d", v, code)
		if code != http.StatusOK || strings.Contains(string(out), v) {
			t.Errorf("FINDING: PUT notifMethod %s: %d %s, want 200 without the value", v, code, out)
		}
		if w := f.serve(t, http.MethodDelete, individual, ""); w.Code != http.StatusNoContent {
			t.Fatalf("delete: %d", w.Code)
		}
	}
	// A defined value is answered as given.
	code, out := send(http.MethodPost, collection, subscriptionsTemplate, sub(`{"notifMethod": "ON_EVENT_DETECTION"}`))
	if code != http.StatusCreated || !strings.Contains(string(out), "ON_EVENT_DETECTION") {
		t.Errorf("defined value: %d %s", code, out)
	}
	if w := f.serve(t, http.MethodDelete, individual, ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", w.Code)
	}
	// Wrong types stay malformed.
	for _, v := range []string{`1`, `{"m": "PERIODIC"}`} {
		code, out := send(http.MethodPost, collection, subscriptionsTemplate, sub(`{"notifMethod": `+v+`}`))
		var pd gen.ProblemDetails
		if err := json.Unmarshal(out, &pd); err != nil {
			t.Fatalf("notifMethod %s: %v %s", v, err, out)
		}
		t.Logf("POST notifMethod %s: %d %s", v, code, deref(pd.Cause))
		if code != http.StatusBadRequest || deref(pd.Cause) != problem.InvalidMsgFormat {
			t.Errorf("notifMethod %s: %d %s, want 400 %s", v, code, deref(pd.Cause), problem.InvalidMsgFormat)
		}
	}
}
