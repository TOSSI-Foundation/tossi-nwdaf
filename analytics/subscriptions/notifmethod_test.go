// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package subscriptions

// C17-1 (enumeration values): an evtReq.notifMethod value that the pinned Rel-18 enumeration
// (TS29508 NotificationMethod: PERIODIC, ONE_TIME, ON_EVENT_DETECTION) does not define is ignored,
// TS 29.500 V18.10.0 clause 6.6.2. Ignored means planned exactly as a request without notifMethod
// (TS 29.520 table 5.1.6.2.2-1 NOTE 1 gives evtReq.notifMethod precedence only when it is
// present); no other behaviour is assumed for it. Defined values and type errors are unchanged.

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
)

// unknownMethods are values outside the NotificationMethod enumeration of evtReq; THRESHOLD is
// a value of another enumeration (the Nnwdaf one of eventSubscriptions), unknown here.
var unknownMethods = []string{"SOME_FUTURE_METHOD", "THRESHOLD", "periodic", ""}

// planSummary is what a plan decides about reporting.
func planSummary(t *testing.T, raw []byte) string {
	t.Helper()
	p, pd := Build(raw, analytics.NewSet(&fakeEngine{load: 10}), t0, 10*time.Second)
	if pd != nil {
		params := []string{}
		if pd.InvalidParams != nil {
			for _, ip := range *pd.InvalidParams {
				params = append(params, ip.Param)
			}
		}
		return "refused " + deref(pd.Cause) + " " + strings.Join(params, ",")
	}
	var out []string
	for _, e := range p.Events {
		out = append(out, fmt.Sprintf("periodic=%t period=%s thresholds=%d", e.Periodic, e.Period, len(e.Thresholds)))
	}
	return fmt.Sprintf("accepted maxReports=%d imm=%t %s", p.MaxReports, p.ImmediateReport, strings.Join(out, ";"))
}

// TestUnknownNotifMethodPlannedAsAbsent: for every shape of request, an unknown evtReq.notifMethod
// gives the same plan (or the same refusal) as the same request without notifMethod.
func TestUnknownNotifMethodPlannedAsAbsent(t *testing.T) {
	shapes := []struct{ name, event, evtReq string }{
		{"event PERIODIC", `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, ``},
		{"event THRESHOLD with thresholds", `{"event": "NF_LOAD", "notificationMethod": "THRESHOLD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, ``},
		{"event method omitted, thresholds", `{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, ``},
		{"event method omitted, no thresholds", `{"event": "NF_LOAD"}`, ``},
		{"evtReq repPeriod, event method omitted", `{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, `"repPeriod": 30, `},
		{"with maxReportNbr and immRep", `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, `"maxReportNbr": 3, "immRep": true, `},
	}
	for _, s := range shapes {
		absent := planSummary(t, body(s.event, `, "evtReq": {`+strings.TrimSuffix(s.evtReq, ", ")+`}`))
		for _, v := range unknownMethods {
			got := planSummary(t, body(s.event, `, "evtReq": {`+s.evtReq+`"notifMethod": "`+v+`"}`))
			if got != absent {
				t.Errorf("%s, notifMethod %q: %s; without notifMethod: %s", s.name, v, got, absent)
			}
		}
		t.Logf("%s: %s", s.name, absent)
	}
}

// TestKnownNotifMethodUnchanged: the three defined values keep their meaning.
func TestKnownNotifMethodUnchanged(t *testing.T) {
	ev := `{"event": "NF_LOAD", "notificationMethod": "THRESHOLD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`
	for _, c := range []struct{ evtReq, want string }{
		{`"notifMethod": "ONE_TIME"`, "accepted maxReports=1"},
		{`"notifMethod": "PERIODIC", "repPeriod": 20`, "accepted maxReports=0"},
		{`"notifMethod": "PERIODIC"`, "refused MANDATORY_IE_MISSING /evtReq/repPeriod"},
		{`"notifMethod": "ON_EVENT_DETECTION"`, "accepted maxReports=0"},
	} {
		got := planSummary(t, body(ev, `, "evtReq": {`+c.evtReq+`}`))
		if !strings.HasPrefix(got, c.want) {
			t.Errorf("%s: %s, want %s", c.evtReq, got, c.want)
		}
	}
	// PERIODIC with repPeriod still applies to an event without its own method.
	p, pd := Build(body(`{"event": "NF_LOAD"}`, `, "evtReq": {"notifMethod": "PERIODIC", "repPeriod": 20}`),
		analytics.NewSet(&fakeEngine{load: 10}), t0, 10*time.Second)
	if pd != nil || !p.Events[0].Periodic || p.Events[0].Period != 20*time.Second {
		t.Errorf("evtReq PERIODIC: %+v", pd)
	}
}

// TestNotifMethodTypeErrorsStillRejected: a value that is not a string is not an unknown
// enumeration value but a malformed message.
func TestNotifMethodTypeErrorsStillRejected(t *testing.T) {
	for _, v := range []string{`1`, `true`, `{"m": "PERIODIC"}`, `["PERIODIC"]`} {
		got := planSummary(t, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, `, "evtReq": {"notifMethod": `+v+`}`))
		if !strings.HasPrefix(got, "refused INVALID_MSG_FORMAT") {
			t.Errorf("notifMethod %s: %s, want INVALID_MSG_FORMAT", v, got)
		}
	}
}

// TestUnknownNotifMethodLifecycle: created, answered without the ignored value, stored as
// received, reported as the event's own method says (not ended after one report), and planned
// the same after a restart.
func TestUnknownNotifMethodLifecycle(t *testing.T) {
	h := newHarness(t)
	raw := body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"notifMethod": "SOME_FUTURE_METHOD"}`)
	id, created := h.create(raw)
	if created.EvtReq != nil && created.EvtReq.NotifMethod != nil {
		t.Errorf("the answer carries the ignored value %q", *created.EvtReq.NotifMethod)
	}
	out, err := json.Marshal(created)
	if err != nil || strings.Contains(string(out), "SOME_FUTURE_METHOD") {
		t.Errorf("the answer echoes the ignored value: %s %v", out, err)
	}
	rec, err := h.store.NBSubscriptions().Get(context.Background(), id)
	if err != nil || !strings.Contains(string(rec.Body), "SOME_FUTURE_METHOD") {
		t.Errorf("the stored record does not keep the request as received: %v", err)
	}

	// A restart plans the stored request the same way.
	m2 := h.newManager()
	if err := m2.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	m2.mu.Lock()
	s := m2.subs[id]
	m2.mu.Unlock()
	if s == nil || !s.plan.Events[0].Periodic || s.plan.Events[0].Period != 10*time.Second || s.plan.MaxReports != 0 {
		t.Fatalf("after load: %+v", s)
	}

	h.run()
	for i := 1; i <= 3; i++ {
		h.tick(10 * time.Second)
		h.waitNotifications(i)
	}
	if !slices.Contains(h.m.Subscriptions(), id) {
		t.Error("the subscription ended: the unknown value was treated as a one-time method")
	}
}
