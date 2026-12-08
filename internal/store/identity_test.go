// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

// amfBody is shaped like a TS 29.518 AmfEventNotification with one report.
var amfBody = `{"notifyCorrelationId":"c1","reportList":[{"type":"REGISTRATION_STATE_REPORT",` +
	`"state":{"active":true},"timeStamp":"2026-10-16T08:00:00Z","supi":"` + testids.SUPI(1) + `"}]}`

func mustID(t *testing.T, kind Kind, corrID, producer, body string) string {
	t.Helper()
	id, err := NotificationID(kind, corrID, producer, []byte(body))
	if err != nil {
		t.Fatalf("NotificationID: %v", err)
	}
	return id
}

func TestNotificationIDStableAcrossEncodings(t *testing.T) {
	want := mustID(t, KindAMFEventExposure, "c1", "amf-1", amfBody)
	if !strings.HasPrefix(want, notificationIDVersion+"-") || len(want) != len(notificationIDVersion)+1+64 {
		t.Fatalf("unexpected ID format %q", want)
	}
	// The same notification resent by the producer, with other white space and key order.
	resent := `{ "reportList" : [ { "timeStamp":"2026-10-16T08:00:00Z", "supi":"` + testids.SUPI(1) + `",
		"state":{"active":true}, "type":"REGISTRATION_STATE_REPORT" } ],
		"notifyCorrelationId" : "c1" }`
	if got := mustID(t, KindAMFEventExposure, "c1", "amf-1", resent); got != want {
		t.Fatalf("resend changed the ID: %s != %s", got, want)
	}
	if got := mustID(t, KindAMFEventExposure, "c1", "amf-1", amfBody); got != want {
		t.Fatal("ID is not deterministic")
	}
}

func TestNotificationIDChangesWithIdentityFields(t *testing.T) {
	base := mustID(t, KindAMFEventExposure, "c1", "amf-1", amfBody)
	variants := map[string]string{
		"kind":     mustID(t, KindSMFEventExposure, "c1", "amf-1", amfBody),
		"corrId":   mustID(t, KindAMFEventExposure, "c2", "amf-1", amfBody),
		"producer": mustID(t, KindAMFEventExposure, "c1", "amf-2", amfBody),
		// A later report of the same type is a different notification.
		"timeStamp": mustID(t, KindAMFEventExposure, "c1", "amf-1", strings.Replace(amfBody, "08:00:00Z", "08:00:01Z", 1)),
		"event type": mustID(t, KindAMFEventExposure, "c1", "amf-1",
			strings.Replace(amfBody, "REGISTRATION_STATE_REPORT", "CONNECTIVITY_STATE_REPORT", 1)),
		"report order": mustID(t, KindAMFEventExposure, "c1", "amf-1",
			`{"notifyCorrelationId":"c1","reportList":[{"type":"B"},{"type":"A"}]}`),
	}
	seen := map[string]string{base: "base"}
	for name, id := range variants {
		if prev, dup := seen[id]; dup {
			t.Errorf("%s gives the same ID as %s", name, prev)
		}
		seen[id] = name
	}
	if mustID(t, KindAMFEventExposure, "c1", "amf-1", `{"notifyCorrelationId":"c1","reportList":[{"type":"A"},{"type":"B"}]}`) ==
		variants["report order"] {
		t.Error("array order must be significant")
	}
}

func TestNotificationIDFieldBoundaries(t *testing.T) {
	// Without length prefixes these pairs would hash the same bytes.
	if mustID(t, KindAMFEventExposure, "ab", "c", `{}`) == mustID(t, KindAMFEventExposure, "a", "bc", `{}`) {
		t.Fatal("corrId/producer boundary is ambiguous")
	}
	if mustID(t, KindAMFEventExposure, "c1", "", `{"a":1}`) == mustID(t, KindAMFEventExposure, "c1", `{"a":1}`, ``+`{}`) {
		t.Fatal("producer/body boundary is ambiguous")
	}
}

func TestNotificationIDRejectsInvalidJSON(t *testing.T) {
	for name, body := range map[string]string{
		"empty":    "",
		"truncate": `{"a":`,
		"trailing": `{"a":1} {"b":2}`,
		"garbage":  `{"a":1}x`,
	} {
		if _, err := NotificationID(KindAMFEventExposure, "c1", "amf-1", []byte(body)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestCanonicalJSON(t *testing.T) {
	cases := []struct{ in, want string }{
		{`{"b":1,"a":[3,2,{"d":null,"c":true}]}`, `{"a":[3,2,{"c":true,"d":null}],"b":1}`},
		{`{"n":1.0,"m":1e3,"big":12345678901234567890}`, `{"big":12345678901234567890,"m":1e3,"n":1.0}`},
		{`{"html":"<a href='x'>&</a>"}`, `{"html":"<a href='x'>&</a>"}`},
		{`{"dup":1,"dup":2}`, `{"dup":2}`},
		{` "s" `, `"s"`},
	}
	for _, tc := range cases {
		got, err := CanonicalJSON([]byte(tc.in))
		if err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		if string(got) != tc.want {
			t.Errorf("CanonicalJSON(%s) = %s, want %s", tc.in, got, tc.want)
		}
	}
}

func TestSubscriptionKey(t *testing.T) {
	amf := SubscriptionKey(KindAMFEventExposure, "8f028760-dd91-5b19-8181-b45e2f446da6", "")
	if amf != "sk1;6:AMF_EE;36:8f028760-dd91-5b19-8181-b45e2f446da6;0:" {
		t.Fatalf("unexpected key %q", amf)
	}
	// Two NRF status subscriptions at the same NRF, one per subscribed NF type, are distinct.
	if SubscriptionKey(KindNRFStatus, "https://nrf:29510", "AMF") == SubscriptionKey(KindNRFStatus, "https://nrf:29510", "SMF") {
		t.Fatal("scope must separate NRF status subscriptions")
	}
	if SubscriptionKey(KindNRFStatus, "a;1:b", "") == SubscriptionKey(KindNRFStatus, "a", "b") {
		t.Fatal("field boundary is ambiguous")
	}
}
