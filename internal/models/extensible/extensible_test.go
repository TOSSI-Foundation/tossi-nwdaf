// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package extensible

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

var subT = reflect.TypeFor[gen.NnwdafEventsSubscription]()

func TestPrune(t *testing.T) {
	cases := []struct {
		name, in string
		dropped  []string
		out      string // "" = unchanged
	}{
		{"compliant: unchanged", `{"eventSubscriptions":[{"event":"NF_LOAD"}],"notificationURI":"http://c/n"}`, nil, ""},
		{
			"top-level vendor member", `{"eventSubscriptions":[{"event":"NF_LOAD"}],"vendorSpecific-000001":{"x":1}}`,
			[]string{"/vendorSpecific-000001"},
			`{"eventSubscriptions":[{"event":"NF_LOAD"}]}`,
		},
		{
			"vendor member in an array element and in a nested object", `{"eventSubscriptions":[{"event":"NF_LOAD","vendorSpecific-010415":1,"tgtUe":{"anyUe":true,"vendorSpecific-000001":{}}}]}`,
			[]string{"/eventSubscriptions/0/tgtUe/vendorSpecific-000001", "/eventSubscriptions/0/vendorSpecific-010415"},
			`{"eventSubscriptions":[{"event":"NF_LOAD","tgtUe":{"anyUe":true}}]}`,
		},
		{
			"undefined name (a later release, a typo)", `{"evtReq":{"immRep":true,"someFutureAttr":true}}`,
			[]string{"/evtReq/someFutureAttr"},
			`{"evtReq":{"immRep":true}}`,
		},
		{"member names are case-sensitive", `{"NotificationURI":"http://c/n"}`, []string{"/NotificationURI"}, `{}`},
		{"defined but unserved members are kept (the plan refuses them)", `{"prevSub":{},"consNfInfo":{}}`, nil, ""},
		{
			"a vendor member's content is not read", `{"vendorSpecific-000001":{"eventSubscriptions":"not even the right type"}}`,
			[]string{"/vendorSpecific-000001"},
			`{}`,
		},
		{"type errors are left for the caller", `{"eventSubscriptions":"oops"}`, nil, ""},
		{"invalid JSON is left for the caller", `{"eventSubscriptions":[`, nil, ""},
		{"trailing data is left for the caller", `{} {}`, nil, ""},
		{
			"numbers and HTML characters are kept as written", `{"evtReq":{"repPeriod":60.0,"x":1},"notifCorrId":"<a&b>"}`,
			[]string{"/evtReq/x"},
			`{"evtReq":{"repPeriod":60.0},"notifCorrId":"<a&b>"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, dropped := Prune([]byte(tc.in), subT)
			if !slices.Equal(dropped, tc.dropped) {
				t.Errorf("dropped %v, want %v", dropped, tc.dropped)
			}
			if tc.out == "" {
				if string(out) != tc.in {
					t.Errorf("changed: %s", out)
				}
				return
			}
			if !jsonEqual(t, string(out), tc.out) {
				t.Errorf("got %s, want %s", out, tc.out)
			}
		})
	}
}

func jsonEqual(t *testing.T, a, b string) bool {
	t.Helper()
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

// TestPruneKeepsValues: unknown enumeration values are values, not members: never touched
// (the plan decides what they mean).
func TestPruneKeepsValues(t *testing.T) {
	in := `{"eventSubscriptions":[{"event":"SOME_FUTURE_EVENT","notificationMethod":"SOME_FUTURE_METHOD"}]}`
	out, dropped := Prune([]byte(in), subT)
	if len(dropped) != 0 || string(out) != in {
		t.Errorf("values changed: %s %v", out, dropped)
	}
}

func TestVendor(t *testing.T) {
	for name, want := range map[string]bool{
		"vendorSpecific-000001": true, "vendorSpecific-010415": true,
		"vendorSpecific-1": false, "vendorSpecific-0000001": false, "vendorspecific-000001": false, "vendorSpecific-00000a": false,
	} {
		if Vendor(name) != want {
			t.Errorf("Vendor(%q) = %v", name, !want)
		}
	}
}

// TestPruneLiterals: what is kept is kept byte for byte in value (numbers as written, no HTML
// escaping).
func TestPruneLiterals(t *testing.T) {
	out, _ := Prune([]byte(`{"evtReq":{"repPeriod":60.0,"x":1},"notifCorrId":"<a&b>"}`), subT)
	if !strings.Contains(string(out), `"repPeriod":60.0`) || !strings.Contains(string(out), `"notifCorrId":"<a&b>"`) {
		t.Errorf("values re-encoded: %s", out)
	}
}

type inner struct {
	A int `json:"a"`
}

type union struct{ raw json.RawMessage }

func (u *union) UnmarshalJSON(b []byte) error { u.raw = b; return nil }

type shapes struct {
	M map[string]inner `json:"m"`
	U union            `json:"u"`
	inner
}

// TestPruneShapes: map keys are data (kept; their values pruned by the value schema); a type with
// its own UnmarshalJSON is kept as received; an embedded struct's members are members.
func TestPruneShapes(t *testing.T) {
	out, dropped := Prune([]byte(`{"m":{"k1":{"a":1,"z":2}},"u":{"anything":true},"a":3,"b":4}`), reflect.TypeFor[shapes]())
	want := `{"m":{"k1":{"a":1}},"u":{"anything":true},"a":3}`
	if !jsonEqual(t, string(out), want) || !slices.Equal(dropped, []string{"/b", "/m/k1/z"}) {
		t.Errorf("got %s %v, want %s [/b /m/k1/z]", out, dropped, want)
	}
}

// TestPruneCounterparts: a member of the counterpart context (snssais is EventFilter only,
// loadLevelThreshold EventSubscription only) is kept for the checks to refuse; a truly undefined
// one is dropped.
func TestPruneCounterparts(t *testing.T) {
	out, dropped := Prune([]byte(`{"eventSubscriptions":[{"event":"SLICE_LOAD_LEVEL","snssais":[{"sst":1}],"zz":1}]}`), subT)
	if !strings.Contains(string(out), `"snssais"`) || !slices.Equal(dropped, []string{"/eventSubscriptions/0/zz"}) {
		t.Errorf("subscription: %s %v", out, dropped)
	}
	out, dropped = Prune([]byte(`{"loadLevelThreshold":40,"zz":1}`), reflect.TypeFor[gen.EventFilter]())
	if !strings.Contains(string(out), `"loadLevelThreshold"`) || !slices.Equal(dropped, []string{"/zz"}) {
		t.Errorf("event-filter: %s %v", out, dropped)
	}
}
