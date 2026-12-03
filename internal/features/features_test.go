// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package features

import "testing"

func TestParseAndString(t *testing.T) {
	for _, tc := range []struct {
		in, out string
		has     []int
		hasNot  []int
	}{
		{"", "", nil, []int{1, 4, 5}},
		{"0", "", nil, []int{1}},
		{"1", "1", []int{1}, []int{2}},
		{"8", "8", []int{4}, []int{1, 5}},
		{"10", "10", []int{5}, []int{1, 4}},
		{"A1", "a1", []int{1, 6, 8}, []int{2, 7}},
		{"000F", "f", []int{1, 2, 3, 4}, []int{5}},
		{"400000000000000000", "400000000000000000", []int{71}, []int{1, 70, 72}},
	} {
		s, err := Parse(tc.in)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.in, err)
		}
		if got := s.String(); got != tc.out {
			t.Errorf("Parse(%q).String() = %q, want %q", tc.in, got, tc.out)
		}
		for _, n := range tc.has {
			if !s.Has(n) {
				t.Errorf("Parse(%q) lacks feature %d", tc.in, n)
			}
		}
		for _, n := range tc.hasNot {
			if s.Has(n) {
				t.Errorf("Parse(%q) has feature %d", tc.in, n)
			}
		}
	}
}

func TestParseRejectsNonHex(t *testing.T) {
	for _, in := range []string{"g", "1 2", "0x1", "-1", "é"} {
		if _, err := Parse(in); err == nil {
			t.Errorf("Parse(%q) accepted", in)
		}
	}
}

func TestOfAndIntersect(t *testing.T) {
	if got := Of(1, 3, 6).String(); got != "25" {
		t.Errorf("Of(1,3,6) = %q, want 25", got)
	}
	if got := Of(1, 3, 6).Intersect(Of(3, 6, 9)).String(); got != "24" {
		t.Errorf("intersection = %q, want 24", got)
	}
	if !Of(2).Intersect(Of(1)).Empty() {
		t.Error("disjoint sets intersect")
	}
}

func TestNegotiate(t *testing.T) {
	for _, tc := range []struct {
		consumer  string
		supported Set
		want      string
	}{
		{"ff", Set{}, ""}, // nothing supported: the attribute is left out
		{"ff", Of(2, 9), "2"},
		{"", Of(1), ""},
		{"101", Of(1, 9), "101"},
	} {
		got, err := Negotiate(tc.consumer, tc.supported)
		if err != nil || got != tc.want {
			t.Errorf("Negotiate(%q, %s) = %q, %v; want %q", tc.consumer, tc.supported, got, err, tc.want)
		}
	}
	if _, err := Negotiate("xyz", Of(1)); err == nil {
		t.Error("Negotiate accepted a non-hexadecimal value")
	}
}

func TestNothingSupportedYet(t *testing.T) {
	if !EventsSubscription.Empty() || !AnalyticsInfo.Empty() {
		t.Errorf("supported features %q / %q, want none", EventsSubscription, AnalyticsInfo)
	}
}
