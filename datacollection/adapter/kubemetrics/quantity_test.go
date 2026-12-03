// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package kubemetrics

import (
	"math"
	"testing"
)

func TestParseQuantity(t *testing.T) {
	ok := []struct {
		in   string
		want float64
	}{
		{"31506418n", 0.031506418}, // an TossiCore AMF's CPU
		{"26592Ki", 26592 * 1024},  // an TossiCore AMF's memory
		{"0", 0},
		{"1", 1},
		{"250m", 0.25},
		{"1500u", 0.0015},
		{"1.5Gi", 1.5 * (1 << 30)},
		{"2Mi", 2 << 20},
		{"3k", 3000},
		{"1M", 1e6},
		{"1e3", 1000},
		{"5E-2", 0.05},
		{"2E", 2e18}, // "E" alone is the exa suffix, not an exponent
		{".5", 0.5},
	}
	for _, c := range ok {
		got, err := ParseQuantity(c.in)
		if err != nil {
			t.Errorf("ParseQuantity(%q): %v", c.in, err)
			continue
		}
		if math.Abs(got-c.want) > 1e-12*math.Max(1, c.want) {
			t.Errorf("ParseQuantity(%q) = %v, want %v", c.in, got, c.want)
		}
	}
	for _, in := range []string{"", "-1", "+1", "1Xi", "abc", "1.2.3", "e3", "1e", "1e3k", ".", "1 Ki", "NaN", "Inf", "1e400"} {
		if v, err := ParseQuantity(in); err == nil {
			t.Errorf("ParseQuantity(%q) = %v, want an error", in, v)
		}
	}
}
