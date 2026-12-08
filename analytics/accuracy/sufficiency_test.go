// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"math"
	"testing"
)

// TestInsufficient: the Wilson upper bound decides, not the raw share (values checked by hand:
// 3/30 -> 0.2562, 12/30 -> 0.5768, 0/100 -> 0.0370; computed independently in Python).
func TestInsufficient(t *testing.T) {
	for _, c := range []struct {
		n, k  int
		upper float64
		off   bool // Insufficient against 50 % with minEvaluated 30
	}{
		{30, 3, 0.2562, true},   // a poor AMF model
		{30, 12, 0.5768, false}, // 40 % over 30: not significant yet
		{29, 0, 0.1170, false},  // below minEvaluated: no decision
		{100, 0, 0.0370, true},
		{100, 45, 0.5476, false},
		{0, 0, 1, false},
	} {
		if got := WilsonUpper(c.n, c.k); math.Abs(got-c.upper) > 1e-4 {
			t.Errorf("WilsonUpper(%d, %d) = %.4f, want %.4f", c.n, c.k, got, c.upper)
		}
		if got := Insufficient(c.n, c.k, 30, 50); got != c.off {
			t.Errorf("Insufficient(%d, %d) = %v, want %v", c.n, c.k, got, c.off)
		}
	}
	if Insufficient(100, 0, 30, 0) {
		t.Error("threshold 0 must disable the rule")
	}
}
