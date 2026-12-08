// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package corekpi

import "testing"

// TestRegistrationCountsNotInitialOnly: the AMF registration counters count every
// registration type, so they are not approximations of TS 28.552 RM.RegInitReq / RM.RegInitSucc
// (5.2.2.1, 5.2.2.2), which count initial registrations only.
func TestRegistrationCountsNotInitialOnly(t *testing.T) {
	n := 0
	for _, d := range defs {
		if d.Value == "reg_attempts" || d.Value == vRegAccepts {
			n++
			if d.Fidelity != FidVendor {
				t.Errorf("%s classified %s, want %s", d.Value, d.Fidelity, FidVendor)
			}
		}
	}
	if n != 2 {
		t.Fatalf("%d registration definitions, want 2", n)
	}
}

// TestFidelityCounts records the catalogue's classes: no exact TS 28.552 measurement.
func TestFidelityCounts(t *testing.T) {
	c := map[Fidelity]int{}
	for _, d := range defs {
		c[d.Fidelity]++
	}
	for _, r := range Ratios {
		c[r.Fidelity]++
	}
	t.Logf("definitions and derived ratios: %d exact, %d approximation, %d vendor-specific", c[FidExact], c[FidApprox], c[FidVendor])
	if c[FidExact] != 0 {
		t.Errorf("%d exact", c[FidExact])
	}
}
