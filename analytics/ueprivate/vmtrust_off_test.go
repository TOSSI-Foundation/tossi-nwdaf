// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

//go:build !tfsa_vm_trust

package ueprivate

import "testing"

// TestOrdinaryBuildNeverTrusts: without the build tag a matching reconciliation is withheld.
func TestOrdinaryBuildNeverTrusts(t *testing.T) {
	if VMTrustBuild() {
		t.Fatal("ordinary build reports the experiment build")
	}
	c := vmTrustScenario(t)
	if c.Windows != 0 || c.Affected != 0 || c.Withheld != 1 || c.Reasons[reasonUnverified] != 1 {
		t.Fatalf("ordinary build released a window: %+v", c)
	}
}
