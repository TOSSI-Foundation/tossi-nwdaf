// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

//go:build !tfsa_vm_recon_exp

package service

import (
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sessionrecon"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
)

// TestReconExperimentsOff: without the tag there is no per-SMF reconciliation, no PastSkew and no
// producer report, so an unscraped subscribed SMF is not detected here.
func TestReconExperimentsOff(t *testing.T) {
	if reconExperiments || reconExpPastSkew != 0 {
		t.Fatal("experiments on in an ordinary build")
	}
	if _, ok := reconTargetOf(ueprivate.NewFrequency(ueprivate.FrequencyOptions{})).(sessionrecon.SMFTarget); ok {
		t.Fatal("per-SMF reconciliation in an ordinary build")
	}
	c := rxScenario(t, true, false)
	t.Logf("ordinary build, SMF B subscribed and unscraped: %+v", c)
	if c.Reasons["reconciliation-producer-set"] != 0 {
		t.Errorf("producer-set check active: %v", c.Reasons)
	}
	if !ueprivate.VMTrustBuild() && (c.Windows != 0 || c.Reasons["reconciliation-unverified"] != 1) {
		t.Errorf("trust off, but: %+v", c)
	}
}

// TestReconExperimentsS2dOff: S2d without the experiments: withheld unverified, or (trust-only
// build) released with wrong figures.
func TestReconExperimentsS2dOff(t *testing.T) {
	c := rxScenario(t, false, true)
	t.Logf("S2d: %+v (truth 6 of 13; trust built in: %v)", c, ueprivate.VMTrustBuild())
	switch {
	case !ueprivate.VMTrustBuild() && (c.Windows != 0 || c.Reasons["reconciliation-unverified"] != 1):
		t.Errorf("ordinary build: %+v", c)
	case ueprivate.VMTrustBuild() && (c.Windows != 1 || (c.Affected == 6 && c.Observed == 13)):
		t.Errorf("trust-only build: S2d not released wrong: %+v", c)
	}
}
