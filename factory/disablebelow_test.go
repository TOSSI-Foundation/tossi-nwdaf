// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"strings"
	"testing"
)

// TestDisableBelow: analytics.prediction.disableBelow defaults to 50 (the MTLF's accuracy
// threshold), 0 turns the AnLF's local deactivation off, and values outside 0..100 are refused.
func TestDisableBelow(t *testing.T) {
	var p *Prediction
	if p.DisableBelowPercent() != DefaultDisableBelow || (&Prediction{}).DisableBelowPercent() != 50 {
		t.Error("default")
	}
	zero := 0
	if (&Prediction{DisableBelow: &zero}).DisableBelowPercent() != 0 {
		t.Error("0 must stay 0 (off)")
	}
	analytics := "  analytics:\n    engines: [NF_LOAD]\n    history: {enabled: true}\n    prediction:\n      enabled: true\n"
	for v, ok := range map[string]bool{
		"": true, "      disableBelow: 0\n": true, "      disableBelow: 100\n": true,
		"      disableBelow: -1\n": false, "      disableBelow: 101\n": false,
	} {
		_, err := parse(t, strings.Replace(minimal, cfgSection, cfgSection+analytics+v, 1))
		if (err == nil) != ok {
			t.Errorf("%q: err %v, want ok %v", v, err, ok)
		}
		if err != nil && !strings.Contains(err.Error(), "disableBelow") {
			t.Errorf("%q: %v", v, err)
		}
	}
}
