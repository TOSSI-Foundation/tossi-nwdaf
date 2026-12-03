// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"strings"
	"testing"
)

// TestNsiEngineConfig: NSI_LOAD_LEVEL is an accepted engine name, and needs the slice load
// configuration (slices, SMF followed) as SLICE_LOAD_LEVEL does.
func TestNsiEngineConfig(t *testing.T) {
	analytics := func(body string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  analytics:\n"+body, 1)
	}
	_, err := parse(t, analytics("    engines: [NSI_LOAD_LEVEL]\n"))
	if err == nil || !strings.Contains(err.Error(), "NSI_LOAD_LEVEL, which needs at least one analytics.sliceLoad.slices entry") {
		t.Errorf("without slices: %v", err)
	}
	if err != nil && strings.Contains(err.Error(), "is not an analytics this NWDAF provides") {
		t.Errorf("NSI_LOAD_LEVEL refused as an engine name: %v", err)
	}
	if _, err := parse(t, analytics("    engines: [NSI_LOAD_LEVEL]\n    sliceLoad: {slices: [{sst: 1, sd: \"010203\", capacity: 10}]}\n")); err != nil &&
		!strings.Contains(err.Error(), "nrf.statusSubscriptionNfTypes") {
		t.Errorf("with slices: %v", err)
	}
	if _, err := parse(t, analytics("    engines: [NUM_OF_UE]\n")); err == nil || !strings.Contains(err.Error(), "is not an analytics this NWDAF provides") {
		t.Errorf("an unknown engine: %v", err)
	}
}
