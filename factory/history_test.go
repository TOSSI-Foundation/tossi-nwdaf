// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"strings"
	"testing"
	"time"
)

// TestHistory: analytics.history is off by default with a 1-minute interval, 35-day retention
// and 10 s delay; the bounds are enforced.
func TestHistory(t *testing.T) {
	h := mustParse(t, minimal).Configuration.Analytics.History
	if h == nil || BoolValue(h.Enabled) || h.Interval != time.Minute || h.Retention != 35*24*time.Hour || h.Delay != 10*time.Second {
		t.Fatalf("defaults %+v", h)
	}
	section := func(body string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  analytics:\n    history:\n"+body, 1)
	}
	on := mustParse(t, section("      enabled: true\n      interval: 30s\n      retention: 48h\n")).Configuration.Analytics.History
	if !BoolValue(on.Enabled) || on.Interval != 30*time.Second || on.Retention != 48*time.Hour {
		t.Errorf("parsed %+v", on)
	}
	for name, body := range map[string]string{
		"interval too short":     "      interval: 5s\n",
		"interval not dividing":  "      interval: 7m\n",
		"retention too short":    "      retention: 30m\n",
		"delay not below period": "      interval: 30s\n      delay: 30s\n",
	} {
		if _, err := parse(t, section(body)); err == nil || !strings.Contains(err.Error(), "analytics.history") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}
