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

// A target URL the tests repeat.
const (
	targetURL = "http://x"
	nfAMF     = "AMF"
)

func TestValidateCoreKpi(t *testing.T) {
	on := true
	ok := &CoreKpi{
		Enabled: &on, Interval: 15 * time.Second, Timeout: 5 * time.Second,
		Targets: []CoreKpiTarget{{Name: "amf", NfType: nfAMF, Url: "http://amf:9089/metrics"}},
	}
	if errs := validateCoreKpi(ok); len(errs) != 0 {
		t.Fatalf("valid config refused: %v", errs)
	}
	for name, k := range map[string]*CoreKpi{
		"no targets":   {Enabled: &on, Interval: 15 * time.Second, Timeout: 5 * time.Second},
		"bad type":     {Enabled: &on, Interval: 15 * time.Second, Timeout: 5 * time.Second, Targets: []CoreKpiTarget{{Name: "x", NfType: "GNB", Url: targetURL}}},
		"bad name":     {Enabled: &on, Interval: 15 * time.Second, Timeout: 5 * time.Second, Targets: []CoreKpiTarget{{Name: "AMF", NfType: nfAMF, Url: targetURL}}},
		"duplicate":    {Enabled: &on, Interval: 15 * time.Second, Timeout: 5 * time.Second, Targets: []CoreKpiTarget{{Name: "a", NfType: nfAMF, Url: targetURL}, {Name: "a", NfType: "SMF", Url: "http://y"}}},
		"interval":     {Enabled: &on, Interval: 2 * time.Minute, Timeout: 5 * time.Second, Targets: ok.Targets},
		"timeout long": {Enabled: &on, Interval: 15 * time.Second, Timeout: 15 * time.Second, Targets: ok.Targets},
	} {
		if errs := validateCoreKpi(k); len(errs) == 0 {
			t.Errorf("%s: accepted", name)
		}
	}
	off := false
	if errs := validateCoreKpi(&CoreKpi{Enabled: &off}); len(errs) != 0 {
		t.Errorf("disabled config checked: %v", errs)
	}
}

func TestValidateAnomaly(t *testing.T) {
	on := true
	if errs := validateAnomaly(&Anomaly{Enabled: &on, Series: []string{"core_kpi", "core_cause"}}); len(errs) != 0 {
		t.Fatalf("valid config refused: %v", errs)
	}
	errs := validateAnomaly(&Anomaly{Enabled: &on, Series: []string{"nope"}, Window: time.Minute})
	if len(errs) != 2 || !strings.Contains(errs[0].Error(), "nope") {
		t.Errorf("errors %v", errs)
	}
}
