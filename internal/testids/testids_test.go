// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package testids

import (
	"regexp"
	"strings"
	"testing"
)

func TestSyntheticAndDeterministic(t *testing.T) {
	if a, b := SUPI(7), SUPI(7); a != b || a == SUPI(8) {
		t.Error("SUPI not deterministic or not distinct")
	}
	if !regexp.MustCompile(`^imsi-0010199[0-9]{8}$`).MatchString(SUPI(12345)) {
		t.Errorf("SUPI form %q", SUPI(12345))
	}
	// Never the provisioned test-subscriber range (MSIN 0100007xxx).
	if strings.HasPrefix(SUPI(0), "imsi-001010100007") {
		t.Error("a synthetic SUPI in the test range")
	}
	if !strings.HasPrefix(UEIPv4(300), "198.51.100.") || !strings.HasPrefix(GPSI(1), "msisdn-99900") {
		t.Error("IPv4 or GPSI form")
	}
	got := string(Fill([]byte(`{"supi": "{{SUPI:1}}", "gpsi": "{{GPSI:2}}", "ip": "{{UEIP:3}}"}`)))
	if got != `{"supi": "`+SUPI(1)+`", "gpsi": "`+GPSI(2)+`", "ip": "`+UEIPv4(3)+`"}` {
		t.Errorf("Fill: %s", got)
	}
}
