// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestMinUEsBelowFiveRefused: the adapter does not start with a minimum-UE guard below 5 (privacy
// rule: at least k = 5 UEs per scheduler report); it exits with a usage error before connecting
// to anything.
func TestMinUEsBelowFiveRefused(t *testing.T) {
	for _, k := range []string{"1", "4", "-1"} {
		var stderr bytes.Buffer
		if rc := run([]string{"--min-ues", k, "--ws", "ws://127.0.0.1:1", "--listen", "127.0.0.1:0"}, &stderr); rc != 2 {
			t.Errorf("--min-ues %s: exit %d, want 2", k, rc)
		}
		if !strings.Contains(stderr.String(), "minimum-UE guard") {
			t.Errorf("--min-ues %s: %q", k, stderr.String())
		}
	}
}
