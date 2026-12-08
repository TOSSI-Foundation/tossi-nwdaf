// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package ueprivate

import (
	"testing"
	"time"
)

// start0 is the first complete window of newWindows (its t0); a name of its own, so that
// these tests do not extend the scope of the package-level t0.
var start0 = time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

// TestPresenceNotRevealed (privacy): a TA where one UE was seen and a TA where none was are
// answered alike (both suppressed), also when no call at all arrived during some windows.
func TestPresenceNotRevealed(t *testing.T) {
	const other = "00101-000002"
	for name, gap := range map[string]bool{"contiguous": false, "with idle windows": true} {
		t.Run(name, func(t *testing.T) {
			w, c := newWindows(Options{})
			c.t = start0.Add(time.Second)
			w.Tick() // the first complete window opens
			if gap {
				c.t = start0.Add(46 * time.Minute) // nothing called during three windows
			}
			still(w, supis(1)[0]) // one UE, in tai only
			c.t = c.t.Truncate(15 * time.Minute).Add(15*time.Minute + time.Second)
			a := w.Released("PP", tai, start0, c.t)
			b := w.Released("PP", other, start0, c.t)
			if a.Windows+a.Suppressed != b.Windows+b.Suppressed || a.Suppressed == 0 {
				t.Errorf("FINDING: one UE %+v, no UE %+v: told apart", a, b)
			}
			if a.Affected != 0 || a.Observed != 0 {
				t.Errorf("counts below k leaked: %+v", a)
			}
		})
	}
}
