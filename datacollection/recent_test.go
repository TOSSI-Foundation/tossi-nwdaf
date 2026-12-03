// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"strconv"
	"testing"
	"time"
)

// TestRecentWindow: a digest is a duplicate within duplicateWindow, new again after it, and the
// oldest digests go first once maxRecent are held.
func TestRecentWindow(t *testing.T) {
	r := newRecent()
	if !r.first("d1", t0) || r.first("d1", t0.Add(time.Minute)) {
		t.Fatal("a resend within the window is not a duplicate")
	}
	if !r.first("d1", t0.Add(duplicateWindow)) {
		t.Error("a digest is still held after the window")
	}
	r = newRecent()
	for i := range maxRecent {
		r.first(strconv.Itoa(i), t0)
	}
	if !r.first("one more", t0) || len(r.at) != maxRecent {
		t.Fatalf("%d digests held, want at most %d", len(r.at), maxRecent)
	}
	if !r.first("0", t0) {
		t.Error("the oldest digest was not dropped first")
	}
}
