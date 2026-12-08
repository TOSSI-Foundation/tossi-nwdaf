// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package ueprivate

import (
	"testing"
	"time"
)

// TestTickDropsKeyAtWindowEnd: the key and the tracks of a window go when the window
// ends, without waiting for the next observation.
func TestTickDropsKeyAtWindowEnd(t *testing.T) {
	w, c := newWindows(Options{})
	c.t = start0.Add(time.Minute)
	still(w, supis(1)[0])
	w.mu.Lock()
	key := w.cur.key
	w.mu.Unlock()
	c.t = start0.Add(3 * time.Hour)
	w.Tick()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, b := range key {
		if b != 0 {
			t.Fatal("the key of the ended window is still held")
		}
	}
	if len(w.cur.ues) != 0 {
		t.Fatal("tracks of the ended window are still held")
	}
}
