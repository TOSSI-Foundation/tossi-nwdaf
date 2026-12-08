// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package ueprivate

import (
	"testing"
	"time"
)

// Collection-state guard: a window is released or suppressed only when the AMF
// collection covered all of it. An uncovered window is counted in Uncovered whatever the UEs, so
// "unavailable" and "no exception" are told apart without telling anything below k.

// TestUncoveredWithoutCollectionState: before any collection state, nothing is covered (fail
// closed), even a window that would pass k.
func TestUncoveredWithoutCollectionState(t *testing.T) {
	c := &fakeClock{t: start0.Add(-time.Minute)}
	w := New(Options{Now: c.now, Classifiers: map[string]Classifier{"PP": PingPong(2)}})
	fillWindow(w, c, 10, 10)
	c.t = c.t.Add(15 * time.Minute)
	r := w.Released("PP", tai, start0, c.t)
	if r.Windows != 0 || r.Suppressed != 0 || r.Uncovered == 0 || r.Affected != 0 {
		t.Errorf("FINDING: released without collection: %+v", r)
	}
}

// TestCollectionGapUncoversWindow: the collection goes down for a minute inside the second window:
// that window is uncovered, the first and third are released.
func TestCollectionGapUncoversWindow(t *testing.T) {
	w, c := newWindows(Options{})
	fillWindow(w, c, 10, 10) // [t0, t0+15)
	fillWindow(w, c, 10, 10) // [t0+15, t0+30)
	w.CollectionState(false, c.t.Add(time.Minute))
	w.CollectionState(true, c.t.Add(2*time.Minute))
	fillWindow(w, c, 10, 10) // [t0+30, t0+45)
	c.t = c.t.Add(15 * time.Minute)
	r := w.Released("PP", tai, start0, c.t)
	if r.Windows != 2 || r.Uncovered != 1 || r.Affected != 20 {
		t.Errorf("counts %+v: want 2 windows released and 1 uncovered", r)
	}
}

// TestMarkIncompleteAfterClose: a mark that arrives after a window closed (an AMF instance change
// learnt late) uncovers it; a mark reaching into the open window uncovers that one too.
func TestMarkIncompleteAfterClose(t *testing.T) {
	w, c := newWindows(Options{})
	fillWindow(w, c, 10, 10) // [t0, t0+15)
	fillWindow(w, c, 10, 10) // [t0+15, t0+30), open
	w.MarkIncomplete(start0.Add(10*time.Minute), start0.Add(16*time.Minute), "amf-change")
	c.t = c.t.Add(15 * time.Minute)
	if r := w.Released("PP", tai, start0, c.t); r.Windows != 0 || r.Uncovered != 2 {
		t.Errorf("counts %+v: want both windows uncovered", r)
	}
}

// TestUncoveredRevealsNoPresence: during a collection outage, a TA with one UE, a TA with none, and
// a TA with enough UEs are answered alike (all uncovered); once covered, the one-UE and no-UE TAs
// are both suppressed.
func TestUncoveredRevealsNoPresence(t *testing.T) {
	const empty, busy = "00101-000002", "00101-000003"
	w, c := newWindows(Options{})
	w.CollectionState(false, start0)
	c.t = start0.Add(time.Second)
	still(w, supis(1)[0])
	for _, s := range supis(10) {
		w.ObserveCell(s, busy, "A")
		w.ObserveCell(s, busy, "B")
		w.ObserveCell(s, busy, "A")
		w.ObserveCell(s, busy, "B")
	}
	for _, s := range supis(10) {
		w.ObserveCell(s, busy, "A")
	}
	c.t = start0.Add(16 * time.Minute)
	a, b, d := w.Released("PP", tai, start0, c.t), w.Released("PP", empty, start0, c.t), w.Released("PP", busy, start0, c.t)
	if a != b || b.Uncovered != 1 || d.Uncovered != 1 || d.Windows != 0 || d.Suppressed != 0 {
		t.Errorf("FINDING: outage told apart: one UE %+v, none %+v, many %+v", a, b, d)
	}
	w.CollectionState(true, start0.Add(15*time.Minute)) // back up from the start of the next window
	c.t = c.t.Add(time.Second)
	still(w, supis(1)[0])
	c.t = start0.Add(31 * time.Minute)
	a, b = w.Released("PP", tai, start0.Add(15*time.Minute), c.t), w.Released("PP", empty, start0.Add(15*time.Minute), c.t)
	if a != b || a.Suppressed != 1 || a.Uncovered != 0 {
		t.Errorf("FINDING: covered window told apart: one UE %+v, none %+v", a, b)
	}
}
