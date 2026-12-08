// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ueprivate

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// The SUPIs are synthetic and made at run time (test PLMN 001-01, random MSIN).
func supis(n int) []string {
	base := rand.Int64N(1e9)
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("imsi-00101%010d", base+int64(i))
	}
	return out
}

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

var t0 = time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC) // a window boundary

const tai = "00101-000001"

// newWindows starts just before t0, so the window [t0, t0+15 min) is the first complete one.
func newWindows(o Options) (*Windows, *fakeClock) {
	c := &fakeClock{t: t0.Add(-time.Minute)}
	o.Now = c.now
	if o.Classifiers == nil {
		o.Classifiers = map[string]Classifier{"PP": PingPong(2)}
	}
	w := New(o)
	w.CollectionState(true, c.t) // the AMF collection is complete throughout
	return w, c
}

// pingPong moves a UE A→B→A→B (2 returns), still moves it A→B (0 returns).
func pingPong(w *Windows, supi string) {
	for _, c := range []string{"A", "B", "A", "B"} {
		w.ObserveCell(supi, tai, c)
	}
}

func still(w *Windows, supi string) {
	w.ObserveCell(supi, tai, "A")
	w.ObserveCell(supi, tai, "B")
}

func fillWindow(w *Windows, c *fakeClock, affected, unaffected int) {
	c.t = c.t.Truncate(15 * time.Minute).Add(15*time.Minute + time.Second) // into the next window
	for _, s := range supis(affected) {
		pingPong(w, s)
	}
	for _, s := range supis(unaffected) {
		still(w, s)
	}
}

func TestKOnBothSides(t *testing.T) {
	for _, tc := range []struct {
		affected, unaffected int
		released             bool
	}{
		{5, 5, true},
		{4, 20, false}, // too few affected
		{20, 4, false}, // too few unaffected: "all but 4" would single them out
		{0, 30, false},
	} {
		w, c := newWindows(Options{})
		fillWindow(w, c, tc.affected, tc.unaffected)
		c.t = c.t.Add(15 * time.Minute) // close it
		r := w.Released("PP", tai, t0, t0.Add(time.Hour))
		if got := r.Windows == 1; got != tc.released {
			t.Errorf("%d/%d: released %v (%+v), want %v", tc.affected, tc.unaffected, got, r, tc.released)
		}
		if !tc.released && (r.Affected != 0 || r.Observed != 0 || r.Suppressed != 1) {
			t.Errorf("%d/%d: suppressed window leaked %+v", tc.affected, tc.unaffected, r)
		}
		if tc.released && (r.Affected != tc.affected || r.Observed != tc.affected+tc.unaffected) {
			t.Errorf("%d/%d: counts %+v", tc.affected, tc.unaffected, r)
		}
	}
}

// TestIncompleteWindowsNotReleased: the window the process started in, and one that reached the
// UE bound, are never released; a window counts in the period it ends in.
func TestIncompleteWindowsNotReleased(t *testing.T) {
	c := &fakeClock{t: t0.Add(5 * time.Minute)} // started inside [t0, t0+15)
	w := New(Options{Now: c.now, Classifiers: map[string]Classifier{"PP": PingPong(2)}})
	w.CollectionState(true, c.t)
	for _, s := range supis(10) {
		pingPong(w, s)
	}
	for _, s := range supis(10) {
		still(w, s)
	}
	c.t = t0.Add(16 * time.Minute)
	if r := w.Released("PP", tai, t0, t0.Add(time.Hour)); r.Windows != 0 {
		t.Errorf("first window released: %+v", r)
	}
	sat, sc := newWindows(Options{MaxUEs: 12})
	fillWindow(sat, sc, 7, 7) // 12 kept: 7 affected, 5 not, which would pass k
	sc.t = sc.t.Add(15 * time.Minute)
	if r := sat.Released("PP", tai, t0, t0.Add(time.Hour)); r.Windows != 0 {
		t.Errorf("saturated window released: %+v", r)
	}
	ok, oc := newWindows(Options{})
	fillWindow(ok, oc, 6, 6)
	oc.t = oc.t.Add(15 * time.Minute)
	// A window counts for the period it ends in, whole: not for one ending before it ends.
	if r := ok.Released("PP", tai, t0, t0.Add(14*time.Minute)); r.Windows != 0 {
		t.Errorf("a window ending after the period released: %+v", r)
	}
	if r := ok.Released("PP", tai, t0.Add(15*time.Minute), t0.Add(time.Hour)); r.Windows != 0 {
		t.Errorf("a window ending at the period start released: %+v", r)
	}
	if r := ok.Released("PP", tai, t0.Add(time.Minute), t0.Add(15*time.Minute)); r.Windows != 1 {
		t.Errorf("the window ending in the period not released: %+v", r)
	}
}

// TestPseudonymsDoNotLink: the same UE has unrelated pseudonyms in two windows; the key of a
// closed window is wiped; nothing kept holds the SUPI.
func TestPseudonymsDoNotLink(t *testing.T) {
	w, c := newWindows(Options{})
	s := supis(1)[0]
	c.t = t0.Add(time.Second)
	w.ObserveCell(s, tai, "A")
	w.mu.Lock()
	p1, key1 := w.pseudonym(s), w.cur.key
	w.mu.Unlock()
	c.t = t0.Add(16 * time.Minute)
	w.ObserveCell(s, tai, "A")
	w.mu.Lock()
	p2 := w.pseudonym(s)
	dump := fmt.Sprintf("%+v %+v", w.cur, w.closed)
	w.mu.Unlock()
	if p1 == p2 {
		t.Error("the pseudonym is stable across windows")
	}
	for _, b := range key1 {
		if b != 0 {
			t.Fatal("the key of the closed window is not wiped")
		}
	}
	if strings.Contains(dump, s) || strings.Contains(dump, s[len("imsi-"):]) {
		t.Error("the SUPI is kept")
	}
	// A new process: a new key, a new pseudonym.
	w2, c2 := newWindows(Options{})
	c2.t = c.t
	w2.mu.Lock()
	defer w2.mu.Unlock()
	if w2.pseudonym(s) == p2 {
		t.Error("the pseudonym survives a restart")
	}
}

// TestPingPong: returns count only A→B→A; a UE moving A→B→C has none.
func TestPingPong(t *testing.T) {
	w, c := newWindows(Options{})
	c.t = t0.Add(time.Second)
	s := supis(2)
	for _, cell := range []string{"A", "B", "A", "B", "A"} {
		w.ObserveCell(s[0], tai, cell)
	}
	for _, cell := range []string{"A", "B", "C", "D"} {
		w.ObserveCell(s[1], tai, cell)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if r := w.cur.ues[w.pseudonym(s[0])].Returns; r != 3 {
		t.Errorf("ping-pong returns %d, want 3", r)
	}
	if r := w.cur.ues[w.pseudonym(s[1])].Returns; r != 0 {
		t.Errorf("travel returns %d, want 0", r)
	}
}

// TestTrend: the ratios of the last two released windows.
func TestTrend(t *testing.T) {
	w, c := newWindows(Options{})
	fillWindow(w, c, 5, 15) // 25 %
	fillWindow(w, c, 10, 10)
	c.t = c.t.Add(15 * time.Minute)
	r := w.Released("PP", tai, t0, t0.Add(2*time.Hour))
	if r.Windows != 2 || r.Prev == nil || r.Last == nil || *r.Prev != 0.25 || *r.Last != 0.5 {
		t.Errorf("trend %+v", r)
	}
}

// TestOncePerWindow: a UE observed many times in one window and TA is one member of that window's
// population, affected or not, never several.
func TestOncePerWindow(t *testing.T) {
	w, c := newWindows(Options{})
	c.t = t0.Add(time.Second)
	repeat := supis(1)[0]
	for range 50 {
		pingPong(w, repeat) // one UE, 200 observations, many returns
	}
	for _, s := range supis(5) {
		pingPong(w, s)
	}
	for _, s := range supis(5) {
		still(w, s)
	}
	c.t = t0.Add(16 * time.Minute)
	r := w.Released("PP", tai, t0, t0.Add(time.Hour))
	if r.Observed != 11 || r.Affected != 6 {
		t.Errorf("counts %+v, want 11 observed and 6 affected (the repeated UE once)", r)
	}
}

// TestNoDifferencing: a window withheld by the guard adds exactly nothing to any period, so two
// overlapping requests can never be differenced into it; windows are never split.
func TestNoDifferencing(t *testing.T) {
	w, c := newWindows(Options{})
	fillWindow(w, c, 6, 6)  // [t0, +15): released
	fillWindow(w, c, 4, 30) // [+15, +30): withheld (4 affected)
	fillWindow(w, c, 7, 7)  // [+30, +45): released
	c.t = c.t.Add(15 * time.Minute)
	first := w.Released("PP", tai, t0, t0.Add(15*time.Minute))
	firstTwo := w.Released("PP", tai, t0, t0.Add(30*time.Minute))
	all := w.Released("PP", tai, t0, t0.Add(45*time.Minute))
	last := w.Released("PP", tai, t0.Add(30*time.Minute), t0.Add(45*time.Minute))
	if firstTwo.Affected != first.Affected || firstTwo.Observed != first.Observed {
		t.Errorf("the withheld window changed a sum: %+v vs %+v", firstTwo, first)
	}
	if all.Affected-first.Affected-last.Affected != 0 || all.Observed-first.Observed-last.Observed != 0 {
		t.Errorf("differencing reveals something besides released windows: all %+v first %+v last %+v", all, first, last)
	}
	if all.Suppressed != 1 || all.Windows != 2 {
		t.Errorf("windows %+v", all)
	}
}

// TestAreasGuardedApart: each TA is its own population with its own guard; a UE seen in two TAs is
// one member of each, and nothing combines the TAs into a released total.
func TestAreasGuardedApart(t *testing.T) {
	w, c := newWindows(Options{})
	c.t = t0.Add(time.Second)
	const taiB = "00101-000002"
	both := supis(4)
	for _, s := range both { // ping-pong in A, also seen in B
		pingPong(w, s)
		w.ObserveCell(s, taiB, "C")
	}
	for _, s := range supis(2) {
		pingPong(w, s)
	}
	for _, s := range supis(6) {
		still(w, s)
		w.ObserveCell(s, taiB, "C")
	}
	c.t = t0.Add(16 * time.Minute)
	a := w.Released("PP", tai, t0, t0.Add(time.Hour))
	b := w.Released("PP", taiB, t0, t0.Add(time.Hour))
	if a.Windows != 1 || a.Affected != 6 || a.Observed != 12 {
		t.Errorf("TA A %+v, want 6 of 12", a)
	}
	if b.Windows != 0 || b.Suppressed != 1 || b.Affected != 0 {
		t.Errorf("TA B (4 affected) released: %+v", b)
	}
}
