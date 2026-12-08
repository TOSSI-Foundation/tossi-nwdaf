// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package ueprivate is the only place in the NWDAF where observations of one UE are joined, for
// the aggregate analytics that cannot be computed otherwise.
//
// Rules it enforces:
//   - A UE identity (SUPI) is replaced on arrival by HMAC-SHA256(k_w, SUPI). k_w is a random
//     256-bit key of the current window, held in memory only, never logged or persisted, and
//     overwritten when the window closes. A new process draws new keys: no pseudonym is stable
//     across windows or restarts. The SUPI itself is not kept.
//   - Per pseudonym only what the classifiers need is kept, for one window: the TAIs and cells
//     seen (bounded), the last two cells and two counters. No timestamp, no trajectory.
//   - When a window closes, each pseudonym is classified, the per-area counts are kept and every
//     per-pseudonym record is dropped. Only counts outlive a window.
//   - Counts leave the package only through Released, which applies k on the final output
//     population (affected ≥ K and unaffected ≥ K in each window), skips incomplete windows (the
//     first after a start, one that hit the UE bound), leaves out windows the collection did not
//     cover (CollectionState, MarkIncomplete: the AMF location reports were not complete for the
//     whole window) and sums whole windows only, each in the period it ends in. Whether a window
//     was covered depends on the AMF subscriptions only, never on the UEs seen, so telling
//     "unavailable" from "no exception" reveals nothing below k.
//
// Windows are a fixed grid aligned to the Unix epoch, so results cannot be differenced by
// shifting a requested period.
package ueprivate

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"sort"
	"sync"
	"time"
)

// K is the minimum population of a released count, on both sides: affected and not affected.
// It is never lowered (privacy rule: aggregates only, no UE identifier; k = 5).
const K = 5

// Pseudonym is a UE's identity under one window's key.
type Pseudonym [sha256.Size]byte

// Track is what is kept of one UE in one window.
type Track struct {
	Tais        map[string]bool // the TAIs the UE was seen in (bounded by maxPlaces)
	last, prev  string          // the current cell and the one before the last change
	CellChanges int             // changes of cell
	Returns     int             // changes back to the cell left at the previous change (A→B→A)
}

// Classifier says whether a UE's track shows an exception (fixed by configuration, never by a
// request: a request cannot pick the criterion and difference two cohorts).
type Classifier func(t *Track) bool

// Counts are the released figures of one area and classifier: summed over the windows that
// passed the guard.
type Counts struct {
	Affected, Observed int
	Windows            int       // windows summed
	Suppressed         int       // complete windows left out by the guard (with or without observations)
	Uncovered          int       // windows left out because the collection did not cover them (Windows only)
	Last, Prev         *float64  // ratio of the last two released windows (trend), nil if absent
	Start              time.Time // start of the first released window: may precede the period asked for
	End                time.Time // end of the last released window
}

// Options configure the windows.
type Options struct {
	Window      time.Duration         // grid step; default 15 min
	MaxUEs      int                   // UEs held per window; default 100000
	Keep        int                   // closed windows kept (counts only); default 96
	Classifiers map[string]Classifier // by exception ID
	Now         func() time.Time
}

const maxPlaces = 16 // TAIs kept per UE and window

type window struct {
	start     time.Time
	key       []byte
	ues       map[Pseudonym]*Track
	complete  bool // started at the window start, below the UE bound
	saturated bool
}

type closed struct {
	start, end time.Time
	complete   bool
	covered    bool                      // the collection was complete from start to end and no change was marked
	observed   map[string]int            // by TAI
	affected   map[string]map[string]int // by exception ID, by TAI
}

// Windows holds the current window and the counts of the closed ones. Safe for concurrent use.
type Windows struct {
	mu     sync.Mutex
	o      Options
	cur    *window
	closed []closed
	trans  []transition // collection state changes, ascending; the first is the baseline
	marked []interval   // intervals marked incomplete (MarkIncomplete) not yet behind a closed window
}

type interval struct{ from, to time.Time }

// New returns the windows; the first window is incomplete (it starts with the process).
func New(o Options) *Windows {
	if o.Window <= 0 {
		o.Window = 15 * time.Minute
	}
	if o.MaxUEs <= 0 {
		o.MaxUEs = 100_000
	}
	if o.Keep <= 0 {
		o.Keep = 96
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	w := &Windows{o: o}
	w.cur = w.open(o.Now(), false)
	return w
}

func (w *Windows) open(now time.Time, complete bool) *window {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic(errors.New("ueprivate: no random key")) // crypto/rand does not fail on Linux
	}
	return &window{start: w.align(now), key: key, ues: map[Pseudonym]*Track{}, complete: complete}
}

func (w *Windows) align(t time.Time) time.Time { return t.Truncate(w.o.Window) }

// advance closes the current window when now is past its end, and opens the one now is in.
// Windows in which nothing called in at all (no observation anywhere) are recorded as complete
// and empty, and the window now is in is complete: the process ran through them, and every
// observation passes through advance. Whether a window held an observation is therefore never
// told by its absence (otherwise a missing window would answer 500 where an observed one answers
// 204). Only the last Keep windows are recorded, so a long gap or clock step stays bounded. w.mu
// held.
func (w *Windows) advance(now time.Time) {
	if now.Before(w.cur.start.Add(w.o.Window)) {
		return
	}
	w.closeCurrent()
	cur := w.align(now)
	first := w.cur.start.Add(w.o.Window)
	if earliest := cur.Add(-time.Duration(w.o.Keep) * w.o.Window); first.Before(earliest) {
		first = earliest
	}
	for g := first; g.Before(cur); g = g.Add(w.o.Window) {
		w.closed = append(w.closed, closed{
			start: g, end: g.Add(w.o.Window), complete: true, covered: w.coveredLocked(g, g.Add(w.o.Window)),
			observed: map[string]int{}, affected: map[string]map[string]int{},
		})
	}
	if len(w.closed) > w.o.Keep {
		w.closed = w.closed[len(w.closed)-w.o.Keep:]
	}
	w.cur = w.open(now, true)
	w.prune()
}

// coveredLocked: the collection was complete at from and stayed so until to, and no marked
// interval overlaps [from, to). w.mu held.
func (w *Windows) coveredLocked(from, to time.Time) bool {
	for _, m := range w.marked {
		if m.from.Before(to) && m.to.After(from) {
			return false
		}
	}
	up := false
	for _, t := range w.trans {
		switch {
		case !t.at.After(from):
			up = t.up // the state at from
		case t.at.Before(to):
			if !t.up {
				return false // a change to incomplete inside the window
			}
		}
	}
	return up
}

// prune drops the state changes and marks no open window can need, keeping the last change before
// the current window as the baseline. w.mu held.
func (w *Windows) prune() {
	cut := w.cur.start
	i := 0
	for i+1 < len(w.trans) && !w.trans[i+1].at.After(cut) {
		i++
	}
	w.trans = w.trans[i:]
	keep := w.marked[:0]
	for _, m := range w.marked {
		if m.to.After(cut) {
			keep = append(keep, m)
		}
	}
	w.marked = keep
}

// CollectionState reports the state of the collection the windows depend on (the AMF location
// reports) at at: complete when at least one AMF is followed and every AMF subscription is active.
// Repeated states are ignored; a window is covered only if the collection was complete for all of
// it. Before the first report the collection counts as incomplete (fail closed).
func (w *Windows) CollectionState(complete bool, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := len(w.trans)
	if n > 0 && w.trans[n-1].up == complete {
		return
	}
	if n > 0 && at.Before(w.trans[n-1].at) {
		at = w.trans[n-1].at // never out of order
	}
	w.trans = append(w.trans, transition{at: at, up: complete})
}

// MarkIncomplete marks every window overlapping [from, to) as not covered (an AMF instance that
// appeared or left: the NWDAF learns of it only later, so its reports may be missing). reason is for
// the caller's logs; the windows keep only the mark.
func (w *Windows) MarkIncomplete(from, to time.Time, _ string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.advance(w.o.Now())
	for i := range w.closed {
		c := &w.closed[i]
		if c.start.Before(to) && c.end.After(from) {
			c.covered = false
		}
	}
	w.marked = append(w.marked, interval{from: from, to: to})
}

// Tick closes the current window if its time is over, so its key and per-pseudonym tracks go
// when the window ends even when no observation or query arrives (the runtime calls it
// periodically).
func (w *Windows) Tick() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.advance(w.o.Now())
}

func (w *Windows) closeCurrent() {
	c := closed{
		start: w.cur.start, end: w.cur.start.Add(w.o.Window), complete: w.cur.complete && !w.cur.saturated,
		observed: map[string]int{}, affected: map[string]map[string]int{},
	}
	c.covered = w.coveredLocked(c.start, c.end)
	for _, t := range w.cur.ues {
		for tai := range t.Tais {
			c.observed[tai]++
		}
		for id, classify := range w.o.Classifiers {
			if !classify(t) {
				continue
			}
			if c.affected[id] == nil {
				c.affected[id] = map[string]int{}
			}
			for tai := range t.Tais {
				c.affected[id][tai]++
			}
		}
	}
	clear(w.cur.key) // the key goes with the window
	w.cur.ues = nil
	w.closed = append(w.closed, c)
	if len(w.closed) > w.o.Keep {
		w.closed = w.closed[len(w.closed)-w.o.Keep:]
	}
}

// ObserveCell records that the UE identified by supi is in cell of tai now. supi is used for the
// HMAC only and not kept; empty arguments are ignored.
func (w *Windows) ObserveCell(supi, tai, cell string) {
	if supi == "" || tai == "" || cell == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.advance(w.o.Now())
	p := w.pseudonym(supi)
	t := w.cur.ues[p]
	if t == nil {
		if len(w.cur.ues) >= w.o.MaxUEs {
			w.cur.saturated = true // counts of this window would be biased: never released
			return
		}
		t = &Track{Tais: map[string]bool{}}
		w.cur.ues[p] = t
	}
	if len(t.Tais) < maxPlaces {
		t.Tais[tai] = true
	}
	switch {
	case t.last == "":
		t.last = cell
	case cell != t.last:
		if cell == t.prev {
			t.Returns++
		}
		t.prev, t.last = t.last, cell
		t.CellChanges++
	}
}

func (w *Windows) pseudonym(supi string) Pseudonym {
	m := hmac.New(sha256.New, w.cur.key)
	m.Write([]byte(supi))
	var p Pseudonym
	copy(p[:], m.Sum(nil))
	return p
}

// Released returns the counts of exception id in tai over the complete windows that end in
// (from, to], were covered by the collection (otherwise counted in Uncovered) and pass the guard:
// at least K affected and K not affected UEs. A window failing it,
// including one without any observation in tai, is counted in Suppressed and adds nothing, so the
// answer does not tell a TA with one UE from a TA with none. A window is reported in the period it ends in, whole
// (like a PM granularity period): a period always contains the window that completes in it, and
// a result may cover up to one window length before from; it never covers part of a window.
func (w *Windows) Released(id, tai string, from, to time.Time) Counts {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.advance(w.o.Now())
	var c Counts
	var ratios []float64
	for _, cw := range w.closed {
		if !cw.end.After(from) || cw.end.After(to) || !cw.complete {
			continue
		}
		if !cw.covered {
			c.Uncovered++ // the collection did not cover it: no data, whatever the UEs
			continue
		}
		obs := cw.observed[tai]
		aff := cw.affected[id][tai]
		if aff < K || obs-aff < K {
			c.Suppressed++
			continue
		}
		c.Affected += aff
		c.Observed += obs
		c.Windows++
		if c.Start.IsZero() {
			c.Start = cw.start
		}
		c.End = cw.end
		ratios = append(ratios, float64(aff)/float64(obs))
	}
	if n := len(ratios); n > 0 {
		c.Last = &ratios[n-1]
		if n > 1 {
			c.Prev = &ratios[n-2]
		}
	}
	return c
}

// Areas returns the TAIs with observations in a closed window ending in (from, to], sorted.
func (w *Windows) Areas(from, to time.Time) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.advance(w.o.Now())
	seen := map[string]bool{}
	for _, cw := range w.closed {
		if !cw.end.After(from) || cw.end.After(to) {
			continue
		}
		for tai := range cw.observed {
			seen[tai] = true
		}
	}
	out := make([]string, 0, len(seen))
	for t := range seen {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// Step is the window length.
func (w *Windows) Step() time.Duration { return w.o.Window }

// PingPong is the classifier of PING_PONG_ACROSS_CELLS: at least minReturns changes back to the
// cell left at the previous change within one window (A→B→A counts one).
func PingPong(minReturns int) Classifier {
	return func(t *Track) bool { return t.Returns >= minReturns }
}
