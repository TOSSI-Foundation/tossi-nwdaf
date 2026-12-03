// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package clock abstracts time so that timer-driven loops (NRF heartbeats, retries) can be
// tested deterministically with a manual clock.
package clock

import (
	"sort"
	"sync"
	"time"
)

// Clock is the subset of time used by the NWDAF's loops.
type Clock interface {
	Now() time.Time
	// After returns a channel that receives the time once d has elapsed.
	After(d time.Duration) <-chan time.Time
}

// Real is the wall clock.
type Real struct{}

func (Real) Now() time.Time                         { return time.Now() }
func (Real) After(d time.Duration) <-chan time.Time { return time.After(d) }

// Manual is a clock that only moves when Advance is called. It is safe for concurrent use.
type Manual struct {
	mu      sync.Mutex
	now     time.Time
	waiters []waiter
	changed chan struct{}
}

type waiter struct {
	at time.Time
	ch chan time.Time
}

// NewManual returns a manual clock set to start.
func NewManual(start time.Time) *Manual {
	return &Manual{now: start, changed: make(chan struct{})}
}

func (m *Manual) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *Manual) After(d time.Duration) <-chan time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- m.now
		return ch
	}
	m.waiters = append(m.waiters, waiter{at: m.now.Add(d), ch: ch})
	m.notify()
	return ch
}

// Advance moves the clock forward and fires every timer that has become due.
func (m *Manual) Advance(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
	sort.Slice(m.waiters, func(i, j int) bool { return m.waiters[i].at.Before(m.waiters[j].at) })
	kept := m.waiters[:0]
	for _, w := range m.waiters {
		if !w.at.After(m.now) {
			w.ch <- m.now
		} else {
			kept = append(kept, w)
		}
	}
	m.waiters = kept
	m.notify()
}

// Pending returns the delays, from now, of the timers still waiting.
func (m *Manual) Pending() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]time.Duration, 0, len(m.waiters))
	for _, w := range m.waiters {
		out = append(out, w.at.Sub(m.now))
	}
	return out
}

// WaitForTimer blocks until at least one timer is pending or the deadline passes, and
// returns the shortest pending delay. Tests use it to know a loop is waiting.
func (m *Manual) WaitForTimer(deadline time.Duration) (time.Duration, bool) {
	limit := time.After(deadline)
	for {
		m.mu.Lock()
		if len(m.waiters) > 0 {
			shortest := m.waiters[0].at.Sub(m.now)
			for _, w := range m.waiters[1:] {
				if d := w.at.Sub(m.now); d < shortest {
					shortest = d
				}
			}
			m.mu.Unlock()
			return shortest, true
		}
		changed := m.changed
		m.mu.Unlock()
		select {
		case <-changed:
		case <-limit:
			return 0, false
		}
	}
}

func (m *Manual) notify() {
	close(m.changed)
	m.changed = make(chan struct{})
}
