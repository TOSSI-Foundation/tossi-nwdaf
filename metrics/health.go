// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// Check reports whether one condition holds, and why not when it does not.
type Check func() (ok bool, reason string)

// Health answers the liveness and readiness probes.
//
// Liveness says that the process answers and its loops run (the watchdog, Beat): it never
// depends on the NRF or MongoDB, so an outage of those does not make Kubernetes restart the
// NWDAF.
// Readiness combines named checks (the SBI listener, NRF registration and the store) and
// turns false as soon as shutdown begins.
type Health struct {
	mu           sync.RWMutex
	names        []string
	checks       map[string]Check
	shuttingDown bool

	// The liveness watchdog: the process loops beat, see Beat.
	wmu      sync.Mutex
	loops    map[string]beat
	minLimit time.Duration // liveness.watchdogTimeout; zero: no watchdog
	now      func() time.Time
}

type beat struct {
	at     time.Time
	within time.Duration // the loop's announced wait until its next beat
}

func NewHealth() *Health {
	return &Health{checks: map[string]Check{}, loops: map[string]beat{}, now: time.Now}
}

// SetWatchdog turns the liveness watchdog on with the floor of its limit
// (liveness.watchdogTimeout); now is the clock, time.Now when nil.
func (h *Health) SetWatchdog(minLimit time.Duration, now func() time.Time) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	h.minLimit = minLimit
	if now != nil {
		h.now = now
	}
}

// Beat records that loop is running and will beat again within the given wait: before each
// sleep with the time it will sleep, and between the bounded operations of a long pass. The loop
// counts as stalled once it has been silent for max(watchdogTimeout, 3 × within). Every
// operation of the loops is bounded by its own timeout, so an unreachable NRF or MongoDB slows
// a pass but does not silence the loop.
func (h *Health) Beat(loop string, within time.Duration) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	h.loops[loop] = beat{at: h.now(), within: max(within, 0)}
}

// StopLoop removes loop from the watchdog once it has ended (shutdown).
func (h *Health) StopLoop(loop string) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	delete(h.loops, loop)
}

// Alive reports whether every running loop has beaten within its limit. It depends on no
// external system: a loop that has not started yet, or has ended, does not count.
func (h *Health) Alive() (bool, string) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	if h.minLimit <= 0 {
		return true, "alive"
	}
	names := make([]string, 0, len(h.loops))
	for name := range h.loops {
		names = append(names, name)
	}
	sort.Strings(names)
	now := h.now()
	for _, name := range names {
		b := h.loops[name]
		limit := max(h.minLimit, 3*b.within)
		if silent := now.Sub(b.at); silent > limit {
			return false, fmt.Sprintf("loop %s silent for %s (limit %s)", name, silent.Round(time.Second), limit)
		}
	}
	return true, "alive"
}

// AddReadinessCheck adds or replaces a named readiness condition.
func (h *Health) AddReadinessCheck(name string, check Check) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.checks[name]; !exists {
		h.names = append(h.names, name)
	}
	h.checks[name] = check
}

// SetShuttingDown makes readiness fail from now on, so that the Service stops sending
// new requests while in-flight ones finish.
func (h *Health) SetShuttingDown() {
	h.mu.Lock()
	h.shuttingDown = true
	h.mu.Unlock()
}

// Ready evaluates the readiness checks in the order they were added.
func (h *Health) Ready() (bool, string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.shuttingDown {
		return false, "shutting down"
	}
	if len(h.names) == 0 {
		return false, "no readiness checks registered"
	}
	var ok []string
	for _, name := range h.names {
		good, reason := h.checks[name]()
		if !good {
			return false, name + ": " + reason
		}
		ok = append(ok, name)
	}
	return true, strings.Join(ok, ", ")
}

// LivenessHandler answers "ok: alive", or 503 "not alive: <loop> silent for ..." when a process
// loop has stalled (Alive).
func (h *Health) LivenessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ok, reason := h.Alive()
		writeAs(w, ok, reason, "not alive: ")
	})
}

// ReadinessHandler answers 200 "ok: <checks>" or 503 "not ready: <reason>".
func (h *Health) ReadinessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ok, reason := h.Ready()
		write(w, ok, reason)
	})
}

// write uses the same plain-text form as the TossiCore AMF health endpoint.
func write(w http.ResponseWriter, ok bool, reason string) { writeAs(w, ok, reason, "not ready: ") }

func writeAs(w http.ResponseWriter, ok bool, reason, failure string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	body := "ok: " + reason + "\n"
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		body = failure + reason + "\n"
	}
	if _, err := io.WriteString(w, body); err != nil {
		logger.AppLog.Debugw("Could not write health response", "error", err)
	}
}
