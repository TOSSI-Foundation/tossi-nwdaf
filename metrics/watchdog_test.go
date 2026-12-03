// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package metrics

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

type fakeNow struct{ t time.Time }

func (f *fakeNow) now() time.Time { return f.t }

// TestWatchdog: a loop that beat recently is alive; one silent for longer than
// max(watchdogTimeout, 3 × its announced wait) makes /healthz 503 "not alive"; an ended loop no
// longer counts; with no loop running, the process is alive.
func TestWatchdog(t *testing.T) {
	clk := &fakeNow{t: time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)}
	h := NewHealth()
	h.SetWatchdog(5*time.Minute, clk.now)
	mux := NewMux(New("test"), h)
	if w := get(t, mux, "/healthz"); w.Code != http.StatusOK || w.Body.String() != "ok: alive\n" {
		t.Fatalf("no loops: %d %q", w.Code, w.Body)
	}

	h.Beat("data-collection", time.Minute)     // limit max(5m, 3m) = 5m
	h.Beat("nrf-registration", 10*time.Minute) // limit max(5m, 30m) = 30m
	clk.t = clk.t.Add(5 * time.Minute)
	if w := get(t, mux, "/healthz"); w.Code != http.StatusOK {
		t.Fatalf("at the limit: %d %q", w.Code, w.Body)
	}
	clk.t = clk.t.Add(time.Second)
	w := get(t, mux, "/healthz")
	if w.Code != http.StatusServiceUnavailable || !strings.HasPrefix(w.Body.String(), "not alive: loop data-collection silent for 5m1s (limit 5m0s)") {
		t.Fatalf("stalled data collection: %d %q", w.Code, w.Body)
	}
	h.Beat("data-collection", time.Minute)
	if w := get(t, mux, "/healthz"); w.Code != http.StatusOK {
		t.Fatalf("after a beat: %d %q", w.Code, w.Body)
	}

	// The registrar announced a 10 min wait: alive until 30 min.
	clk.t = clk.t.Add(24 * time.Minute) // 29m1s after its beat
	h.Beat("data-collection", time.Minute)
	if w := get(t, mux, "/healthz"); w.Code != http.StatusOK {
		t.Fatalf("registrar within 3 × its wait: %d %q", w.Code, w.Body)
	}
	clk.t = clk.t.Add(time.Minute)
	h.Beat("data-collection", time.Minute)
	if w := get(t, mux, "/healthz"); w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "nrf-registration") {
		t.Fatalf("stalled registrar: %d %q", w.Code, w.Body)
	}
	h.StopLoop("nrf-registration") // ended at shutdown: no longer followed
	if w := get(t, mux, "/healthz"); w.Code != http.StatusOK {
		t.Fatalf("after the loop ended: %d %q", w.Code, w.Body)
	}
}

// TestWatchdogOff: without SetWatchdog (watchdogTimeout not applied) liveness is the process
// answering.
func TestWatchdogOff(t *testing.T) {
	h := NewHealth()
	h.Beat("data-collection", time.Nanosecond)
	time.Sleep(time.Millisecond)
	if ok, reason := h.Alive(); !ok {
		t.Fatalf("watchdog off: %s", reason)
	}
}
