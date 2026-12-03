// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Unit tests: handlers are called in memory; no listener is opened.

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	return w
}

func TestReadiness(t *testing.T) {
	h := NewHealth()
	mux := NewMux(New("test"), h)

	if w := get(t, mux, "/readyz"); w.Code != http.StatusServiceUnavailable ||
		w.Body.String() != "not ready: no readiness checks registered\n" {
		t.Errorf("no checks: %d %q", w.Code, w.Body)
	}

	sbiUp := false
	h.AddReadinessCheck("sbi", func() (bool, string) { return sbiUp, "SBI listener not started" })
	h.AddReadinessCheck("nrf", func() (bool, string) { return true, "" })

	if w := get(t, mux, "/readyz"); w.Code != http.StatusServiceUnavailable ||
		w.Body.String() != "not ready: sbi: SBI listener not started\n" {
		t.Errorf("failing check: %d %q", w.Code, w.Body)
	}

	sbiUp = true
	if w := get(t, mux, "/readyz"); w.Code != http.StatusOK || w.Body.String() != "ok: sbi, nrf\n" {
		t.Errorf("all checks pass: %d %q", w.Code, w.Body)
	}

	h.SetShuttingDown()
	if w := get(t, mux, "/readyz"); w.Code != http.StatusServiceUnavailable || w.Body.String() != "not ready: shutting down\n" {
		t.Errorf("shutting down: %d %q", w.Code, w.Body)
	}
}

func TestLivenessDoesNotDependOnReadiness(t *testing.T) {
	h := NewHealth()
	h.AddReadinessCheck("nrf", func() (bool, string) { return false, "NRF unreachable" })
	h.SetShuttingDown()
	if w := get(t, NewMux(New("test"), h), "/healthz"); w.Code != http.StatusOK || w.Body.String() != "ok: alive\n" {
		t.Errorf("/healthz = %d %q", w.Code, w.Body)
	}
}

func TestMetricsExposition(t *testing.T) {
	m := New("1.2.3")
	m.ObserveInbound("nnwdaf-analyticsinfo", "/nnwdaf-analyticsinfo/v1/analytics", "GET", 400)
	m.ObservePeerDeviation("NRF", "missing-location")
	m.ObservePeerDeviation("NRF", "missing-location")
	body := get(t, NewMux(m, NewHealth()), "/metrics").Body.String()
	for _, want := range []string{
		"# TYPE nwdaf_sbi_peer_deviation_total counter",
		`nwdaf_sbi_peer_deviation_total{kind="missing-location",peer="NRF"} 2`,
		`nwdaf_build_info{version="1.2.3"} 1`,
		`nwdaf_sbi_inbound_requests_total{api="nnwdaf-analyticsinfo",method="GET",route="/nnwdaf-analyticsinfo/v1/analytics",status="400"} 1`,
		"nwdaf_sbi_dropped_handshake_probes_total",
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output lacks %q", want)
		}
	}
}

func TestOnlyGetIsServed(t *testing.T) {
	w := httptest.NewRecorder()
	NewMux(New("test"), NewHealth()).ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/metrics", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /metrics = %d", w.Code)
	}
}
