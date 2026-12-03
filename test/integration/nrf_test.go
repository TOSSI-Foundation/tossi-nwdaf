// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/service"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

// The tests in this file run the whole NWDAF runtime against the in-process FAKE NRF
// (test/fakenrf). They do not show interoperability with a running TossiCore NRF.

func readyz(t *testing.T, rt *service.Runtime) (int, string) {
	t.Helper()
	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.MetricsAddr().String()+"/readyz")
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err.Error()
	}
	return resp.StatusCode, string(b)
}

func waitReady(t *testing.T, rt *service.Runtime) {
	t.Helper()
	waitFor(t, "readiness", func() bool {
		status, _ := readyz(t, rt)
		return status == http.StatusOK
	})
}

func useNRF(nrf *fakenrf.NRF) func(*factory.Configuration) {
	return func(c *factory.Configuration) { c.NrfUri = nrf.URL() }
}

func TestRuntimeStartsWithUnavailableNRF(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
	nrf.SetDown(true)
	rt := startRuntime(t, "http", nil, nil, useNRF(nrf))

	// The fake drops every connection: wait until registration has been tried and has
	// failed at least twice (registrationRetry is 100ms), then check readiness.
	waitFor(t, "two failed registration attempts", func() bool { return nrf.Dropped() >= 2 })
	status, body := readyz(t, rt)
	if status != http.StatusServiceUnavailable || !strings.Contains(body, "nrf: not yet registered with the NRF") {
		t.Fatalf("/readyz with the NRF down = %d %q", status, body)
	}

	nrf.SetDown(false)
	waitReady(t, rt)
	id := registeredID(t, nrf)
	// Readiness follows the registration (PUT). The TossiCore-like NRF drops nwdafInfo at
	// registration, and the NWDAF adds it with a separate PATCH right after, so the
	// stored profile can still lack it when /readyz first answers 200. Wait for the PATCH
	// to arrive rather than reading the profile at once.
	waitFor(t, "nwdafInfo in the NRF's profile", func() bool { return nrf.Profile(id)["nwdafInfo"] != nil })
	p := nrf.Profile(id)
	if p["nfType"] != "NWDAF" || p["fqdn"] != advertised {
		t.Fatalf("profile in the NRF = %v", p)
	}
	if info, _ := p["nwdafInfo"].(map[string]any); !reflect.DeepEqual(info["servingNfTypeList"], []any{"AMF", "SMF"}) {
		t.Fatalf("nwdafInfo in the NRF = %v, want servingNfTypeList [AMF SMF]", p["nwdafInfo"])
	}
}

// registeredID returns the NF instance ID of the last registration (PUT) the fake saw.
func registeredID(t *testing.T, nrf *fakenrf.NRF) string {
	t.Helper()
	var id string
	for _, r := range nrf.Requests() {
		if r.Method == http.MethodPut {
			id = r.Path[strings.LastIndex(r.Path, "/")+1:]
		}
	}
	if id == "" {
		t.Fatalf("no registration in %v", nrf.Requests())
	}
	return id
}

func TestRuntimeRegistersOverTLSWithConfiguredCA(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, TLS: true})
	caFile := nrf.CAFile(t)
	rt := startRuntime(t, "http", nil, nil, useNRF(nrf), func(c *factory.Configuration) { c.SbiClient.CaFile = caFile })
	waitReady(t, rt)
	if r := nrf.Requests()[0]; r.Method != http.MethodPut || r.Proto != "HTTP/2.0" {
		t.Fatalf("first NRF request %s over %s, want PUT over HTTP/2.0", r.Method, r.Proto)
	}
}

// TestShutdownDeregisters runs against a fake that takes as long as the TossiCore NRF to
// deregister (it waits 1 s before deleting): readiness is already 503 while the DELETE is
// in flight, the shutdown waits for the NRF's answer, and the profile is gone afterwards.
func TestShutdownDeregisters(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, DeregisterDelay: fakenrf.TossiCoreDeregisterDelay})
	rt := startRuntime(t, "http", nil, nil, useNRF(nrf))
	waitReady(t, rt)

	ctx, cancel := contextWithTimeout(5 * time.Second)
	defer cancel()
	begin := time.Now()
	done := make(chan error, 1)
	go func() { done <- rt.Shutdown(ctx) }()
	// The fake records the DELETE when it arrives, then waits before answering.
	waitFor(t, "the DELETE to reach the NRF", func() bool { return nrf.Count(http.MethodDelete) == 1 })
	if status, body := readyz(t, rt); status != http.StatusServiceUnavailable {
		t.Errorf("/readyz during deregistration = %d %q, want 503", status, body)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took < fakenrf.TossiCoreDeregisterDelay {
		t.Errorf("Shutdown returned after %s, before the NRF answered the DELETE", took)
	}
	if nrf.Count(http.MethodDelete) != 1 {
		t.Fatalf("NRF requests: %+v, want one DELETE", nrf.Requests())
	}
	for _, r := range nrf.Requests() {
		if r.Method == http.MethodPut {
			if p := nrf.Profile(r.Path[strings.LastIndex(r.Path, "/")+1:]); p != nil {
				t.Fatal("profile still in the NRF after shutdown")
			}
		}
	}
}

// TestShutdownWithNRFDown: the NRF is unreachable when the NWDAF stops; deregistration
// fails, is reported, and does not hold up the rest of the shutdown.
func TestShutdownWithNRFDown(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
	rt := startRuntime(t, "http", nil, pingRoute, useNRF(nrf))
	waitReady(t, rt)
	nrf.SetDown(true)

	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	begin := time.Now()
	err := rt.Shutdown(ctx)
	if err == nil || !strings.Contains(err.Error(), "deregistration") {
		t.Fatalf("Shutdown error = %v, want the deregistration failure reported", err)
	}
	if took := time.Since(begin); took > 6*time.Second {
		t.Errorf("Shutdown took %s with the NRF down", took)
	}
	if _, err := dial(t, rt.SBIAddr().String(), 200*time.Millisecond); err == nil {
		t.Error("SBI listener still open after Shutdown")
	}
}
