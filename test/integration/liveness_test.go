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
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
)

// TestLivenessThroughNRFOutage: with no NRF at all, readiness fails, but the
// registration loop keeps retrying and beating, so /healthz stays alive, here with a 1 s
// watchdog floor, far below the 5 min default. A dependency outage is not a stalled loop.
func TestLivenessThroughNRFOutage(t *testing.T) {
	rt := startRuntime(t, "http", nil, nil, func(c *factory.Configuration) {
		c.NrfUri = "http://127.0.0.1:1" // nothing listens: every NRF request fails at once
		c.Nrf.RegistrationRetry = 200 * time.Millisecond
		c.Liveness.WatchdogTimeout = time.Second
	})
	healthURL := "http://" + rt.MetricsAddr().String() + "/healthz"
	deadline := time.Now().Add(3 * time.Second)
	for checks := 0; time.Now().Before(deadline); checks++ {
		resp, err := get(t, client(protocols(true, false, false), nil), healthURL)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("/healthz = %d %q (%v) after %d checks, with the NRF down", resp.StatusCode, body, err, checks)
		}
		if code, _ := readyz(t, rt); code != http.StatusServiceUnavailable {
			t.Fatalf("/readyz = %d with the NRF down, want 503", code)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
