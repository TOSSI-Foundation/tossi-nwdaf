// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package fakepeer

// Discovery-only mode (nrf.statusSubscriptions false, the default): logic tests against the
// fake NRF. TossiCore evidence comes from the real NRF (test/integration/realnrf_oi14_test.go).

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

// subscriptionRequests returns the requests to the NFStatusSubscribe / NFStatusUnsubscribe
// resources.
func subscriptionRequests(nrf *fakenrf.NRF) []string {
	var out []string
	for _, r := range nrf.Requests() {
		if strings.HasPrefix(r.Path, "/nnrf-nfm/v1/subscriptions") {
			out = append(out, r.Method+" "+r.Path)
		}
	}
	return out
}

// TestDiscoveryOnlyMode: with status subscriptions disabled the manager sends no
// NFStatusSubscribe and no NFStatusUnsubscribe, at start, on the retry interval, on any
// reconciliation or at shutdown. It waits a whole reconcile interval between passes
// (never the shorter retry interval), and discovery alone converges: a new producer and
// a new API root after one interval, a deregistered or silently expired producer GONE
// after two missed discoveries.
func TestDiscoveryOnlyMode(t *testing.T) {
	for _, mode := range []fakenrf.Mode{fakenrf.ThreeGPP, fakenrf.TossiCore} {
		t.Run(modeName[mode], func(t *testing.T) {
			h := startManagerWith(t, mode, false)
			if _, ok := roots(h.inv, "AMF")[amf1]; !ok {
				t.Fatal("initial AMF not discovered")
			}
			// step waits until the manager sleeps, checks that it sleeps a whole reconcile
			// interval, and runs one reconciliation.
			step := func(what string) {
				t.Helper()
				d, ok := h.clk.WaitForTimer(5 * time.Second)
				if !ok || d != time.Minute {
					t.Fatalf("%s: the manager waits %s (%t), want the reconcile interval 1m0s", what, d, ok)
				}
				before := h.nrf.Count(http.MethodGet)
				h.clk.Advance(d)
				waitUntil(t, what, func() bool { return h.nrf.Count(http.MethodGet) >= before+2 })
			}

			// A new producer: no notification (nothing is subscribed); found by the next
			// discovery.
			if err := h.nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.3", 29518)); err != nil {
				t.Fatal(err)
			}
			if _, ok := roots(h.inv, "AMF")[amf2]; ok {
				t.Fatal("a new producer appeared before any discovery")
			}
			step("reconciliation 1")
			if got := roots(h.inv, "AMF")[amf2]; got != "http://10.0.0.3:29518" {
				t.Fatalf("new producer after one interval: root %q", got)
			}

			// A new API root (NFRegister replacing the profile): one interval.
			if err := h.nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.4", 29518)); err != nil {
				t.Fatal(err)
			}
			step("reconciliation 2")
			if got := roots(h.inv, "AMF")[amf2]; got != "http://10.0.0.4:29518" {
				t.Fatalf("changed root after one interval: %q", got)
			}

			// NFDeregister of amf2 and silent expiry of amf1: GONE after two misses.
			if err := h.nrf.DeregisterProducer(amf2); err != nil {
				t.Fatal(err)
			}
			h.nrf.ExpireProducer(amf1)
			step("reconciliation 3")
			if got := roots(h.inv, "AMF"); len(got) != 2 {
				t.Fatalf("after one miss: %v, want both AMFs still present", got)
			}
			step("reconciliation 4")
			if got := roots(h.inv, "AMF"); len(got) != 0 {
				t.Fatalf("after two misses: %v, want none", got)
			}
			if _, ok := roots(h.inv, "SMF")[staticS]; !ok {
				t.Error("the static producer was removed")
			}

			// Shutdown sends nothing either.
			h.stop()
			<-h.m.Done()
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := h.m.Unsubscribe(sctx); err != nil {
				t.Fatal(err)
			}
			if got := subscriptionRequests(h.nrf); len(got) != 0 {
				t.Errorf("status subscription requests in discovery-only mode: %v", got)
			}
			if got := h.m.Subscriptions(); len(got) != 0 {
				t.Errorf("manager holds subscriptions: %v", got)
			}
			if got := h.devs.get(); len(got) != 0 {
				t.Errorf("deviations %v: discovery produces none", got)
			}
		})
	}
}
