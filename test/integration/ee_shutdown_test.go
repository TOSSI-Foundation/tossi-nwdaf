// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

const (
	nfInstanceKind = "nf-instance"
	amfType        = "AMF"
)

// eventLog records requests from several servers in the order they arrive.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *eventLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// h2cServer serves h on loopback with HTTP/1.1 and h2c, as the NWDAF's SBI client may use
// either for http:// peers.
func h2cServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.Config.Protocols = protocols(true, false, true)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

// TestShutdownOrderEventExposure: at SIGTERM the runtime deletes its Event Exposure
// subscriptions before the NRF status subscriptions, when they are enabled, and both before
// it deregisters. In the default mode (nrf.statusSubscriptions false) no status subscription
// is created or deleted. The AMF is a minimal stand-in answering as TS 29.518 says; it is not
// the TossiCore AMF.
func TestShutdownOrderEventExposure(t *testing.T) {
	for _, status := range []bool{false, true} {
		name := "discovery only"
		if status {
			name = "status subscriptions"
		}
		t.Run(name, func(t *testing.T) {
			log := &eventLog{}
			amf := h2cServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				log.add("AMF " + r.Method)
				switch r.Method {
				case http.MethodPost:
					var req struct {
						Subscription json.RawMessage `json:"subscription"`
					}
					body, err := io.ReadAll(r.Body)
					if err == nil {
						err = json.Unmarshal(body, &req)
					}
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					uri := "http://" + r.Host + r.URL.Path + "/1"
					w.Header().Set("Location", uri)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					if err := json.NewEncoder(w).Encode(map[string]any{"subscription": req.Subscription, "subscriptionId": uri}); err != nil {
						t.Errorf("AMF stand-in: %v", err)
					}
				case http.MethodDelete:
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))

			nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
			target, err := url.Parse(nrf.URL())
			if err != nil {
				t.Fatal(err)
			}
			proxy := httputil.NewSingleHostReverseProxy(target)
			nrfFront := h2cServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete || (r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/subscriptions")) {
					kind := nfInstanceKind
					if strings.Contains(r.URL.Path, "/subscriptions") {
						kind = "status-subscription"
					}
					log.add("NRF " + r.Method + " " + kind)
				}
				proxy.ServeHTTP(w, r)
			}))

			rt := startRuntime(t, "http", nil, nil, func(c *factory.Configuration) {
				c.NrfUri = nrfFront.URL
				c.ResolvedRegisterAddr = loopback
				c.Nrf.StatusSubscriptions = &status
				on, off := true, false
				c.DataCollection.StartDelay = 100 * time.Millisecond
				c.DataCollection.UnsubscribeOnShutdown = &on
				c.DataCollection.Amf = &factory.AmfCollection{
					Enabled: &on, AnyUe: &on, Trigger: "CONTINUOUS", RequestedExpiry: time.Hour,
					Events: []factory.AmfEvent{{Type: "REGISTRATION_STATE_REPORT"}},
				}
				c.DataCollection.Smf = &factory.SmfCollection{Enabled: &off}
				c.DataCollection.StaticProducers = []factory.StaticProducer{
					{NfType: amfType, NfInstanceId: "a1000000-0000-4000-8000-000000000001", ApiRoot: amf.URL},
				}
			})
			waitReady(t, rt)
			waitFor(t, "AMF subscription", func() bool {
				for _, s := range rt.DataCollection.Subscriptions() {
					if s.State == "ACTIVE" {
						return true
					}
				}
				return false
			})
			if status {
				// Both NFStatusSubscribe answers processed by the NWDAF, not only received by the
				// NRF: each is recorded as a missing-location deviation in the status manager's
				// loop just before it is kept, and the loop ends before the shutdown unsubscribes.
				// A subscribe still in flight at shutdown is not deleted.
				metricsURL := "http://" + rt.MetricsAddr().String() + "/metrics"
				waitFor(t, "status subscriptions known to the NWDAF", func() bool {
					resp, err := get(t, client(protocols(true, false, false), nil), metricsURL)
					if err != nil {
						return false
					}
					body, err := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					return err == nil && strings.Contains(string(body),
						`nwdaf_sbi_peer_deviation_total{kind="missing-location",peer="NRF"} 2`+"\n")
				})
			}

			ctx, cancel := contextWithTimeout(10 * time.Second)
			defer cancel()
			if err := rt.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			var order []string
			for _, e := range log.all() {
				if e != "AMF POST" && e != "NRF POST status-subscription" {
					order = append(order, e)
				}
			}
			want := []string{"AMF DELETE", "NRF DELETE nf-instance"}
			if status {
				want = []string{"AMF DELETE", "NRF DELETE status-subscription", "NRF DELETE status-subscription", "NRF DELETE nf-instance"}
			}
			if strings.Join(order, ",") != strings.Join(want, ",") {
				t.Errorf("shutdown order %v, want %v (full log %v)", order, want, log.all())
			}
			posts := 0
			for _, e := range log.all() {
				if e == "NRF POST status-subscription" {
					posts++
				}
			}
			if wantPosts := map[bool]int{false: 0, true: 2}[status]; posts != wantPosts {
				t.Errorf("%d NFStatusSubscribe requests, want %d", posts, wantPosts)
			}
		})
	}
}
