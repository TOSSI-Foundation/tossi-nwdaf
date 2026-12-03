// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package fakepeer

// NF status following against the fake NRF in both modes: discovery, status subscription,
// NFStatusNotify through the NWDAF's callback, inventory convergence, and unsubscription at
// shutdown.

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/callback"
	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfstatus"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
	"github.com/gin-gonic/gin"
)

const (
	nwdafID = "72874f82-aeb4-5e55-82b9-4707e6c33e61"
	amf1    = "a1000000-0000-4000-8000-000000000001"
	amf2    = "a2000000-0000-4000-8000-000000000002"
	smf1    = "51000000-0000-4000-8000-000000000001"
	smf2    = "52000000-0000-4000-8000-000000000002"
	staticS = "5f000000-0000-4000-8000-0000000000ee"
)

func TestDiscoverAndSubscribeInBothModes(t *testing.T) {
	for _, mode := range []fakenrf.Mode{fakenrf.ThreeGPP, fakenrf.TossiCore} {
		nrf := fakenrf.New(t, fakenrf.Options{Mode: mode})
		nrf.Store(fakenrf.ProducerProfile(amf1, "AMF", "namf-evts", "10.0.0.1", 29518))
		nrf.Store(fakenrf.ProducerProfile(smf1, "SMF", "nsmf-pdusession", "10.0.0.2", 29502)) // no Event Exposure
		c := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))

		res, err := c.Discover(ctx(t), gen.NFTypeAMF, gen.ServiceNameNamfEvts, nwdafID)
		if err != nil || len(res.Profiles) != 1 || res.Profiles[0].NfInstanceId != amf1 {
			t.Fatalf("mode %d: discover AMF: %+v %v", mode, res, err)
		}
		root, err := consumer.ServiceAPIRoot(res.Profiles[0], gen.ServiceNameNamfEvts)
		if err != nil || root != "http://10.0.0.1:29518" {
			t.Errorf("mode %d: API root %q %v", mode, root, err)
		}
		smfs, err := c.Discover(ctx(t), gen.NFTypeSMF, gen.ServiceNameNsmfEventExposure, nwdafID)
		if err != nil || len(smfs.Profiles) != 0 {
			t.Errorf("mode %d: an SMF without nsmf-event-exposure was discovered: %+v %v", mode, smfs, err)
		}
		last := nrf.Requests()[len(nrf.Requests())-1]
		if last.Path != "/nnrf-disc/v1/nf-instances" {
			t.Errorf("mode %d: discovery path %s", mode, last.Path)
		}

		req, err := consumer.StatusSubscriptionRequest(gen.NFTypeAMF, "http://127.0.0.1:1/cb", nwdafID, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		sub, err := c.SubscribeStatus(ctx(t), req)
		if err != nil {
			t.Fatalf("mode %d: subscribe: %v", mode, err)
		}
		if !strings.HasPrefix(sub.URI, nrf.URL()+"/nnrf-nfm/v1/subscriptions/") || !strings.HasSuffix(sub.URI, sub.ID) {
			t.Errorf("mode %d: subscription URI %q, ID %q", mode, sub.URI, sub.ID)
		}
		if missing := len(sub.Deviations) > 0; missing != (mode == fakenrf.TossiCore) {
			t.Errorf("mode %d: deviations %v", mode, sub.Deviations)
		}
		if err := c.UnsubscribeStatus(ctx(t), sub.URI); err != nil {
			t.Errorf("mode %d: unsubscribe: %v", mode, err)
		}
		if err := c.UnsubscribeStatus(ctx(t), sub.URI); err != nil {
			t.Errorf("mode %d: a second unsubscribe (404 or 204) must succeed: %v", mode, err)
		}
	}
}

// harness runs a Manager against a fake NRF, with the NWDAF's callback on a loopback
// server and a manual clock for the reconciliation.
type harness struct {
	nrf  *fakenrf.NRF
	inv  *nfctx.Inventory
	m    *nfstatus.Manager
	clk  *clock.Manual
	devs *deviations
	stop context.CancelFunc
}

var modeName = map[fakenrf.Mode]string{fakenrf.ThreeGPP: "3GPP", fakenrf.TossiCore: "TossiCore"}

// subscribeDeviations is what n NFStatusSubscribe responses of the TossiCore NRF count:
// each is a 201 without Location and with a bare subscription ID.
func subscribeDeviations(n int) map[string]int {
	return map[string]int{"NRF/missing-location": n, "NRF/relative-resource-id": n}
}

func with(m map[string]int, key string, v int) map[string]int {
	m[key] = v
	return m
}

// deviations is an interop.Recorder for tests.
type deviations struct {
	mu sync.Mutex
	n  map[string]int
}

func newDeviations() *deviations { return &deviations{n: map[string]int{}} }

func (d *deviations) ObservePeerDeviation(peer, kind string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.n[peer+"/"+kind]++
}

func (d *deviations) get() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.n)
}

// startManager runs a Manager with status subscriptions enabled (nrf.statusSubscriptions
// true; the default is false).
func startManager(t *testing.T, mode fakenrf.Mode) *harness {
	t.Helper()
	return startManagerWith(t, mode, true)
}

func startManagerWith(t *testing.T, mode fakenrf.Mode, subscriptions bool) *harness {
	t.Helper()
	return startManagerObserving(t, mode, subscriptions, nil)
}

// startManagerObserving is startManagerWith with nfstatus.Options.LoadObserver set.
func startManagerObserving(t *testing.T, mode fakenrf.Mode, subscriptions bool, observer func(gen.NrfDiscNFProfile)) *harness {
	t.Helper()
	h := &harness{nrf: fakenrf.New(t, fakenrf.Options{Mode: mode}), inv: nfctx.NewInventory(), clk: clock.NewManual(time.Unix(0, 0)), devs: newDeviations()}
	h.nrf.Store(fakenrf.ProducerProfile(amf1, "AMF", "namf-evts", "10.0.0.1", 29518))
	h.nrf.Store(fakenrf.ProducerProfile(smf1, "SMF", "nsmf-event-exposure", "10.0.0.2", 29508))

	gin.SetMode(gin.TestMode)
	engine := gin.New()
	var m *nfstatus.Manager
	engine.POST("/"+callback.API+"/"+callback.Version+callback.NFStatusNotifyPath,
		func(c *gin.Context) { callback.NFStatusNotify(m)(c) })
	srv := httptest.NewServer(engine)
	t.Cleanup(srv.Close)

	m = nfstatus.New(nfstatus.Options{
		NRF:                 consumer.NewNRF(h.nrf.URL(), newClient(t, client.Options{})),
		Inventory:           h.inv,
		NfTypes:             []gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF},
		StatusSubscriptions: subscriptions,
		NotifyURI:           srv.URL + "/" + callback.API + "/" + callback.Version + callback.NFStatusNotifyPath,
		NfInstanceID:        nwdafID,
		ReconcileInterval:   time.Minute,
		RetryInterval:       10 * time.Second,
		Static:              []nfctx.Producer{{NfInstanceID: staticS, NfType: "SMF", APIRoot: "http://emulator:29508"}},
		Clock:               h.clk,
		Deviations:          h.devs,
		LoadObserver:        observer,
	})
	h.m = m
	runCtx, cancel := context.WithCancel(context.Background())
	h.stop = cancel
	go m.Run(runCtx)
	t.Cleanup(func() { cancel(); <-m.Done() })
	if subscriptions {
		waitUntil(t, "two status subscriptions", func() bool { return len(h.nrf.StatusSubscriptions()) == 2 })
	}
	waitUntil(t, "initial discovery", func() bool { return len(h.inv.Producers("")) == 3 })
	return h
}

// reconcile advances the manual clock by one interval once the manager is waiting.
func (h *harness) reconcile(t *testing.T) {
	t.Helper()
	if _, ok := h.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the manager is not waiting on its timer")
	}
	before := h.nrf.Count(http.MethodGet)
	h.clk.Advance(time.Minute)
	waitUntil(t, "a reconciliation", func() bool { return h.nrf.Count(http.MethodGet) >= before+2 })
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func roots(inv *nfctx.Inventory, nfType string) map[string]string {
	out := map[string]string{}
	for _, p := range inv.Producers(nfType) {
		out[p.NfInstanceID] = p.APIRoot
	}
	return out
}

// TestInventoryConvergence: every producer change the inventory follows. Notifications
// converge at once; a producer that expires silently is GONE after two reconciliations.
func TestInventoryConvergence(t *testing.T) {
	for _, mode := range []fakenrf.Mode{fakenrf.ThreeGPP, fakenrf.TossiCore} {
		t.Run(modeName[mode], func(t *testing.T) {
			h := startManager(t, mode)
			if got := roots(h.inv, "AMF")[amf1]; got != "http://10.0.0.1:29518" {
				t.Fatalf("initial AMF %q", got)
			}
			if _, ok := roots(h.inv, "SMF")[staticS]; !ok {
				t.Fatal("static producer missing")
			}

			// NF_REGISTERED.
			if err := h.nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.3", 29518)); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "NF_REGISTERED", func() bool { return roots(h.inv, "AMF")[amf2] == "http://10.0.0.3:29518" })

			// NF_PROFILE_CHANGED with a new endpoint.
			if err := h.nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.4", 29518)); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "NF_PROFILE_CHANGED", func() bool { return roots(h.inv, "AMF")[amf2] == "http://10.0.0.4:29518" })

			// NF_DEREGISTERED.
			if err := h.nrf.DeregisterProducer(amf2); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "NF_DEREGISTERED", func() bool { _, ok := roots(h.inv, "AMF")[amf2]; return !ok })

			// A new SMF that offers no Event Exposure is not a producer.
			if err := h.nrf.RegisterProducer(fakenrf.ProducerProfile(smf2, "SMF", "nsmf-pdusession", "10.0.0.5", 29502)); err != nil {
				t.Fatal(err)
			}

			// Silent expiry (TossiCore): no notification; GONE after two reconciliations.
			h.nrf.ExpireProducer(amf1)
			h.reconcile(t)
			if _, ok := roots(h.inv, "AMF")[amf1]; !ok {
				t.Error("a producer missing from one discovery was removed")
			}
			h.reconcile(t)
			if _, ok := roots(h.inv, "AMF")[amf1]; ok {
				t.Error("a producer missing from two discoveries is still present")
			}
			if _, ok := roots(h.inv, "SMF")[smf2]; ok {
				t.Error("an SMF without nsmf-event-exposure entered the inventory")
			}
			if _, ok := roots(h.inv, "SMF")[staticS]; !ok {
				t.Error("the static producer was removed")
			}

			// Shutdown: the loop stops, then every status subscription is deleted.
			h.stop()
			<-h.m.Done()
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := h.m.Unsubscribe(sctx); err != nil {
				t.Fatal(err)
			}
			if subs := h.nrf.StatusSubscriptions(); len(subs) != 0 {
				t.Errorf("status subscriptions left after shutdown: %v", subs)
			}
		})
	}
}

// TestDeviationsCountedPerMessage (nwdaf_sbi_peer_deviation_total): each
// NRF message that departs from 3GPP counts once per deviation kind; discovery
// reconciliations of an unchanged NRF add nothing; a 3GPP-conformant NRF adds nothing.
func TestDeviationsCountedPerMessage(t *testing.T) {
	for _, tc := range []struct {
		mode                          fakenrf.Mode
		name                          string
		afterStart, afterNotification map[string]int
	}{
		{fakenrf.ThreeGPP, modeName[fakenrf.ThreeGPP], map[string]int{}, map[string]int{}},
		{
			fakenrf.TossiCore, modeName[fakenrf.TossiCore],
			// Two NFStatusSubscribe responses (AMF, SMF): 201 without Location, bare ID.
			subscribeDeviations(2), // AMF and SMF
			// Plus one NF_REGISTERED without a profile.
			with(subscribeDeviations(2), "NRF/missing-nf-profile", 1),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startManager(t, tc.mode)
			if got := h.devs.get(); fmt.Sprint(got) != fmt.Sprint(tc.afterStart) {
				t.Fatalf("after start: %v, want %v", got, tc.afterStart)
			}
			h.reconcile(t)
			h.reconcile(t)
			if got := h.devs.get(); fmt.Sprint(got) != fmt.Sprint(tc.afterStart) {
				t.Errorf("two reconciliations changed the count: %v, want %v", got, tc.afterStart)
			}
			if err := h.nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.3", 29518)); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "NF_REGISTERED", func() bool { return roots(h.inv, "AMF")[amf2] != "" })
			if got := h.devs.get(); fmt.Sprint(got) != fmt.Sprint(tc.afterNotification) {
				t.Errorf("after one notification: %v, want %v", got, tc.afterNotification)
			}
		})
	}
}

// TestAPIPrefixDeviationsCounted: an AMF that registers the TossiCore form of apiPrefix (the
// whole apiRoot, here with a host other than its fqdn) is counted once, when discovery first
// finds it; an unchanged discovery result adds nothing.
func TestAPIPrefixDeviationsCounted(t *testing.T) {
	h := startManagerWith(t, fakenrf.TossiCore, false)
	p := fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.3", 29518)
	svc := p["nfServices"].([]any)[0].(map[string]any)
	svc["scheme"], svc["fqdn"], svc["apiPrefix"] = "https", "amf", "https://amf-1:29518/"
	h.nrf.Store(p)
	h.reconcile(t)
	waitUntil(t, "the AMF discovered", func() bool { return roots(h.inv, "AMF")[amf2] == "https://amf-1:29518" })
	want := map[string]int{"AMF/absolute-api-prefix": 1, "AMF/api-prefix-authority-mismatch": 1}
	if got := h.devs.get(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after discovery: %v, want %v", got, want)
	}
	h.reconcile(t)
	if got := h.devs.get(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("an unchanged discovery changed the count: %v, want %v", got, want)
	}
}
