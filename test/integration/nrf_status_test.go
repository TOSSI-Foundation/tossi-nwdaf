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
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

// TestRuntimeFollowsProducers (nrf.statusSubscriptions true): after readiness and
// dataCollection.startDelay the runtime subscribes to the NRF status of AMF and SMF and
// discovers them; an NF_REGISTERED from the (TossiCore-like) NRF reaches the inventory
// through the NWDAF's own SBI server; at shutdown the status subscriptions are deleted
// before the NWDAF deregisters.
func TestRuntimeFollowsProducers(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
	const amf = "a1000000-0000-4000-8000-000000000001"
	nrf.Store(fakenrf.ProducerProfile(amf, "AMF", "namf-evts", "10.0.0.1", 29518))
	rt := startRuntime(t, "http", nil, nil, useNRF(nrf), func(c *factory.Configuration) {
		c.DataCollection.StartDelay = 200 * time.Millisecond
		c.ResolvedRegisterAddr = loopback // the callback URI must reach this test's listener
		enabled := true
		c.Nrf.StatusSubscriptions = &enabled
	})
	waitReady(t, rt)
	waitFor(t, "status subscriptions", func() bool { return len(nrf.StatusSubscriptions()) == 2 })
	waitFor(t, "initial discovery", func() bool { return len(rt.Inventory.Producers("AMF")) == 1 })

	const amf2 = "a2000000-0000-4000-8000-000000000002"
	if err := nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.2", 29518)); err != nil {
		t.Fatalf("NFStatusNotify to the NWDAF: %v", err)
	}
	waitFor(t, "NF_REGISTERED in the inventory", func() bool { return len(rt.Inventory.Producers("AMF")) == 2 })

	// nwdaf_sbi_peer_deviation_total on the runtime's /metrics: the two
	// NFStatusSubscribe responses (201 without Location, bare ID) and the NF_REGISTERED
	// without a profile. NFRegister at this NRF answers 201 with Location: no deviation.
	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.MetricsAddr().String()+"/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`nwdaf_sbi_peer_deviation_total{kind="missing-location",peer="NRF"} 2`,
		`nwdaf_sbi_peer_deviation_total{kind="relative-resource-id",peer="NRF"} 2`,
		`nwdaf_sbi_peer_deviation_total{kind="missing-nf-profile",peer="NRF"} 1`,
	} {
		if !strings.Contains(string(body), want+"\n") {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	if n := strings.Count(string(body), "\nnwdaf_sbi_peer_deviation_total{"); n != 3 {
		t.Errorf("%d deviation series, want 3", n)
	}

	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if subs := nrf.StatusSubscriptions(); len(subs) != 0 {
		t.Errorf("status subscriptions left: %v", subs)
	}
	var order []string
	for _, r := range nrf.Requests() {
		if r.Method == http.MethodDelete {
			kind := "nf-instance"
			if strings.Contains(r.Path, "/subscriptions/") {
				kind = "subscription"
			}
			order = append(order, kind)
		}
	}
	if len(order) != 3 || order[2] != "nf-instance" {
		t.Errorf("DELETE order %v, want both subscriptions before the NF instance", order)
	}
}

// TestRuntimeDiscoveryOnlyByDefault: with the default
// configuration the runtime follows producers by discovery alone. Across start-up, the
// retry interval, several reconciliations and shutdown it sends no NFStatusSubscribe and
// no NFStatusUnsubscribe; at shutdown it only deregisters.
func TestRuntimeDiscoveryOnlyByDefault(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
	const amf, amf2 = "a1000000-0000-4000-8000-000000000001", "a2000000-0000-4000-8000-000000000002"
	nrf.Store(fakenrf.ProducerProfile(amf, "AMF", "namf-evts", "10.0.0.1", 29518))
	const reconcile = 300 * time.Millisecond
	rt := startRuntime(t, "http", nil, nil, useNRF(nrf), func(c *factory.Configuration) {
		if factory.BoolValue(c.Nrf.StatusSubscriptions) {
			t.Fatal("nrf.statusSubscriptions is on by default")
		}
		c.DataCollection.StartDelay = 200 * time.Millisecond
		c.ResolvedRegisterAddr = loopback
		c.Nrf.ReconcileInterval = reconcile // registrationRetry, the subscription retry, is 100 ms
	})
	waitReady(t, rt)
	waitFor(t, "initial discovery", func() bool { return len(rt.Inventory.Producers("AMF")) == 1 })
	discoveries := func() int {
		n := 0
		for _, r := range nrf.Requests() {
			if r.Path == "/nnrf-disc/v1/nf-instances" {
				n++
			}
		}
		return n
	}

	// No notification can arrive: the new producer is found by discovery.
	if err := nrf.RegisterProducer(fakenrf.ProducerProfile(amf2, "AMF", "namf-evts", "10.0.0.2", 29518)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new producer by discovery", func() bool { return len(rt.Inventory.Producers("AMF")) == 2 })
	start := discoveries()
	waitFor(t, "four more reconciliations", func() bool { return discoveries() >= start+8 })

	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	var subscription, deletes []string
	for _, r := range nrf.Requests() {
		if strings.HasPrefix(r.Path, "/nnrf-nfm/v1/subscriptions") {
			subscription = append(subscription, r.Method+" "+r.Path)
		}
		if r.Method == http.MethodDelete {
			deletes = append(deletes, r.Path)
		}
	}
	if len(subscription) != 0 {
		t.Errorf("status subscription requests with the default configuration: %v", subscription)
	}
	if len(deletes) != 1 || !strings.HasPrefix(deletes[0], "/nnrf-nfm/v1/nf-instances/") {
		t.Errorf("DELETEs %v, want only the NFDeregister", deletes)
	}
}
