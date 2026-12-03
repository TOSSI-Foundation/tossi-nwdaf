// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && realnrf

package integration

// NF status following against the real TossiCore NRF, not a fake: the image
// docker.io/adityagairola23/nrf:3.1.3-fe7e619-tossi run on loopback with its own throw-away MongoDB
// (scripts/realnrf.sh, `make realnrf-test`). NWDAF_REAL_NRF is the NRF's apiRoot and
// NWDAF_REAL_NRF_MONGO its MongoDB, read only to check what the NRF stored. Every test
// leaves the NRF as it found it: no producer profile and no subscription remain.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	sbiclient "github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/service"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type realNRF struct {
	url string
	db  *mongodriver.Database
}

func useRealNRF(t *testing.T) *realNRF {
	t.Helper()
	url, mongoURL := os.Getenv("NWDAF_REAL_NRF"), os.Getenv("NWDAF_REAL_NRF_MONGO")
	if url == "" || mongoURL == "" {
		t.Skip("NWDAF_REAL_NRF and NWDAF_REAL_NRF_MONGO are not set")
	}
	cli, err := mongodriver.Connect(options.Client().ApplyURI(mongoURL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cli.Disconnect(context.Background()); err != nil {
			t.Logf("disconnect from the NRF's MongoDB: %v", err)
		}
	})
	n := &realNRF{url: url, db: cli.Database("aether")}
	if subs := n.subscriptions(t); len(subs) != 0 {
		t.Fatalf("the NRF already holds status subscriptions: %v", subs)
	}
	return n
}

// subscriptions returns the stored subscriptions' conditions and notification URIs.
func (n *realNRF) subscriptions(t *testing.T) []string {
	t.Helper()
	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	cur, err := n.db.Collection("Subscriptions").Find(ctx, bson.M{})
	if err != nil {
		t.Fatal(err)
	}
	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, d := range docs {
		out = append(out, fmt.Sprintf("%v -> %v", d["subscrCond"], d["nfStatusNotificationUri"]))
	}
	return out
}

func (n *realNRF) do(t *testing.T, method, path string, body any) (int, string) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	ctx, cancel := contextWithTimeout(15 * time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, n.url+path, r)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

// producer is the NFRegister body of an AMF or SMF test instance offering service at
// http://host:port; it carries plmnList, so the NRF never asks webui for one.
func producer(id, nfType, service, host string, port int) map[string]any {
	return map[string]any{
		"nfInstanceId": id, "nfType": nfType, "nfStatus": "REGISTERED",
		"plmnList": []any{map[string]any{"mcc": "001", "mnc": "01"}}, "ipv4Addresses": []any{host},
		"nfServices": []any{map[string]any{
			"serviceInstanceId": id + "-" + service, "serviceName": service, "scheme": "http", "nfServiceStatus": "REGISTERED",
			"versions":    []any{map[string]any{"apiVersionInUri": "v1", "apiFullVersion": "1.0.0"}},
			"ipEndPoints": []any{map[string]any{"ipv4Address": host, "port": port}},
		}},
	}
}

// register sends NFRegister as the producer itself would. The NRF notifies every matching
// subscription before it answers, and answers 500 if a notification fails.
func (n *realNRF) register(t *testing.T, p map[string]any) int {
	t.Helper()
	status, body := n.do(t, http.MethodPut, "/nnrf-nfm/v1/nf-instances/"+p["nfInstanceId"].(string), p)
	if status != http.StatusCreated && status != http.StatusOK {
		t.Errorf("NFRegister %s: %d %s", p["nfInstanceId"], status, body)
	}
	return status
}

func (n *realNRF) deregister(t *testing.T, id string) {
	t.Helper()
	if status, body := n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+id, nil); status != http.StatusNoContent {
		t.Errorf("NFDeregister %s: %d %s", id, status, body)
	}
}

func waitLong(t *testing.T, what string, d time.Duration, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for time.Since(start) < d {
		if cond() {
			return time.Since(start)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", d, what)
	return 0
}

// startOnRealNRF starts the NWDAF runtime registered with the real NRF; its callback URI
// is on 127.0.0.1, which the NRF (host network) reaches. subscriptions sets
// nrf.statusSubscriptions (default false).
func startOnRealNRF(t *testing.T, n *realNRF, reconcile time.Duration, subscriptions bool,
	mutate ...func(*factory.Configuration),
) *service.Runtime {
	t.Helper()
	t.Setenv("NF_ID", "")
	cfg, err := factory.Parse([]byte(configYAML("http", nil)), "realnrf.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.Configuration
	c.Sbi.Port, c.MetricsPort = 0, 0
	c.NrfUri = n.url
	c.ResolvedRegisterAddr = loopback
	c.DataCollection.StartDelay = 200 * time.Millisecond
	c.Nrf.ReconcileInterval = reconcile
	c.Nrf.StatusSubscriptions = &subscriptions
	for _, m := range mutate {
		m(c)
	}
	rt, err := service.NewRuntime(c, "realnrf-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := contextWithTimeout(10 * time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Logf("cleanup shutdown: %v", err)
		}
	})
	waitLong(t, "readiness (registered with the real NRF)", 30*time.Second, func() bool {
		status, _ := readyz(t, rt)
		return status == http.StatusOK
	})
	return rt
}

func rootOf(rt *service.Runtime, nfType, id string) string {
	for _, p := range rt.Inventory.Producers(nfType) {
		if p.NfInstanceID == id {
			return p.APIRoot
		}
	}
	return ""
}

// TestRealNRFSubscriptionCondition: the real NRF refuses an NfTypeCond
// and accepts the NWDAF's ServiceNameCond, with the TossiCore response deviations.
func TestRealNRFSubscriptionCondition(t *testing.T) {
	n := useCleanRealNRF(t)
	status, body := n.do(t, http.MethodPost, "/nnrf-nfm/v1/subscriptions", map[string]any{
		"nfStatusNotificationUri": "http://127.0.0.1:1/cb", "subscrCond": map[string]any{"nfType": "AMF"},
	})
	if status != http.StatusBadRequest || !strings.Contains(body, "more than one schema in oneOf(SubscrCond)") {
		t.Errorf("NfTypeCond: %d %s, want 400 with the oneOf ambiguity", status, body)
	}

	c, err := sbiclient.New(sbiclient.Options{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	nrf := consumer.NewNRF(n.url, c)
	ctx, cancel := contextWithTimeout(30 * time.Second)
	defer cancel()
	for nfType, service := range map[gen.NFType]gen.ServiceName{gen.NFTypeAMF: gen.ServiceNameNamfEvts, gen.NFTypeSMF: gen.ServiceNameNsmfEventExposure} {
		req, err := consumer.StatusSubscriptionRequest(nfType, "http://127.0.0.1:1/cb", "72874f82-aeb4-5e55-82b9-4707e6c33e61", time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		sub, err := nrf.SubscribeStatus(ctx, req)
		if err != nil {
			t.Fatalf("%s: %v", nfType, err)
		}
		if got := n.subscriptions(t); len(got) != 1 || !strings.Contains(got[0], string(service)) {
			t.Errorf("%s: stored %v, want one subscription on %s", nfType, got, service)
		}
		if want := "[missing-location relative-resource-id]"; fmt.Sprint(sub.Deviations) != want {
			t.Errorf("%s: deviations %v, want %s", nfType, sub.Deviations, want)
		}
		// Deleted at once: with an unreachable callback it would fail the NFRegister of
		// any NF offering the service.
		if err := nrf.UnsubscribeStatus(ctx, sub.URI); err != nil {
			t.Fatal(err)
		}
		if got := n.subscriptions(t); len(got) != 0 {
			t.Fatalf("%s: subscription left after NFStatusUnsubscribe: %v", nfType, got)
		}
	}
}

// TestRealNRFRuntimeFollowsProducers (nrf.statusSubscriptions true): the NWDAF runtime
// registers, subscribes with
// ServiceNameCond, follows NF_REGISTERED / NF_PROFILE_CHANGED / NF_DEREGISTERED sent by
// the real NRF (each answered 204, so the producers' NFRegister succeeds), counts the
// deviations, and deletes its subscriptions and its registration at shutdown.
func TestRealNRFRuntimeFollowsProducers(t *testing.T) {
	n := useCleanRealNRF(t)
	// A long reconcile interval: within this test, changes can only arrive by notification.
	rt := startOnRealNRF(t, n, 10*time.Minute, true)
	nwdafID := "72874f82-aeb4-5e55-82b9-4707e6c33e61"
	if status, body := n.do(t, http.MethodGet, "/nnrf-nfm/v1/nf-instances/"+nwdafID, nil); status != http.StatusOK {
		t.Fatalf("NWDAF profile at the NRF: %d %s", status, body)
	}
	callback := fmt.Sprintf("http://127.0.0.1:%d", rt.SBIAddr().(*net.TCPAddr).Port)
	waitLong(t, "two status subscriptions", 15*time.Second, func() bool { return len(n.subscriptions(t)) == 2 })
	subs := strings.Join(n.subscriptions(t), " | ")
	for _, want := range []string{"namf-evts", "nsmf-event-exposure", callback + "/nnwdaf-callback/v1/nf-status-notify"} {
		if !strings.Contains(subs, want) {
			t.Errorf("stored subscriptions %q lack %q", subs, want)
		}
	}

	const amf, smf = "a1000000-0000-4000-8000-0000000000a1", "51000000-0000-4000-8000-0000000000b1"
	t.Cleanup(func() {
		n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+amf, nil)
		n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+smf, nil)
	})
	if status := n.register(t, producer(amf, "AMF", "namf-evts", "127.0.0.2", 29518)); status != http.StatusCreated {
		t.Fatalf("AMF NFRegister %d, want 201", status)
	}
	d := waitLong(t, "NF_REGISTERED for the AMF", 5*time.Second, func() bool { return rootOf(rt, "AMF", amf) == "http://127.0.0.2:29518" })
	t.Logf("NF_REGISTERED reached the inventory %s after NFRegister returned", d.Round(time.Millisecond))

	n.register(t, producer(amf, "AMF", "namf-evts", "127.0.0.3", 29518))
	waitLong(t, "NF_PROFILE_CHANGED for the AMF", 5*time.Second, func() bool { return rootOf(rt, "AMF", amf) == "http://127.0.0.3:29518" })

	n.register(t, producer(smf, "SMF", "nsmf-event-exposure", "127.0.0.4", 29508))
	waitLong(t, "NF_REGISTERED for the SMF", 5*time.Second, func() bool { return rootOf(rt, "SMF", smf) == "http://127.0.0.4:29508" })

	n.deregister(t, amf)
	waitLong(t, "NF_DEREGISTERED for the AMF", 10*time.Second, func() bool { return rootOf(rt, "AMF", amf) == "" })
	n.deregister(t, smf)
	waitLong(t, "NF_DEREGISTERED for the SMF", 10*time.Second, func() bool { return rootOf(rt, "SMF", smf) == "" })

	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.MetricsAddr().String()+"/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metrics := readAll(t, resp)
	for _, want := range []string{
		`nwdaf_sbi_peer_deviation_total{kind="missing-location",peer="NRF"} 2`,
		`nwdaf_sbi_peer_deviation_total{kind="relative-resource-id",peer="NRF"} 2`,
		// NF_REGISTERED (AMF), NF_PROFILE_CHANGED (AMF), NF_REGISTERED (SMF), each without a profile.
		`nwdaf_sbi_peer_deviation_total{kind="missing-nf-profile",peer="NRF"} 3`,
	} {
		if !strings.Contains(metrics, want+"\n") {
			t.Errorf("/metrics lacks %q", want)
		}
	}

	ctx, cancel := contextWithTimeout(15 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := n.subscriptions(t); len(got) != 0 {
		t.Errorf("status subscriptions left at the NRF after shutdown: %v", got)
	}
	if status, _ := n.do(t, http.MethodGet, "/nnrf-nfm/v1/nf-instances/"+nwdafID, nil); status != http.StatusNotFound {
		t.Errorf("NWDAF profile after shutdown: %d, want 404", status)
	}
}

// TestRealNRFSilentExpiry (nrf.statusSubscriptions true): a producer that stops
// heartbeating expires at the real NRF (3 × nfKeepAliveTime) without any notification; the
// NWDAF removes it after two missed discoveries, not before it expired. The
// "3 minutes" here is the producer's NF profile expiry; the NWDAF's status subscriptions
// (validityTime 24 h) are deleted by its graceful shutdown at the end, not by expiry.
func TestRealNRFSilentExpiry(t *testing.T) {
	n := useCleanRealNRF(t)
	const reconcile = 15 * time.Second
	rt := startOnRealNRF(t, n, reconcile, true)
	waitLong(t, "two status subscriptions", 15*time.Second, func() bool { return len(n.subscriptions(t)) == 2 })

	const amf = "a1000000-0000-4000-8000-0000000000e1"
	t.Cleanup(func() { n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+amf, nil) })
	registered := time.Now()
	// The heartbeat timer from the NFRegister response: NFProfileRetrieval at this NRF
	// returns heartBeatTimer null.
	status, body := n.do(t, http.MethodPut, "/nnrf-nfm/v1/nf-instances/"+amf, producer(amf, "AMF", "namf-evts", "127.0.0.5", 29518))
	var p struct {
		HeartBeatTimer int `json:"heartBeatTimer"`
	}
	if err := json.Unmarshal([]byte(body), &p); status != http.StatusCreated || err != nil || p.HeartBeatTimer == 0 {
		t.Fatalf("NFRegister: %d %s: %v", status, body, err)
	}
	expiry := time.Duration(3*p.HeartBeatTimer) * time.Second
	waitLong(t, "NF_REGISTERED", 5*time.Second, func() bool { return rootOf(rt, "AMF", amf) != "" })

	limit := expiry + 2*reconcile + 30*time.Second
	waitLong(t, "removal after the silent expiry", limit, func() bool { return rootOf(rt, "AMF", amf) == "" })
	gone := time.Since(registered)
	t.Logf("heartBeatTimer %ds, expiry %s; removed from the inventory %s after NFRegister", p.HeartBeatTimer, expiry, gone.Round(time.Second))
	if gone < expiry {
		t.Errorf("removed after %s, before the NRF expired the profile (%s)", gone, expiry)
	}
	// The subscriptions outlived the producer's expiry; the graceful shutdown deletes them.
	if subs, _ := n.observe(t, "01-before-shutdown"); len(subs) != 2 {
		t.Errorf("before shutdown the NRF holds %v, want the two subscriptions", subs)
	}
	ctx, cancel := contextWithTimeout(15 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Errorf("shutdown: %v", err)
	}
	if subs, _ := n.observe(t, "02-after-graceful-shutdown"); len(subs) != 0 {
		t.Errorf("subscriptions left after graceful shutdown: %v", subs)
	}
}
