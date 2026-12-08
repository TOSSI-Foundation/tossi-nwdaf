// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && realnrf

package integration

// Status subscriptions against the real TossiCore NRF (image 5gc-nrf:rel-3.1.2 on loopback,
// scripts/realnrf.sh): what the NRF persists for status subscriptions, what survives an
// abrupt NWDAF termination and a subscription's validityTime, what a notification failure
// does to NFRegister, and how discovery-only mode (nrf.statusSubscriptions false, the
// default) follows producers. Every observation reads the
// NRF's own MongoDB (aether.Subscriptions, aether.NfProfile) and is logged with a
// timestamp; with NWDAF_REALNRF_OUT_DIR set to a directory, raw mongosh dumps are written
// there as well.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	sbiclient "github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// realNwdafID is the NF instance ID every NWDAF in these tests registers with (derived
// from the default nwdafName with NF_ID unset).
const realNwdafID = "72874f82-aeb4-5e55-82b9-4707e6c33e61"

func stamp() string { return time.Now().UTC().Format("15:04:05.000Z") }

// timeOf formats a BSON date as UTC.
func timeOf(v any) string {
	if dt, ok := v.(bson.DateTime); ok {
		return dt.Time().UTC().Format("15:04:05.000Z")
	}
	return fmt.Sprint(v)
}

// subDoc is one stored status subscription, as the NRF wrote it (JSON field names).
type subDoc struct {
	ID, Service, Callback, ValidityTime string
}

func (n *realNRF) subDocs(t *testing.T) []subDoc {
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
	out := make([]subDoc, 0, len(docs))
	for _, d := range docs {
		s := subDoc{ID: fmt.Sprint(d["subscriptionId"]), Callback: fmt.Sprint(d["nfStatusNotificationUri"]), ValidityTime: fmt.Sprint(d["validityTime"])}
		switch c := d["subscrCond"].(type) {
		case bson.D: // nested documents decode as bson.D
			for _, e := range c {
				if e.Key == "serviceName" {
					s.Service = fmt.Sprint(e.Value)
				}
			}
		case bson.M:
			s.Service = fmt.Sprint(c["serviceName"])
		}
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b subDoc) int { return strings.Compare(a.Service, b.Service) })
	return out
}

// profileDocs returns the stored NF profiles by NF instance ID. The NRF writes the
// profile with bson.Marshal of its Go model, so the keys are lower-case Go field names
// ("nfinstanceid", "nftype", "nfstatus") plus its own "expireAt" (nrf v3.1.2
// producer/nf_management.go NFRegisterProcedure; producer/nf_discovery.go constants).
func (n *realNRF) profileDocs(t *testing.T) map[string]bson.M {
	t.Helper()
	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	cur, err := n.db.Collection("NfProfile").Find(ctx, bson.M{})
	if err != nil {
		t.Fatal(err)
	}
	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		t.Fatal(err)
	}
	out := map[string]bson.M{}
	for _, d := range docs {
		out[fmt.Sprint(d["nfinstanceid"])] = d
	}
	return out
}

// observe logs the persisted state with a timestamp and, with NWDAF_REALNRF_OUT_DIR set,
// writes the raw documents of both collections as dumped by mongosh.
func (n *realNRF) observe(t *testing.T, label string) ([]subDoc, map[string]bson.M) {
	t.Helper()
	subs, profiles := n.subDocs(t), n.profileDocs(t)
	var ps []string
	for id, d := range profiles {
		ps = append(ps, fmt.Sprintf("%s %v %v expireAt=%s", id, d["nftype"], d["nfstatus"], timeOf(d["expireAt"])))
	}
	slices.Sort(ps)
	t.Logf("[%s] NRF MongoDB %s: Subscriptions=%d %v; NfProfile=%d %v", stamp(), label, len(subs), subs, len(profiles), ps)
	if dir := os.Getenv("NWDAF_REALNRF_OUT_DIR"); dir != "" {
		n.mongoshDump(t, filepath.Join(dir, fmt.Sprintf("%s-%s.json", t.Name(), label)))
	}
	return subs, profiles
}

func (n *realNRF) mongoshDump(t *testing.T, path string) {
	t.Helper()
	const script = `const d = db.getSiblingDB("aether");
print(EJSON.stringify({observedAt: new Date(), Subscriptions: d.Subscriptions.find().toArray(),
  NfProfile: d.NfProfile.find().toArray()}, null, 1, {relaxed: true}))`
	// mongosh can take 10–30 s to start on a loaded host.
	ctx, cancel := contextWithTimeout(3 * time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "mongosh", "--quiet", os.Getenv("NWDAF_REAL_NRF_MONGO"), "--eval", script).Output()
	if err != nil {
		t.Errorf("mongosh dump %s: %v", path, err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out, 0o644); err != nil { //nolint:gosec // evidence, not secret
		t.Fatal(err)
	}
}

// cleanNRF runs at the end of each test: it removes whatever the test left at the NRF
// through the NRF's own API (NFStatusUnsubscribe, NFDeregister), then checks in MongoDB
// that no subscription and no profile remain.
func (n *realNRF) cleanNRF(t *testing.T) {
	t.Helper()
	for _, s := range n.subDocs(t) {
		t.Logf("cleanup: deleting leftover subscription %s (%s)", s.ID, s.Service)
		n.do(t, http.MethodDelete, "/nnrf-nfm/v1/subscriptions/"+s.ID, nil)
	}
	for id := range n.profileDocs(t) {
		t.Logf("cleanup: deregistering leftover profile %s", id)
		n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+id, nil)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		subs, profiles := n.subDocs(t), n.profileDocs(t)
		if len(subs) == 0 && len(profiles) == 0 {
			n.observe(t, "zz-final")
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("NRF not clean after the test: subscriptions %v, profiles %d", subs, len(profiles))
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func useCleanRealNRF(t *testing.T) *realNRF {
	t.Helper()
	n := useRealNRF(t)
	if p := n.profileDocs(t); len(p) != 0 {
		t.Fatalf("the NRF already holds %d profiles", len(p))
	}
	t.Cleanup(func() { n.cleanNRF(t) })
	return n
}

// problemCause returns the ProblemDetails cause of an NRF error body.
func problemCause(body string) string {
	var pd struct {
		Cause string `json:"cause"`
	}
	if err := json.Unmarshal([]byte(body), &pd); err != nil {
		return ""
	}
	return pd.Cause
}

// tryRegister sends NFRegister and returns the status and the body, whatever they are.
func (n *realNRF) tryRegister(t *testing.T, p map[string]any) (int, string) {
	t.Helper()
	start := time.Now()
	status, body := n.do(t, http.MethodPut, "/nnrf-nfm/v1/nf-instances/"+p["nfInstanceId"].(string), p)
	t.Logf("[%s] NFRegister %s %s: %d in %s, cause %q", stamp(), p["nfType"], p["nfInstanceId"], status,
		time.Since(start).Round(time.Millisecond), problemCause(body))
	return status, body
}

// discovered returns the NF instance IDs the NRF returns to NFDiscover for nfType/service.
func (n *realNRF) discovered(t *testing.T, nfType, service string) []string {
	t.Helper()
	status, body := n.do(t, http.MethodGet, "/nnrf-disc/v1/nf-instances?target-nf-type="+nfType+
		"&requester-nf-type=NWDAF&service-names="+url.QueryEscape(service), nil)
	if status != http.StatusOK {
		t.Fatalf("NFDiscover %s: %d %s", nfType, status, body)
	}
	var res struct {
		NfInstances []struct {
			NfInstanceID string `json:"nfInstanceId"`
		} `json:"nfInstances"`
	}
	if err := json.Unmarshal([]byte(body), &res); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, p := range res.NfInstances {
		ids = append(ids, p.NfInstanceID)
	}
	return ids
}

func subIDs(subs []subDoc) []string {
	var ids []string
	for _, s := range subs {
		ids = append(ids, s.ID)
	}
	slices.Sort(ids)
	return ids
}

// TestRealNRFStatusSubscriptionStored: what the NRF stores for the NWDAF's two status
// subscriptions (nrf.statusSubscriptions true), and that graceful shutdown removes them
// and the NWDAF's profile. Also the "recreate" trigger that only notifications give:
// an NFRegister repeating the same profile reaches the inventory as Changed.
func TestRealNRFStatusSubscriptionStored(t *testing.T) {
	n := useCleanRealNRF(t)
	rt := startOnRealNRF(t, n, 10*time.Minute, true)
	subscribed := time.Now()
	waitLong(t, "two status subscriptions", 15*time.Second, func() bool { return len(n.subDocs(t)) == 2 })
	subs, profiles := n.observe(t, "01-created")
	callback := fmt.Sprintf("http://127.0.0.1:%d/nnwdaf-callback/v1/nf-status-notify", rt.SBIAddr().(*net.TCPAddr).Port)
	for i, want := range []gen.ServiceName{gen.ServiceNameNamfEvts, gen.ServiceNameNsmfEventExposure} {
		s := subs[i]
		if s.Service != string(want) || s.Callback != callback || s.ID == "" {
			t.Errorf("stored subscription %+v, want serviceName %s to %s", s, want, callback)
		}
		// The requested validityTime (nfstatus.DefaultSubscriptionValidity, 24 h) is stored
		// as sent, as a string; nothing in the NRF reads it.
		v, err := time.Parse(time.RFC3339, s.ValidityTime)
		if err != nil || v.Sub(subscribed) < 24*time.Hour-time.Minute || v.Sub(subscribed) > 24*time.Hour+time.Minute {
			t.Errorf("validityTime %q (%v), want about 24 h after %s", s.ValidityTime, err, subscribed.UTC())
		}
	}
	if _, ok := profiles[realNwdafID]; !ok {
		t.Errorf("the NWDAF profile is not stored (%d profiles)", len(profiles))
	}

	// The "recreate" trigger: the same profile registered again (an AMF restart keeps its
	// API root) arrives as NF_PROFILE_CHANGED, reported as Changed with the same root.
	const amf = "a1000000-0000-4000-8000-0000000000c1"
	changes := recordChanges(rt.Inventory)
	p := producer(amf, "AMF", "namf-evts", "127.0.0.2", 29518)
	if status, body := n.tryRegister(t, p); status != http.StatusCreated {
		t.Fatalf("AMF NFRegister: %d %s", status, body)
	}
	waitLong(t, "NF_REGISTERED", 5*time.Second, func() bool { return rootOf(rt, "AMF", amf) != "" })
	if status, body := n.tryRegister(t, p); status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("AMF NFRegister again: %d %s", status, body)
	}
	waitLong(t, "NF_PROFILE_CHANGED for the same root", 5*time.Second, func() bool {
		return slices.Contains(changes.kinds(amf), nfctx.Changed)
	})
	t.Logf("[%s] inventory changes for the AMF: %v", stamp(), changes.kinds(amf))
	n.deregister(t, amf)
	waitLong(t, "NF_DEREGISTERED", 10*time.Second, func() bool { return rootOf(rt, "AMF", amf) == "" })

	ctx, cancel := contextWithTimeout(15 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	subs, profiles = n.observe(t, "02-after-graceful-shutdown")
	if len(subs) != 0 {
		t.Errorf("subscriptions left after graceful shutdown: %v", subs)
	}
	if _, ok := profiles[realNwdafID]; ok {
		t.Error("the NWDAF profile is still stored after graceful shutdown")
	}
}

// changeLog records inventory changes with their time.
type changeLog struct {
	mu  sync.Mutex
	log []struct {
		at time.Time
		c  nfctx.Change
	}
}

func recordChanges(inv *nfctx.Inventory) *changeLog {
	l := &changeLog{}
	inv.OnChange(func(c nfctx.Change) {
		l.mu.Lock()
		l.log = append(l.log, struct {
			at time.Time
			c  nfctx.Change
		}{time.Now(), c})
		l.mu.Unlock()
	})
	return l
}

func (l *changeLog) kinds(id string) []nfctx.ChangeKind {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []nfctx.ChangeKind
	for _, e := range l.log {
		if e.c.Producer.NfInstanceID == id {
			out = append(out, e.c.Kind)
		}
	}
	return out
}

// first returns when the first change of kind for id was seen (zero if none) and the
// API root it carried.
func (l *changeLog) first(id string, kind nfctx.ChangeKind, after time.Time) (time.Time, string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.log {
		if e.c.Producer.NfInstanceID == id && e.c.Kind == kind && !e.at.Before(after) {
			return e.at, e.c.Producer.APIRoot
		}
	}
	return time.Time{}, ""
}

// TestRealNRFStatusShortValidity: a subscription whose validityTime has passed is still
// stored and still notified; with its callback gone, it still fails NFRegister.
func TestRealNRFStatusShortValidity(t *testing.T) {
	n := useCleanRealNRF(t)
	var mu sync.Mutex
	var received []string
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			body = map[string]any{"event": "undecodable: " + err.Error()}
		}
		mu.Lock()
		received = append(received, fmt.Sprintf("%s %v", stamp(), body["event"]))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer listener.Close()
	notifications := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(received)
	}

	c, err := sbiclient.New(sbiclient.Options{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	nrf := consumer.NewNRF(n.url, c)
	const validity = 30 * time.Second
	validUntil := time.Now().Add(validity)
	req, err := consumer.StatusSubscriptionRequest(gen.NFTypeAMF, listener.URL+"/cb", realNwdafID, validUntil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := contextWithTimeout(30 * time.Second)
	sub, err := nrf.SubscribeStatus(ctx, req)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("[%s] subscribed %s with validityTime %s; NRF answered validityTime %s", stamp(), sub.ID,
		validUntil.UTC().Format(time.RFC3339), sub.ValidityTime.UTC().Format(time.RFC3339))
	n.observe(t, "01-created")

	time.Sleep(time.Until(validUntil.Add(5 * time.Second)))
	subs, _ := n.observe(t, "02-after-validityTime")
	if len(subs) != 1 || subs[0].ID != sub.ID {
		t.Fatalf("after validityTime the NRF holds %v, want %s still stored", subs, sub.ID)
	}

	const amf = "a1000000-0000-4000-8000-0000000000d1"
	p := producer(amf, "AMF", "namf-evts", "127.0.0.2", 29518)
	if status, body := n.tryRegister(t, p); status != http.StatusCreated {
		t.Fatalf("AMF NFRegister with a live callback: %d %s", status, body)
	}
	got := notifications()
	if len(got) != 1 || !strings.Contains(got[0], "NF_REGISTERED") {
		t.Fatalf("notifications after validityTime: %v, want one NF_REGISTERED", got)
	}
	t.Logf("NF_REGISTERED delivered at %s, %s after validityTime", got[0], time.Since(validUntil).Round(time.Second))

	// The callback disappears (as when the NWDAF dies): the expired subscription still
	// fails the NFRegister.
	listener.Close()
	status, body := n.tryRegister(t, p)
	if status != http.StatusInternalServerError || problemCause(body) != "NOTIFICATION_ERROR" {
		t.Errorf("AMF NFRegister with the callback gone: %d %s, want 500 NOTIFICATION_ERROR", status, body)
	}
	n.observe(t, "03-after-failed-NFRegister")

	ctx, cancel = contextWithTimeout(30 * time.Second)
	defer cancel()
	if err := nrf.UnsubscribeStatus(ctx, sub.URI); err != nil {
		t.Fatal(err)
	}
	if status, body := n.tryRegister(t, p); status != http.StatusCreated && status != http.StatusOK {
		t.Errorf("AMF NFRegister after NFStatusUnsubscribe: %d %s", status, body)
	}
	n.deregister(t, amf)
}

// nwdafProcess is the nwdaf binary run as a separate process.
type nwdafProcess struct {
	cmd     *exec.Cmd
	out     *bytes.Buffer
	exited  chan error
	metrics int
	logPath string
}

func buildNWDAF(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "nwdaf")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// startNWDAF runs the binary against the real NRF with its callback on 127.0.0.1:sbiPort.
func startNWDAF(t *testing.T, n *realNRF, bin, name string, sbiPort int, subscriptions bool) *nwdafProcess {
	t.Helper()
	nrfKeys := "registrationRetry: 100ms, reconcileInterval: 2s"
	if subscriptions {
		nrfKeys += ", statusSubscriptions: true"
	}
	p := &nwdafProcess{out: &bytes.Buffer{}, exited: make(chan error, 1), metrics: freePort(t)}
	cfg := fmt.Sprintf(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: %s
  sbi: {scheme: http, bindingIPv4: 127.0.0.1, registerIPv4: 127.0.0.1, port: %d}
  nrf: {%s}
  dataCollection: {startDelay: 200ms}
  metricsPort: %d
  shutdownGracePeriod: 10s
  mongodb: {enabled: false}
`, n.url, sbiPort, nrfKeys, p.metrics)
	cfgPath := filepath.Join(t.TempDir(), name+".yaml")
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	p.cmd = exec.CommandContext(context.Background(), bin, "-cfg", cfgPath)
	p.cmd.Stdout, p.cmd.Stderr = p.out, p.out
	p.cmd.Env = append(os.Environ(), "NF_ID=")
	if dir := os.Getenv("NWDAF_REALNRF_OUT_DIR"); dir != "" {
		p.logPath = filepath.Join(dir, fmt.Sprintf("%s-%s.log", t.Name(), name))
	}
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.exited <- p.cmd.Wait() }()
	t.Cleanup(func() {
		if p.cmd.ProcessState == nil {
			if err := p.cmd.Process.Kill(); err != nil {
				t.Logf("kill %s: %v", p.logPath, err)
			}
			if err := <-p.exited; err != nil {
				t.Logf("%s exited: %v", p.logPath, err)
			}
		}
		p.saveLog(t)
	})
	waitLong(t, name+" ready", 30*time.Second, func() bool {
		resp, err := get(t, http.DefaultClient, fmt.Sprintf("http://127.0.0.1:%d/readyz", p.metrics))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	t.Logf("[%s] %s (pid %d) ready, SBI and callback on 127.0.0.1:%d, statusSubscriptions %t", stamp(), name, p.cmd.Process.Pid, sbiPort, subscriptions)
	return p
}

func (p *nwdafProcess) saveLog(t *testing.T) {
	if p.logPath == "" {
		return
	}
	if err := os.WriteFile(p.logPath, p.out.Bytes(), 0o644); err != nil { //nolint:gosec // evidence, not secret
		t.Errorf("save %s: %v", p.logPath, err)
	}
}

func (p *nwdafProcess) stop(t *testing.T, sig syscall.Signal) error {
	t.Helper()
	if err := p.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-p.exited:
		return err
	case <-time.After(20 * time.Second):
		t.Fatalf("nwdaf did not exit within 20 s of %v", sig)
		return nil
	}
}

var subscribeLine = regexp.MustCompile(`subscribed to NRF status|NFStatusSubscribe|NFStatusUnsubscribe|nnrf-nfm/v1/subscriptions`)

// TestRealNRFStatusAbruptTermination: an NWDAF with status subscriptions is killed
// (SIGKILL). Its subscriptions stay at the NRF, also after the NRF expired the dead
// NWDAF's own profile; while their callback is unreachable every AMF and SMF NFRegister
// fails 500 NOTIFICATION_ERROR, although the NRF stores the profile. A restarted NWDAF in
// the default mode creates and deletes nothing: on another address it does not help; on
// the orphans' callback address it answers their notifications, so NFRegister succeeds.
// Deleting the orphans with NFStatusUnsubscribe restores NFRegister in every case.
func TestRealNRFStatusAbruptTermination(t *testing.T) {
	n := useCleanRealNRF(t)
	bin := buildNWDAF(t)
	const amf, smf = "a1000000-0000-4000-8000-0000000000f1", "51000000-0000-4000-8000-0000000000f1"
	amfProfile := producer(amf, "AMF", "namf-evts", "127.0.0.2", 29518)
	smfProfile := producer(smf, "SMF", "nsmf-event-exposure", "127.0.0.3", 29508)
	portP := freePort(t)

	// 1. An NWDAF with status subscriptions, killed.
	first := startNWDAF(t, n, bin, "nwdaf1-subscriptions", portP, true)
	waitLong(t, "two status subscriptions", 15*time.Second, func() bool { return len(n.subDocs(t)) == 2 })
	before, _ := n.observe(t, "01-before-kill")
	orphans := subIDs(before)
	if err := first.stop(t, syscall.SIGKILL); err == nil {
		t.Fatal("nwdaf exited cleanly after SIGKILL")
	}
	killed := time.Now()
	t.Logf("[%s] nwdaf1 killed (SIGKILL)", stamp())
	after, profiles := n.observe(t, "02-after-kill")
	if got := subIDs(after); !slices.Equal(got, orphans) {
		t.Fatalf("after SIGKILL the NRF holds %v, want the orphans %v", got, orphans)
	}
	if _, ok := profiles[realNwdafID]; !ok {
		t.Error("the killed NWDAF's profile is already gone")
	}

	// 2. The orphans' callback is unreachable: AMF and SMF NFRegister fail, and the NRF
	// keeps the profile it stored before notifying.
	for _, p := range []map[string]any{amfProfile, smfProfile} {
		status, body := n.tryRegister(t, p)
		if status != http.StatusInternalServerError || problemCause(body) != "NOTIFICATION_ERROR" {
			t.Errorf("%s NFRegister with orphan subscriptions: %d %s, want 500 NOTIFICATION_ERROR", p["nfType"], status, body)
		}
	}
	_, profiles = n.observe(t, "03-after-failed-NFRegister")
	for _, id := range []string{amf, smf} {
		d, ok := profiles[id]
		if !ok {
			t.Errorf("profile %s not stored after the 500", id)
			continue
		}
		t.Logf("stored despite the 500: %s nftype=%v nfstatus=%v expireAt=%s", id, d["nftype"], d["nfstatus"], timeOf(d["expireAt"]))
	}
	t.Logf("NFDiscover after the 500s: AMF %v, SMF %v", n.discovered(t, "AMF", "namf-evts"), n.discovered(t, "SMF", "nsmf-event-exposure"))

	// 3. A later observation: the NRF expires the dead NWDAF's profile (TTL index on
	// expireAt) but never its subscriptions.
	waitLong(t, "the NRF to expire the killed NWDAF's profile", 4*time.Minute, func() bool {
		_, ok := n.profileDocs(t)[realNwdafID]
		return !ok
	})
	t.Logf("[%s] the killed NWDAF's profile expired %s after the kill", stamp(), time.Since(killed).Round(time.Second))
	later, _ := n.observe(t, "04-after-nwdaf-profile-expiry")
	if got := subIDs(later); !slices.Equal(got, orphans) {
		t.Fatalf("%s after the kill the NRF holds %v, want the orphans %v", time.Since(killed).Round(time.Second), got, orphans)
	}
	if status, _ := n.tryRegister(t, amfProfile); status != http.StatusInternalServerError {
		t.Errorf("AMF NFRegister %s after the kill: %d, want 500", time.Since(killed).Round(time.Second), status)
	}

	// 4. A restarted NWDAF in the default mode on another address: creates nothing,
	// deletes nothing, and does not help.
	second := startNWDAF(t, n, bin, "nwdaf2-default-other-port", freePort(t), false)
	time.Sleep(5 * time.Second) // two reconciliations
	if got := subIDs(n.subDocs(t)); !slices.Equal(got, orphans) {
		t.Errorf("with nwdaf2 running the NRF holds %v, want only the orphans %v", got, orphans)
	}
	if status, _ := n.tryRegister(t, amfProfile); status != http.StatusInternalServerError {
		t.Errorf("AMF NFRegister with nwdaf2 on another address: %d, want 500", status)
	}
	if err := second.stop(t, syscall.SIGTERM); err != nil {
		t.Errorf("nwdaf2 exit: %v", err)
	}
	if got := subIDs(n.subDocs(t)); !slices.Equal(got, orphans) {
		t.Errorf("after nwdaf2 stopped the NRF holds %v, want the orphans %v", got, orphans)
	}
	n.observe(t, "05-after-nwdaf2")

	// 5. The same, on the orphans' callback address: the callback route answers their
	// notifications (204), so NFRegister succeeds while the orphans remain.
	third := startNWDAF(t, n, bin, "nwdaf3-default-same-port", portP, false)
	for _, p := range []map[string]any{amfProfile, smfProfile} {
		if status, body := n.tryRegister(t, p); status != http.StatusOK && status != http.StatusCreated {
			t.Errorf("%s NFRegister with nwdaf3 on the orphans' address: %d %s", p["nfType"], status, body)
		}
	}
	if err := third.stop(t, syscall.SIGTERM); err != nil {
		t.Errorf("nwdaf3 exit: %v", err)
	}
	if got := subIDs(n.subDocs(t)); !slices.Equal(got, orphans) {
		t.Errorf("after nwdaf3 the NRF holds %v, want the orphans %v", got, orphans)
	}
	n.observe(t, "06-after-nwdaf3")
	for _, p := range []*nwdafProcess{first, second, third} {
		if m := subscribeLine.FindAllString(p.out.String(), -1); p != first && len(m) != 0 {
			t.Errorf("a default-mode NWDAF logged status subscription activity: %v", m)
		}
	}

	// 6. Recovery: NFStatusUnsubscribe of the orphans.
	if status, _ := n.tryRegister(t, amfProfile); status != http.StatusInternalServerError {
		t.Errorf("AMF NFRegister before the orphans are deleted: %d, want 500", status)
	}
	for _, id := range orphans {
		if status, body := n.do(t, http.MethodDelete, "/nnrf-nfm/v1/subscriptions/"+id, nil); status != http.StatusNoContent {
			t.Errorf("NFStatusUnsubscribe %s: %d %s", id, status, body)
		}
	}
	t.Logf("[%s] orphans deleted by NFStatusUnsubscribe, %s after the kill", stamp(), time.Since(killed).Round(time.Second))
	if subs, _ := n.observe(t, "07-after-unsubscribe"); len(subs) != 0 {
		t.Errorf("subscriptions left: %v", subs)
	}
	for _, p := range []map[string]any{amfProfile, smfProfile} {
		if status, body := n.tryRegister(t, p); status != http.StatusOK && status != http.StatusCreated {
			t.Errorf("%s NFRegister after the orphans were deleted: %d %s", p["nfType"], status, body)
		}
	}
	n.deregister(t, amf)
	n.deregister(t, smf)
}

// TestRealNRFDiscoveryOnly: the default mode (nrf.statusSubscriptions false) against the
// real NRF, with a test-only reconcile interval R. The NRF's Subscriptions collection
// stays empty throughout. Bounds: a new producer and a new API root within R
// plus a discovery pass; a deregistered producer GONE after 2 missed discoveries (at most
// 2R plus a pass, at least R); a silently expired producer within the NRF expiry plus 2R
// plus a pass. A restart that keeps the API root is not seen.
func TestRealNRFDiscoveryOnly(t *testing.T) {
	n := useCleanRealNRF(t)
	const reconcile = 5 * time.Second
	// pass is the discovery time in the bounds: the rest of the pass in progress when the
	// NRF changed, plus the NFDiscover calls of the pass that sees it (up to four calls;
	// the period between passes is R plus a pass). Set from runs on a loaded host (load
	// 40-50), where it reached 1.57 s; measured values are logged.
	const pass = 3 * time.Second

	var polls, seen int
	var pollMu sync.Mutex
	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			ctx, cancel := contextWithTimeout(5 * time.Second)
			c, err := n.db.Collection("Subscriptions").CountDocuments(ctx, bson.M{})
			cancel()
			pollMu.Lock()
			if err == nil {
				polls++
				seen = max(seen, int(c))
			}
			pollMu.Unlock()
			select {
			case <-stopPoll:
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()

	rt := startOnRealNRF(t, n, reconcile, false)
	changes := recordChanges(rt.Inventory)
	const amfE, amf1, smf1 = "a1000000-0000-4000-8000-0000000000e2", "a1000000-0000-4000-8000-0000000000a2", "51000000-0000-4000-8000-0000000000a2"

	// Silent expiry: registered once, never heartbeats.
	status, body := n.do(t, http.MethodPut, "/nnrf-nfm/v1/nf-instances/"+amfE, producer(amfE, "AMF", "namf-evts", "127.0.0.5", 29518))
	expiryStart := time.Now()
	var hb struct {
		HeartBeatTimer int `json:"heartBeatTimer"`
	}
	if err := json.Unmarshal([]byte(body), &hb); status != http.StatusCreated || err != nil || hb.HeartBeatTimer == 0 {
		t.Fatalf("NFRegister: %d %s: %v", status, body, err)
	}
	expiry := time.Duration(3*hb.HeartBeatTimer) * time.Second

	measure := func(what, id string, kind nfctx.ChangeKind, since time.Time, limit time.Duration) (time.Duration, string) {
		t.Helper()
		var at time.Time
		var root string
		waitLong(t, what, limit+10*time.Second, func() bool {
			at, root = changes.first(id, kind, since)
			return !at.IsZero()
		})
		d := at.Sub(since)
		t.Logf("[%s] %s: %s after the NRF answered (bound %s)", stamp(), what, d.Round(time.Millisecond), limit)
		if d > limit {
			t.Errorf("%s took %s, more than %s", what, d, limit)
		}
		return d, root
	}

	// New producers.
	n.register(t, producer(amf1, "AMF", "namf-evts", "127.0.0.2", 29518))
	_, root := measure("new AMF", amf1, nfctx.Added, time.Now(), reconcile+pass)
	if root != "http://127.0.0.2:29518" {
		t.Errorf("new AMF root %q", root)
	}
	n.register(t, producer(smf1, "SMF", "nsmf-event-exposure", "127.0.0.4", 29508))
	measure("new SMF", smf1, nfctx.Added, time.Now(), reconcile+pass)

	// Endpoint change.
	n.register(t, producer(amf1, "AMF", "namf-evts", "127.0.0.3", 29518))
	_, root = measure("AMF endpoint change", amf1, nfctx.Changed, time.Now(), reconcile+pass)
	if root != "http://127.0.0.3:29518" {
		t.Errorf("changed AMF root %q", root)
	}

	// A restart keeping the API root (same profile registered again): not visible.
	restarted := time.Now()
	n.register(t, producer(amf1, "AMF", "namf-evts", "127.0.0.3", 29518))
	time.Sleep(2*reconcile + pass)
	if at, _ := changes.first(amf1, nfctx.Changed, restarted); !at.IsZero() {
		t.Errorf("a same-root re-registration was reported as a change at %s", at)
	}
	t.Logf("[%s] same-root re-registration of the AMF: no inventory change in %s (not detectable without notifications)", stamp(), 2*reconcile+pass)

	// NFDeregister: GONE after two missed discoveries.
	n.deregister(t, amf1)
	deregistered := time.Now()
	d, _ := measure("deregistered AMF GONE", amf1, nfctx.Gone, deregistered, 2*reconcile+pass)
	if d < reconcile-500*time.Millisecond {
		t.Errorf("deregistered AMF removed after %s, before a second discovery could miss it (R = %s)", d, reconcile)
	}
	n.deregister(t, smf1)
	measure("deregistered SMF GONE", smf1, nfctx.Gone, time.Now(), 2*reconcile+pass)

	// Silent expiry: NRF expiry (3 × heartBeatTimer), then GONE within 2R.
	gone, _ := measure("silently expired AMF GONE", amfE, nfctx.Gone, expiryStart, expiry+2*reconcile+pass)
	if gone < expiry {
		t.Errorf("expired AMF removed after %s, before the NRF expiry %s", gone, expiry)
	}

	ctx, cancel := contextWithTimeout(15 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	close(stopPoll)
	<-pollDone
	pollMu.Lock()
	defer pollMu.Unlock()
	t.Logf("[%s] Subscriptions polled %d times every 200 ms during the test: maximum %d documents", stamp(), polls, seen)
	if seen != 0 || polls < 100 {
		t.Errorf("Subscriptions: maximum %d documents in %d polls, want 0 in at least 100", seen, polls)
	}
	n.observe(t, "01-after-shutdown")
}
