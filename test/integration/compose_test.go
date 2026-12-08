// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && compose

package integration

// The compose suite, against the stack of test/compose/compose.yaml: the real TossiCore NRF
// image, the TossiCore AMF and SMF images with the Event Exposure changes, MongoDB and the NWDAF
// image, each in its own container. `make compose-test` starts the stack, runs
// TestCompose and stops it; the test reaches the containers through their loopback ports
// (NWDAF_COMPOSE_*) and changes them only through scripts/compose.sh (restart, kill, stop).
//
// The scenarios run in order on one stack, each starting from the state the previous one left:
// registration, heartbeat, the AMF and SMF subscriptions, renewal, an orderly restart, a crash
// (SIGKILL) with restart recovery, re-registration after the NRF lost the profile, and
// deregistration at stop. NRF status subscriptions stay off, the default.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// composeNfID is the NWDAF's NF_ID in test/compose/compose.yaml.
const composeNfID = "5f150000-0000-4000-8000-000000000015"

type composeEnv struct {
	nrf, metrics, smf string
	db                *mongodriver.Database
	http              *http.Client
}

func useCompose(t *testing.T) *composeEnv {
	t.Helper()
	e := &composeEnv{
		nrf: os.Getenv("NWDAF_COMPOSE_NRF"), metrics: os.Getenv("NWDAF_COMPOSE_METRICS"), smf: os.Getenv("NWDAF_COMPOSE_SMF"),
		http: &http.Client{Timeout: 20 * time.Second},
	}
	mongoURL := os.Getenv("NWDAF_COMPOSE_MONGO")
	if e.nrf == "" || e.metrics == "" || e.smf == "" || mongoURL == "" {
		t.Skip("NWDAF_COMPOSE_NRF, NWDAF_COMPOSE_METRICS, NWDAF_COMPOSE_SMF and NWDAF_COMPOSE_MONGO are not set (make compose-test)")
	}
	cli, err := mongodriver.Connect(options.Client().ApplyURI(mongoURL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cli.Disconnect(context.Background()); err != nil {
			t.Logf("disconnect: %v", err)
		}
	})
	e.db = cli.Database("nwdaf")
	return e
}

// compose runs scripts/compose.sh with args.
func (e *composeEnv) compose(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "../../scripts/compose.sh", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("compose.sh %v: %v\n%s", args, err, out)
	}
}

// logs returns a service's log.
func (e *composeEnv) logs(t *testing.T, service string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "../../scripts/compose.sh", "logs", service).Output()
	if err != nil {
		t.Fatalf("compose.sh logs %s: %v", service, err)
	}
	return string(out)
}

func (e *composeEnv) get(t *testing.T, u string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := e.http.Do(req)
	if err != nil {
		return 0, nil // no answer yet: the caller waits
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil
	}
	return resp.StatusCode, body
}

// field reads an attribute of a decoded JSON object, ignoring the letter case: the TossiCore NRF
// answers NF profiles with Go field names.
func field(m map[string]any, name string) any {
	for k, v := range m {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return nil
}

// registered says whether discovery lists this NWDAF REGISTERED, with both Nnwdaf services.
func (e *composeEnv) registered(t *testing.T) bool {
	t.Helper()
	code, body := e.get(t, e.nrf+"/nnrf-disc/v1/nf-instances?target-nf-type=NWDAF&requester-nf-type=AMF")
	if code != http.StatusOK {
		return false
	}
	var res map[string]any
	if json.Unmarshal(body, &res) != nil {
		return false
	}
	list, _ := field(res, "nfInstances").([]any)
	for _, p := range list {
		prof, _ := p.(map[string]any)
		if field(prof, "nfInstanceId") != composeNfID || field(prof, "nfStatus") != string(gen.NFStatusREGISTERED) {
			continue
		}
		// The services may come as nfServices, as nfServiceList, or both.
		names := map[string]bool{}
		services, _ := field(prof, "nfServices").([]any)
		if list, ok := field(prof, "nfServiceList").(map[string]any); ok {
			for _, s := range list {
				services = append(services, s)
			}
		}
		for _, s := range services {
			if svc, ok := s.(map[string]any); ok {
				names[fmt.Sprint(field(svc, "serviceName"))] = true
			}
		}
		return names["nnwdaf-eventssubscription"] && names["nnwdaf-analyticsinfo"]
	}
	return false
}

// metric returns the value of the sample name{labels}, or -1.
func (e *composeEnv) metric(t *testing.T, sample string) float64 {
	t.Helper()
	code, body := e.get(t, e.metrics+"/metrics")
	if code != http.StatusOK {
		return -1
	}
	for _, line := range strings.Split(string(body), "\n") {
		if v, ok := strings.CutPrefix(line, sample+" "); ok {
			f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err == nil {
				return f
			}
		}
	}
	return -1
}

// records returns the NWDAF's stored subscriptions of a kind that are not GONE.
func (e *composeEnv) records(t *testing.T, kind store.Kind) []store.Subscription {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cur, err := e.db.Collection("sb_subscriptions").Find(ctx, bson.D{{Key: "kind", Value: string(kind)}})
	if err != nil {
		return nil
	}
	var all, out []store.Subscription
	if cur.All(ctx, &all) != nil {
		return nil
	}
	for _, s := range all {
		if s.State != store.StateGone {
			out = append(out, s)
		}
	}
	return out
}

// active returns the one ACTIVE subscription of a kind, if that is the only record not GONE.
func (e *composeEnv) active(t *testing.T, kind store.Kind) (store.Subscription, bool) {
	t.Helper()
	recs := e.records(t, kind)
	if len(recs) != 1 || recs[0].State != store.StateActive || recs[0].ResourceURI == "" {
		return store.Subscription{}, false
	}
	return recs[0], true
}

// smfStatus reads an SMF subscription back (TS 29.508 GET) through the published port.
func (e *composeEnv) smfStatus(t *testing.T, resourceURI string) int {
	t.Helper()
	u, err := url.Parse(resourceURI)
	if err != nil {
		t.Fatalf("SMF resource URI %q: %v", resourceURI, err)
	}
	code, _ := e.get(t, e.smf+u.Path)
	return code
}

func waitCompose(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(2 * time.Second)
	}
}

// bothActive waits for one ACTIVE AMF and one ACTIVE SMF subscription, and the gauges to say so.
func (e *composeEnv) bothActive(t *testing.T, timeout time.Duration) (amf, smf store.Subscription) {
	t.Helper()
	waitCompose(t, timeout, "one ACTIVE AMF and one ACTIVE SMF subscription", func() bool {
		var okA, okS bool
		amf, okA = e.active(t, store.KindAMFEventExposure)
		smf, okS = e.active(t, store.KindSMFEventExposure)
		return okA && okS &&
			e.metric(t, `nwdaf_ee_subscriptions{kind="AMF_EE",state="ACTIVE"}`) == 1 &&
			e.metric(t, `nwdaf_ee_subscriptions{kind="SMF_EE",state="ACTIVE"}`) == 1
	})
	return amf, smf
}

func TestCompose(t *testing.T) {
	e := useCompose(t)
	var amf, smf store.Subscription

	steps := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"registration visible through NRF discovery, nwdafInfo kept after the PATCH", func(t *testing.T) {
			waitCompose(t, 3*time.Minute, "the NWDAF REGISTERED in discovery", func() bool { return e.registered(t) })
			code, body := e.get(t, e.nrf+"/nnrf-nfm/v1/nf-instances/"+composeNfID)
			var prof map[string]any
			if code != http.StatusOK || json.Unmarshal(body, &prof) != nil {
				t.Fatalf("NFProfileRetrieval: HTTP %d %s", code, body)
			}
			if info, _ := field(prof, "nwdafInfo").(map[string]any); info == nil {
				t.Errorf("the stored profile has no nwdafInfo: %s", body)
			}
			if v := e.metric(t, "nwdaf_nrf_registered"); v != 1 {
				t.Errorf("nwdaf_nrf_registered %v", v)
			}
		}},
		{"heartbeat keeps the profile past 3 x nfKeepAliveTime", func(t *testing.T) {
			time.Sleep(35 * time.Second) // nfKeepAliveTime 10 s (test/compose/nrfcfg.yaml)
			if !e.registered(t) {
				t.Fatal("the profile is gone after 35 s")
			}
		}},
		{"one ACTIVE subscription at the AMF and at the SMF", func(t *testing.T) {
			amf, smf = e.bothActive(t, 3*time.Minute)
			if code := e.smfStatus(t, smf.ResourceURI); code != http.StatusOK {
				t.Errorf("SMF GET %s: HTTP %d", smf.ResourceURI, code)
			}
		}},
		{"renewal before expiry: AMF PATCH, SMF PUT", func(t *testing.T) {
			waitCompose(t, 3*time.Minute, "both expiries extended under the same correlation IDs", func() bool {
				a, okA := e.active(t, store.KindAMFEventExposure)
				s, okS := e.active(t, store.KindSMFEventExposure)
				return okA && okS && a.CorrID == amf.CorrID && s.CorrID == smf.CorrID &&
					a.Expiry.After(amf.Expiry) && s.Expiry.After(smf.Expiry)
			})
			amf, smf = e.bothActive(t, time.Minute)
		}},
		{"orderly restart: deleted at the producers, then one new subscription each", func(t *testing.T) {
			e.compose(t, "restart", "nwdaf")
			waitCompose(t, 3*time.Minute, "new subscriptions after the restart", func() bool {
				a, okA := e.active(t, store.KindAMFEventExposure)
				s, okS := e.active(t, store.KindSMFEventExposure)
				return okA && okS && a.CorrID != amf.CorrID && s.CorrID != smf.CorrID
			})
			if code := e.smfStatus(t, smf.ResourceURI); code != http.StatusNotFound {
				t.Errorf("the SMF still answers %d for the subscription of the stopped NWDAF", code)
			}
			amf, smf = e.bothActive(t, time.Minute)
			waitCompose(t, time.Minute, "registered again", func() bool { return e.registered(t) })
		}},
		{"crash (SIGKILL): SMF subscription kept, AMF subscription replaced", func(t *testing.T) {
			e.compose(t, "kill", "nwdaf")
			e.compose(t, "start", "nwdaf")
			waitCompose(t, 3*time.Minute, "the SMF subscription kept and a new AMF one", func() bool {
				a, okA := e.active(t, store.KindAMFEventExposure)
				s, okS := e.active(t, store.KindSMFEventExposure)
				return okA && okS && a.CorrID != amf.CorrID && s.CorrID == smf.CorrID
			})
			if code := e.smfStatus(t, smf.ResourceURI); code != http.StatusOK {
				t.Errorf("SMF GET of the kept subscription: HTTP %d", code)
			}
			log := e.logs(t, "nwdaf")
			if !strings.Contains(log, "SMF subscription "+smf.CorrID+" of a previous run kept") {
				t.Error("the NWDAF log does not show the SMF subscription kept")
			}
			if !strings.Contains(log, "deleted AMF_EE subscription "+amf.ResourceURI+" left by a previous run") {
				t.Errorf("the NWDAF log does not show the old AMF subscription %s deleted", amf.ResourceURI)
			}
			amf, smf = e.bothActive(t, time.Minute)
		}},
		{"the NRF loses the profile: registered again", func(t *testing.T) {
			req, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, e.nrf+"/nnrf-nfm/v1/nf-instances/"+composeNfID, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := e.http.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("NFDeregister at the NRF: HTTP %d", resp.StatusCode)
			}
			waitCompose(t, 2*time.Minute, "registered again after the heartbeat's 404", func() bool { return e.registered(t) })
		}},
		{"stop: subscriptions deleted, profile deregistered", func(t *testing.T) {
			e.compose(t, "stop", "nwdaf")
			waitCompose(t, time.Minute, "the profile gone from discovery", func() bool { return !e.registered(t) })
			if code := e.smfStatus(t, smf.ResourceURI); code != http.StatusNotFound {
				t.Errorf("the SMF still answers %d for the subscription of the stopped NWDAF", code)
			}
			if n := len(e.records(t, store.KindAMFEventExposure)) + len(e.records(t, store.KindSMFEventExposure)); n != 0 {
				t.Errorf("%d subscription records left after the stop", n)
			}
		}},
	}
	for _, s := range steps {
		if !t.Run(s.name, s.run) {
			t.Logf("NWDAF log:\n%s", e.logs(t, "nwdaf"))
			return
		}
	}
}
