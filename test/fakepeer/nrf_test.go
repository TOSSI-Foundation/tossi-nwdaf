// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package fakepeer tests the NWDAF's NRF client and registration lifecycle over real
// HTTP against the in-process fake NRF (test/fakenrf), on the loopback interface.
//
// These are FAKE-NRF tests. In TossiCore mode the fake reproduces the TossiCore NRF
// behaviours listed in the test/fakenrf package comment, but passing them does not show
// interoperability with a running TossiCore NRF; that is tested against the real NRF image
// (test/integration).
package fakepeer

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfregistration"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

const amfID = "8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b"

func config(t *testing.T) *factory.Configuration {
	t.Helper()
	t.Setenv("NF_ID", "")
	cfg, err := factory.Parse([]byte(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: http://127.0.0.1:1
  sbi: {scheme: http}
`), "fakepeer.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Configuration
}

func newClient(t *testing.T, opts client.Options) *client.Client {
	t.Helper()
	if opts.Timeout == 0 {
		opts.Timeout = 5 * time.Second
	}
	c, err := client.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return c
}

// ---- transport ---------------------------------------------------------------------

func TestTransportProtocols(t *testing.T) {
	cfg := config(t)
	profile := consumer.BuildNFProfile(cfg)

	t.Run("TLS with the configured CA: h2 via ALPN", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{TLS: true})
		c := newClient(t, client.Options{CAFile: nrf.CAFile(t)})
		if _, err := consumer.NewNRF(nrf.URL(), c).Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		if proto := nrf.Requests()[0].Proto; proto != "HTTP/2.0" {
			t.Errorf("NRF saw %s, want HTTP/2.0", proto)
		}
	})

	t.Run("TLS without the CA is refused", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{TLS: true})
		_, err := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{})).Register(ctx(t), profile)
		var verr *tls.CertificateVerificationError
		if !errors.As(err, &verr) {
			t.Fatalf("expected a certificate verification error, got %v", err)
		}
		if len(nrf.Requests()) != 0 {
			t.Error("the request reached the NRF")
		}
	})

	t.Run("h2c with prior knowledge", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{})
		if _, err := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{H2C: true})).Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		if proto := nrf.Requests()[0].Proto; proto != "HTTP/2.0" {
			t.Errorf("NRF saw %s, want HTTP/2.0", proto)
		}
	})

	t.Run("HTTP/1.1 when h2c is off", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{})
		if _, err := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{H2C: false})).Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		if proto := nrf.Requests()[0].Proto; proto != "HTTP/1.1" {
			t.Errorf("NRF saw %s, want HTTP/1.1", proto)
		}
	})

	t.Run("unreadable CA file is a configuration error", func(t *testing.T) {
		bad := filepath.Join(t.TempDir(), "ca.crt")
		if err := os.WriteFile(bad, []byte("not a certificate"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := client.New(client.Options{CAFile: bad}); err == nil {
			t.Fatal("expected an error for a CA file without certificates")
		}
	})
}

// ---- Nnrf_NFManagement operations ---------------------------------------------------

func TestRegisterInBothModes(t *testing.T) {
	for _, mode := range []struct {
		name          string
		mode          fakenrf.Mode
		keepNwdafInfo bool
		// replaceIs201: the TossiCore NRF answers 201 also when it replaces a profile
		// (nrf v3.1.2 producer/nf_management.go:68-87); TS 29.510 says 200.
		replaceIs201 bool
	}{{"3GPP NRF", fakenrf.ThreeGPP, true, false}, {"TossiCore-like NRF", fakenrf.TossiCore, false, true}} {
		t.Run(mode.name, func(t *testing.T) {
			cfg := config(t)
			nrf := fakenrf.New(t, fakenrf.Options{Mode: mode.mode, HeartBeatTimer: 30})
			api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{H2C: true}))
			profile := consumer.BuildNFProfile(cfg)

			first, err := api.Register(ctx(t), profile)
			if err != nil {
				t.Fatal(err)
			}
			if !first.Created || first.Profile == nil || first.Profile.HeartBeatTimer == nil || *first.Profile.HeartBeatTimer != 30 {
				t.Fatalf("first registration: %+v", first)
			}
			if got := first.Profile.NwdafInfo != nil; got != mode.keepNwdafInfo {
				t.Errorf("nwdafInfo kept by the NRF = %t, want %t", got, mode.keepNwdafInfo)
			}

			// Duplicate registration (same NF instance ID, e.g. after a restart): the NRF
			// replaces the profile; success either way.
			second, err := api.Register(ctx(t), profile)
			if err != nil {
				t.Fatal(err)
			}
			if second.Created != mode.replaceIs201 {
				t.Errorf("second registration Created = %t, want %t (201 from this NRF: %t)", second.Created, mode.replaceIs201, mode.replaceIs201)
			}
			if len(second.Deviations) != 0 || second.Profile == nil || second.Profile.NfInstanceId != profile.NfInstanceId {
				t.Errorf("second registration: %+v", second)
			}
			if n := nrf.Count(http.MethodPut); n != 2 {
				t.Errorf("%d PUT requests, want 2", n)
			}
			if req := nrf.Requests()[0]; req.ContentType != client.JSON || req.Method != http.MethodPut {
				t.Errorf("register request %s %s", req.Method, req.ContentType)
			}
		})
	}
}

func TestPatchBehaviour(t *testing.T) {
	cfg := config(t)
	profile := consumer.BuildNFProfile(cfg)
	heartbeat := []gen.PatchItem{{Op: gen.PatchOperationReplace, Path: "/nfStatus", Value: gen.NFStatusREGISTERED}}

	t.Run("TossiCore-like NRF: 200 with the profile; json-patch media type", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, HeartBeatTimer: 20})
		api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))
		if _, err := api.Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		updated, err := api.Update(ctx(t), profile.NfInstanceId, heartbeat)
		if err != nil {
			t.Fatal(err)
		}
		if updated == nil || updated.HeartBeatTimer == nil || *updated.HeartBeatTimer != 20 {
			t.Fatalf("updated profile not read from the Go-field-name body: %+v", updated)
		}
		if ct := nrf.Requests()[1].ContentType; ct != client.JSONPatch {
			t.Errorf("PATCH Content-Type %q, want %s", ct, client.JSONPatch)
		}
	})

	t.Run("3GPP NRF: 204 No Content", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{PatchNoContent: true})
		api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))
		if _, err := api.Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		updated, err := api.Update(ctx(t), profile.NfInstanceId, heartbeat)
		if err != nil || updated != nil {
			t.Fatalf("Update = %+v, %v; want nil, nil for 204", updated, err)
		}
	})

	t.Run("nwdafInfo PATCH reaches the stored profile", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
		api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))
		if _, err := api.Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		if nrf.Profile(profile.NfInstanceId)["nwdafInfo"] != nil {
			t.Fatal("the TossiCore-like fake should have dropped nwdafInfo at registration")
		}
		patch := []gen.PatchItem{{Op: gen.PatchOperationAdd, Path: "/nwdafInfo", Value: profile.NwdafInfo}}
		if _, err := api.Update(ctx(t), profile.NfInstanceId, patch); err != nil {
			t.Fatal(err)
		}
		info, ok := nrf.Profile(profile.NfInstanceId)["nwdafInfo"].(map[string]any)
		if !ok || !reflect.DeepEqual(info["servingNfTypeList"], []any{"AMF", "SMF"}) {
			t.Errorf("stored nwdafInfo = %v", nrf.Profile(profile.NfInstanceId)["nwdafInfo"])
		}
	})

	t.Run("unknown instance, 3GPP NRF: 404, ErrNotFound", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{})
		_, err := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{})).Update(ctx(t), profile.NfInstanceId, heartbeat)
		if !errors.Is(err, consumer.ErrNotFound) {
			t.Fatalf("got %v, want ErrNotFound", err)
		}
	})

	// The TossiCore NRF answers a PATCH for an instance it does not know with 500
	// SYSTEM_FAILURE (nrf v3.1.2 producer/nf_management.go:481-503), so the NWDAF cannot
	// tell "forgotten" from "failed"; the registrar registers again after either.
	t.Run("unknown instance, TossiCore-like NRF: 500 SYSTEM_FAILURE, not ErrNotFound", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
		_, err := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{})).Update(ctx(t), profile.NfInstanceId, heartbeat)
		var se *client.StatusError
		if errors.Is(err, consumer.ErrNotFound) || !errors.As(err, &se) || se.Status != http.StatusInternalServerError ||
			se.Problem == nil || se.Problem.Cause == nil || *se.Problem.Cause != "SYSTEM_FAILURE" {
			t.Fatalf("got %v, want a 500 StatusError with cause SYSTEM_FAILURE", err)
		}
	})

	t.Run("server error is a StatusError with ProblemDetails", func(t *testing.T) {
		nrf := fakenrf.New(t, fakenrf.Options{})
		api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))
		if _, err := api.Register(ctx(t), profile); err != nil {
			t.Fatal(err)
		}
		nrf.FailNext(http.StatusServiceUnavailable)
		_, err := api.Update(ctx(t), profile.NfInstanceId, heartbeat)
		var se *client.StatusError
		if !errors.As(err, &se) || se.Status != http.StatusServiceUnavailable || se.Problem == nil {
			t.Fatalf("got %v, want a 503 StatusError with ProblemDetails", err)
		}
	})
}

func TestDeregisterAndGet(t *testing.T) {
	cfg := config(t)
	profile := consumer.BuildNFProfile(cfg)
	for _, mode := range []struct {
		name string
		opts fakenrf.Options
		// secondDeleteNotFound: a DELETE for an already removed instance gets 404, as
		// TS 29.510 says. The TossiCore NRF answers 204 instead (nrf v3.1.2
		// producer/nf_management.go:315-371).
		secondDeleteNotFound bool
	}{
		{"3GPP NRF", fakenrf.Options{}, true},
		{"TossiCore-like NRF (1 s deregistration)", fakenrf.Options{Mode: fakenrf.TossiCore, DeregisterDelay: fakenrf.TossiCoreDeregisterDelay}, false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			nrf := fakenrf.New(t, mode.opts)
			api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))
			if _, err := api.Register(ctx(t), profile); err != nil {
				t.Fatal(err)
			}
			uri := nrf.URL() + "/nnrf-nfm/v1/nf-instances/" + profile.NfInstanceId
			got, err := api.GetProfile(ctx(t), uri)
			if err != nil || got.NfInstanceId != profile.NfInstanceId || got.NfType != gen.NFTypeNWDAF {
				t.Fatalf("GetProfile = %+v, %v", got, err)
			}
			begin := time.Now()
			if err = api.Deregister(ctx(t), profile.NfInstanceId); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(begin); took < mode.opts.DeregisterDelay {
				t.Errorf("Deregister returned after %s, before the NRF's %s delay", took, mode.opts.DeregisterDelay)
			}
			if nrf.Profile(profile.NfInstanceId) != nil {
				t.Fatal("profile still stored after Deregister")
			}
			// Both NRFs answer 404 to a GET for the removed instance (nrf v3.1.2 :54-66).
			if _, err = api.GetProfile(ctx(t), uri); !errors.Is(err, consumer.ErrNotFound) {
				t.Errorf("GetProfile after Deregister = %v, want ErrNotFound", err)
			}
			err = api.Deregister(ctx(t), profile.NfInstanceId)
			if mode.secondDeleteNotFound && !errors.Is(err, consumer.ErrNotFound) {
				t.Errorf("second Deregister = %v, want ErrNotFound", err)
			}
			if !mode.secondDeleteNotFound && err != nil {
				t.Errorf("second Deregister = %v, want success (204)", err)
			}
		})
	}
}

// TestNotificationWithoutProfile: an NF_REGISTERED notification without nfProfile (what
// the TossiCore NRF sends) leads to an NFProfileRetrieval; one with a profile does not; an
// NF_DEREGISTERED notification needs no profile.
func TestNotificationWithoutProfile(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
	nrf.Store(map[string]any{"nfInstanceId": amfID, "nfType": "AMF", "nfStatus": "REGISTERED", "fqdn": "amf.aether-5gc.svc.cluster.local"})
	api := consumer.NewNRF(nrf.URL(), newClient(t, client.Options{}))
	uri := nrf.URL() + "/nnrf-nfm/v1/nf-instances/" + amfID

	p, devs, err := api.NotificationProfile(ctx(t), gen.NotificationData{Event: gen.NFREGISTERED, NfInstanceUri: uri})
	if err != nil || p == nil || p.NfType != gen.NFTypeAMF {
		t.Fatalf("NotificationProfile = %+v, %v", p, err)
	}
	if !reflect.DeepEqual(devs, []interop.Deviation{interop.MissingNfProfile}) || nrf.Count(http.MethodGet) != 1 {
		t.Errorf("deviations %v, GETs %d; want missing-nf-profile and one GET", devs, nrf.Count(http.MethodGet))
	}

	complete := gen.NFProfile{NfInstanceId: amfID, NfType: gen.NFTypeAMF, NfStatus: gen.NFStatusREGISTERED}
	p, devs, err = api.NotificationProfile(ctx(t), gen.NotificationData{Event: gen.NFPROFILECHANGED, NfInstanceUri: uri, CompleteNfProfile: &complete})
	if err != nil || p.NfInstanceId != amfID || devs != nil || nrf.Count(http.MethodGet) != 1 {
		t.Errorf("with completeNfProfile: %+v %v %v, GETs %d", p, devs, err, nrf.Count(http.MethodGet))
	}

	// profileChanges alone is conformant for NF_PROFILE_CHANGED (TS 29.510 NotificationData):
	// the profile is fetched, but no deviation is reported.
	changes := []gen.ChangeItem{{Op: gen.REPLACE, Path: "/load", NewValue: 50}}
	p, devs, err = api.NotificationProfile(ctx(t), gen.NotificationData{Event: gen.NFPROFILECHANGED, NfInstanceUri: uri, ProfileChanges: &changes})
	if err != nil || p == nil || p.NfInstanceId != amfID || devs != nil || nrf.Count(http.MethodGet) != 2 {
		t.Errorf("with profileChanges: %+v %v %v, GETs %d; want the profile, no deviation, one more GET", p, devs, err, nrf.Count(http.MethodGet))
	}

	p, devs, err = api.NotificationProfile(ctx(t), gen.NotificationData{Event: gen.NFDEREGISTERED, NfInstanceUri: uri})
	if err != nil || p != nil || devs != nil || nrf.Count(http.MethodGet) != 2 {
		t.Errorf("NF_DEREGISTERED: %+v %v %v, GETs %d", p, devs, err, nrf.Count(http.MethodGet))
	}

	nrf.Forget(amfID)
	if _, _, err = api.NotificationProfile(ctx(t), gen.NotificationData{Event: gen.NFREGISTERED, NfInstanceUri: uri}); !errors.Is(err, consumer.ErrNotFound) {
		t.Errorf("profile gone from the NRF: %v, want ErrNotFound", err)
	}
}

// ---- registration lifecycle over HTTP ------------------------------------------------

type lifecycle struct {
	t      *testing.T
	nrf    *fakenrf.NRF
	clk    *clock.Manual
	reg    *nfregistration.Registrar
	cancel context.CancelFunc
	id     string
}

func startLifecycle(t *testing.T, nrf *fakenrf.NRF) *lifecycle {
	t.Helper()
	cfg := config(t)
	profile := consumer.BuildNFProfile(cfg)
	clk := clock.NewManual(time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC))
	reg := nfregistration.New(consumer.NewNRF(nrf.URL(), newClient(t, client.Options{H2C: true})), nfregistration.Options{
		Profile: profile, PatchNwdafInfo: true, RetryInterval: 10 * time.Second, LossTolerance: 3,
		RequireRegistration: true, Clock: clk,
	})
	runCtx, cancel := context.WithCancel(context.Background())
	go reg.Run(runCtx)
	t.Cleanup(cancel)
	return &lifecycle{t: t, nrf: nrf, clk: clk, reg: reg, cancel: cancel, id: profile.NfInstanceId}
}

// advance fires the pending timer and waits until the loop schedules the next one.
func (l *lifecycle) advance() {
	l.t.Helper()
	d, ok := l.clk.WaitForTimer(5 * time.Second)
	if !ok {
		l.t.Fatal("registration loop is not waiting")
	}
	before := len(l.nrf.Requests())
	l.clk.Advance(d)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(l.clk.Pending()) > 0 && len(l.nrf.Requests()) > before {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	l.t.Fatalf("no NRF request after advancing the clock; requests: %v", summary(l.nrf.Requests()))
}

func (l *lifecycle) waitIdle() {
	l.t.Helper()
	if _, ok := l.clk.WaitForTimer(5 * time.Second); !ok {
		l.t.Fatal("registration loop is not waiting")
	}
}

func summary(reqs []fakenrf.Request) []string {
	out := make([]string, 0, len(reqs))
	for _, r := range reqs {
		s := r.Method
		if r.Method == http.MethodPatch {
			s += " " + patchPath(r.Body)
		}
		out = append(out, s)
	}
	return out
}

func patchPath(body []byte) string {
	b := string(body)
	switch {
	case strings.Contains(b, `"/nwdafInfo"`):
		return "/nwdafInfo"
	case strings.Contains(b, `"/nfStatus"`):
		return "/nfStatus"
	}
	return "?"
}

func (l *lifecycle) expect(want ...string) {
	l.t.Helper()
	if got := summary(l.nrf.Requests()); !reflect.DeepEqual(got, want) {
		l.t.Fatalf("NRF requests = %v, want %v", got, want)
	}
}

// TestLifecycleAgainstTossiCoreLikeNRF walks the whole registration lifecycle against the
// TossiCore-like fake: NRF unavailable at startup, registration, nwdafInfo workaround,
// heartbeat, NRF restart (profile forgotten), recovery, deregistration (with the TossiCore
// NRF's 1 s deregistration delay).
func TestLifecycleAgainstTossiCoreLikeNRF(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, HeartBeatTimer: 30, DeregisterDelay: fakenrf.TossiCoreDeregisterDelay})
	nrf.SetDown(true)
	l := startLifecycle(t, nrf)

	// NRF unavailable: attempts fail (the fake drops connections), not ready.
	l.waitIdle()
	if ok, _ := l.reg.Ready(); ok {
		t.Fatal("ready while the NRF is down")
	}
	nrf.SetDown(false)
	l.advance() // registration succeeds, nwdafInfo PATCH follows at once
	l.expect("PUT", "PATCH /nwdafInfo")
	if ok, reason := l.reg.Ready(); !ok {
		t.Fatalf("not ready after registering: %s", reason)
	}
	if nrf.Profile(l.id)["nwdafInfo"] == nil {
		t.Fatal("nwdafInfo missing from the NRF's profile after the workaround")
	}

	l.advance() // heartbeat
	l.expect("PUT", "PATCH /nwdafInfo", "PATCH /nfStatus")

	nrf.Forget(l.id) // NRF restart
	l.advance()      // heartbeat -> 500 (how the TossiCore NRF answers for an unknown instance) -> register -> nwdafInfo
	l.expect("PUT", "PATCH /nwdafInfo", "PATCH /nfStatus", "PATCH /nfStatus", "PUT", "PATCH /nwdafInfo")
	if nrf.Profile(l.id)["nwdafInfo"] == nil {
		t.Fatal("nwdafInfo not restored after the NRF restart")
	}

	l.cancel()
	dctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.reg.Deregister(dctx); err != nil {
		t.Fatal(err)
	}
	if nrf.Profile(l.id) != nil || nrf.Count(http.MethodDelete) != 1 {
		t.Fatal("profile still registered after Deregister")
	}
}

// TestRecoveryAfterRestartOf3GPPNRF: a conformant NRF answers the heartbeat for a forgotten
// profile with 404; the NWDAF registers again (the TossiCore 500 case is in
// TestLifecycleAgainstTossiCoreLikeNRF). The 3GPP NRF keeps nwdafInfo, so no extra PATCH.
func TestRecoveryAfterRestartOf3GPPNRF(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{HeartBeatTimer: 30})
	l := startLifecycle(t, nrf)
	l.waitIdle()
	l.expect("PUT")
	nrf.Forget(l.id)
	l.advance() // heartbeat -> 404 -> register
	l.expect("PUT", "PATCH /nfStatus", "PUT")
	if !l.reg.Registered() || nrf.Profile(l.id)["nwdafInfo"] == nil {
		t.Fatalf("not registered with nwdafInfo after the NRF restart: %v", nrf.Profile(l.id))
	}
}

func TestHeartbeatFailureAndRecovery(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, HeartBeatTimer: 30})
	l := startLifecycle(t, nrf)
	l.waitIdle()

	nrf.FailNext(http.StatusServiceUnavailable) // the next heartbeat fails
	l.advance()                                 // heartbeat 503 -> register again -> nwdafInfo again
	// The TossiCore-like NRF drops nwdafInfo at every PUT, so the workaround is re-applied.
	l.expect("PUT", "PATCH /nwdafInfo", "PATCH /nfStatus", "PUT", "PATCH /nwdafInfo")
	if !l.reg.Registered() {
		t.Error("not registered after recovery")
	}
}

func TestRejectedNwdafInfoKeepsRegistration(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, HeartBeatTimer: 30})
	nrf.RejectNwdafInfo(true)
	l := startLifecycle(t, nrf)
	l.waitIdle()
	for range 3 {
		l.advance()
	}
	if !l.reg.Registered() || nrf.Count(http.MethodPut) != 1 {
		t.Fatalf("registration not kept: registered=%t PUTs=%d requests=%v", l.reg.Registered(), nrf.Count(http.MethodPut), summary(nrf.Requests()))
	}
}

func TestDeregisterWithNRFDown(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
	l := startLifecycle(t, nrf)
	l.waitIdle()
	nrf.SetDown(true)
	l.cancel()
	dctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	begin := time.Now()
	if err := l.reg.Deregister(dctx); err == nil {
		t.Fatal("Deregister reported success with the NRF down")
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("Deregister took %s with the NRF down", took)
	}
}
