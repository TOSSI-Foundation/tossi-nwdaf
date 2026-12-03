// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package nfregistration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// Unit tests: the NRF is an in-memory stub and time is a manual clock; no network.

const (
	nfID    = "3fa1c2d4-5b6e-4f70-8a91-b2c3d4e5f601"
	retry   = 10 * time.Second
	waitMax = 2 * time.Second
)

var errDown = errors.New("dial tcp: connection refused")

// call records one stub NRF call.
type call struct {
	op    string
	patch []gen.PatchItem
}

// stubNRF answers from per-operation scripts; when a script is exhausted it succeeds.
type stubNRF struct {
	mu        sync.Mutex
	calls     []call
	register  []error
	update    []error
	timer     int  // heartBeatTimer returned (0 = none)
	created   bool // 201 instead of 200
	keepsInfo bool // the stored profile keeps nwdafInfo (3GPP NRF)
	devs      []interop.Deviation
	changed   chan struct{}
}

func newStub() *stubNRF { return &stubNRF{timer: 30, created: true, changed: make(chan struct{}, 100)} }

func (s *stubNRF) record(c call) {
	s.calls = append(s.calls, c)
	s.changed <- struct{}{}
}

func (s *stubNRF) next(script *[]error) error {
	if len(*script) == 0 {
		return nil
	}
	err := (*script)[0]
	*script = (*script)[1:]
	return err
}

func (s *stubNRF) profile(withInfo bool) *gen.NFProfile {
	p := &gen.NFProfile{NfInstanceId: nfID}
	if s.timer > 0 {
		t := s.timer
		p.HeartBeatTimer = &t
	}
	if withInfo {
		p.NwdafInfo = &gen.NwdafInfo{}
	}
	return p
}

func (s *stubNRF) Register(_ context.Context, _ gen.NFProfile) (*consumer.RegisterResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(call{op: "register"})
	if err := s.next(&s.register); err != nil {
		return nil, err
	}
	return &consumer.RegisterResult{Profile: s.profile(s.keepsInfo), Created: s.created, Deviations: s.devs}, nil
}

func (s *stubNRF) Update(_ context.Context, _ string, patch []gen.PatchItem) (*gen.NFProfile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(call{op: "update", patch: patch})
	if err := s.next(&s.update); err != nil {
		return nil, err
	}
	withInfo := false
	for _, p := range patch {
		withInfo = withInfo || p.Path == "/nwdafInfo"
	}
	return s.profile(withInfo || s.keepsInfo), nil
}

func (s *stubNRF) Deregister(context.Context, string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record(call{op: "deregister"})
	return nil
}

func (s *stubNRF) ops() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.calls))
	for _, c := range s.calls {
		op := c.op
		if c.op == "update" {
			op = "update" + c.patch[0].Path
		}
		out = append(out, op)
	}
	return out
}

func profile() gen.NFProfile {
	return gen.NFProfile{NfInstanceId: nfID, NwdafInfo: &gen.NwdafInfo{ServingNfTypeList: &[]gen.NFType{gen.NFTypeAMF}}}
}

type harness struct {
	t      *testing.T
	nrf    *stubNRF
	clk    *clock.Manual
	r      *Registrar
	cancel context.CancelFunc
}

func start(t *testing.T, nrf *stubNRF, patchInfo bool) *harness {
	t.Helper()
	clk := clock.NewManual(time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC))
	r := New(nrf, Options{
		Profile: profile(), PatchNwdafInfo: patchInfo, RetryInterval: retry, LossTolerance: 3,
		RequireRegistration: true, Clock: clk,
	})
	ctx, cancel := context.WithCancel(context.Background())
	go r.Run(ctx)
	h := &harness{t: t, nrf: nrf, clk: clk, r: r, cancel: cancel}
	t.Cleanup(cancel)
	return h
}

// idle waits until the loop is blocked on its next timer and returns that delay.
func (h *harness) idle() time.Duration {
	h.t.Helper()
	d, ok := h.clk.WaitForTimer(waitMax)
	if !ok {
		h.t.Fatalf("loop is not waiting on a timer; calls so far: %v", h.nrf.ops())
	}
	return d
}

// step advances the clock to the pending timer and waits for the loop to go idle again.
func (h *harness) step() time.Duration {
	h.t.Helper()
	d := h.idle()
	h.clk.Advance(d)
	// the fired timer is consumed; wait for the loop to schedule the next one
	deadline := time.Now().Add(waitMax)
	for time.Now().Before(deadline) {
		if p := h.clk.Pending(); len(p) > 0 {
			return p[0]
		}
		time.Sleep(time.Millisecond)
	}
	h.t.Fatalf("loop did not schedule a new timer; calls: %v", h.nrf.ops())
	return 0
}

func (h *harness) expectOps(want ...string) {
	h.t.Helper()
	got := h.nrf.ops()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		h.t.Fatalf("NRF calls = %v, want %v", got, want)
	}
}

func TestStartupWithUnavailableNRF(t *testing.T) {
	nrf := newStub()
	nrf.register = []error{errDown, errDown}
	h := start(t, nrf, false)

	if d := h.idle(); d != retry {
		t.Fatalf("after a failed attempt the next one is in %s, want %s", d, retry)
	}
	h.expectOps("register")
	if ok, reason := h.r.Ready(); ok || reason != "not yet registered with the NRF" {
		t.Errorf("Ready() = %t %q while the NRF is down", ok, reason)
	}

	h.step()         // second attempt fails
	next := h.step() // third attempt succeeds
	if next != 30*time.Second {
		t.Errorf("heartbeat scheduled in %s, want the NRF's heartBeatTimer 30s", next)
	}
	h.expectOps("register", "register", "register")
	if ok, _ := h.r.Ready(); !ok || !h.r.Registered() {
		t.Errorf("not ready after registering")
	}
}

func TestHeartbeatUsesNRFInterval(t *testing.T) {
	nrf := newStub()
	nrf.timer = 45
	h := start(t, nrf, false)
	if d := h.idle(); d != 45*time.Second {
		t.Fatalf("first heartbeat in %s, want 45s", d)
	}
	h.step()
	h.step()
	h.expectOps("register", "update/nfStatus", "update/nfStatus")

	nrf.mu.Lock()
	hb := nrf.calls[1].patch
	nrf.mu.Unlock()
	if len(hb) != 1 || hb[0].Op != gen.PatchOperationReplace || hb[0].Value != gen.NFStatusREGISTERED {
		t.Errorf("heartbeat patch = %+v, want replace /nfStatus REGISTERED only", hb)
	}
}

func TestDefaultIntervalWhenNRFGivesNone(t *testing.T) {
	nrf := newStub()
	nrf.timer = 0
	h := start(t, nrf, false)
	if d := h.idle(); d != defaultHeartbeat {
		t.Fatalf("first heartbeat in %s, want %s", d, defaultHeartbeat)
	}
}

// TestDuplicateRegistration: the NRF answers 200 because a profile with the same ID
// already exists (e.g. the NWDAF restarted). That is a successful registration.
func TestDuplicateRegistration(t *testing.T) {
	nrf := newStub()
	nrf.created = false
	h := start(t, nrf, false)
	h.idle()
	if ok, _ := h.r.Ready(); !ok || !h.r.Registered() {
		t.Fatal("a 200 replacement must count as registered")
	}
	h.expectOps("register")
}

func TestNwdafInfoPatchedWhenNRFDropsIt(t *testing.T) {
	nrf := newStub() // stored profile lacks nwdafInfo, like the TossiCore NRF
	h := start(t, nrf, true)
	h.idle()
	h.expectOps("register", "update/nwdafInfo")
	nrf.mu.Lock()
	p := nrf.calls[1].patch
	nrf.mu.Unlock()
	if len(p) != 1 || p[0].Op != gen.PatchOperationAdd {
		t.Fatalf("nwdafInfo patch = %+v, want a single add", p)
	}
	h.step() // heartbeat: nwdafInfo no longer pending
	h.expectOps("register", "update/nwdafInfo", "update/nfStatus")
}

func TestNoNwdafInfoPatchWhenNRFKeepsIt(t *testing.T) {
	nrf := newStub()
	nrf.keepsInfo = true
	h := start(t, nrf, true)
	h.idle()
	h.expectOps("register")
}

func TestNwdafInfoPatchFailureIsRetriedWithoutDeregistering(t *testing.T) {
	nrf := newStub()
	reject := &client.StatusError{Peer: "NRF", Operation: "NFUpdate", Status: http.StatusBadRequest}
	// nwdafInfo PATCH rejected 3 times; heartbeats succeed
	nrf.update = []error{reject, nil, reject, nil, reject}
	h := start(t, nrf, true)
	h.idle()
	h.step() // heartbeat + nwdafInfo retry (rejected)
	h.step() // heartbeat + nwdafInfo retry (rejected: third time, give up)
	h.step() // heartbeat only
	h.expectOps("register", "update/nwdafInfo",
		"update/nfStatus", "update/nwdafInfo",
		"update/nfStatus", "update/nwdafInfo",
		"update/nfStatus")
	if !h.r.Registered() {
		t.Error("a rejected nwdafInfo PATCH must not de-register the NWDAF")
	}
}

func TestHeartbeatFailureLeadsToReRegistration(t *testing.T) {
	nrf := newStub()
	nrf.update = []error{errDown}
	h := start(t, nrf, false)
	h.idle()
	if d := h.step(); d != 30*time.Second {
		t.Fatalf("after recovery the next heartbeat is in %s, want 30s", d)
	}
	h.expectOps("register", "update/nfStatus", "register")
}

// TestRecoveryAfterNRFRestart: the NRF forgot the profile (404 on PATCH); the NWDAF
// registers again and re-sends nwdafInfo.
func TestRecoveryAfterNRFRestart(t *testing.T) {
	nrf := newStub()
	nrf.update = []error{nil, fmt.Errorf("NRF NFUpdate: %w", consumer.ErrNotFound)}
	h := start(t, nrf, true)
	h.idle() // register + nwdafInfo
	h.step() // heartbeat -> 404 -> register -> nwdafInfo
	h.expectOps("register", "update/nwdafInfo", "update/nfStatus", "register", "update/nwdafInfo")
	if !h.r.Registered() {
		t.Error("not registered after recovery")
	}
}

// TestReadinessToleratesShortOutages: with tolerance 3 and a 30 s heartbeat, readiness
// holds for 90 s without a successful NRF exchange and fails after that.
func TestReadinessToleratesShortOutages(t *testing.T) {
	nrf := newStub()
	h := start(t, nrf, false)
	h.idle()

	nrf.mu.Lock()
	nrf.update = []error{errDown}
	nrf.register = []error{errDown, errDown, errDown, errDown, errDown, errDown, errDown, errDown, errDown, errDown}
	nrf.mu.Unlock()

	h.step() // t=30s heartbeat fails -> register fails (retry in 10s)
	elapsed := 30 * time.Second
	for elapsed < 90*time.Second {
		if ok, reason := h.r.Ready(); !ok {
			t.Fatalf("not ready %s after the last success (within tolerance): %s", elapsed, reason)
		}
		h.step()
		elapsed += retry
	}
	h.step()
	if ok, reason := h.r.Ready(); ok {
		t.Fatalf("still ready %s after the last success", elapsed+retry)
	} else {
		t.Logf("readiness after the tolerance: %s", reason)
	}

	nrf.mu.Lock()
	nrf.register = nil
	nrf.mu.Unlock()
	h.step()
	if ok, reason := h.r.Ready(); !ok {
		t.Fatalf("not ready after the NRF came back: %s", reason)
	}
}

func TestReadinessNotRequired(t *testing.T) {
	r := New(newStub(), Options{Profile: profile(), RequireRegistration: false})
	if ok, _ := r.Ready(); !ok {
		t.Error("readiness must not depend on the NRF when requireNrfRegistration is false")
	}
}

func TestDeregister(t *testing.T) {
	nrf := newStub()
	h := start(t, nrf, false)
	h.idle()
	h.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), waitMax)
	defer cancel()
	if err := h.r.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	h.expectOps("register", "deregister")
	if h.r.Registered() {
		t.Error("still registered after Deregister")
	}
	if err := h.r.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	h.expectOps("register", "deregister") // idempotent: no second DELETE
}

func TestDeregisterWhenNeverRegistered(t *testing.T) {
	nrf := newStub()
	nrf.register = []error{errDown, errDown, errDown}
	h := start(t, nrf, false)
	h.idle()
	h.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), waitMax)
	defer cancel()
	if err := h.r.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	h.expectOps("register") // no DELETE for a registration that never happened
}

type deviationCounter struct {
	mu sync.Mutex
	n  map[string]int
}

func (d *deviationCounter) ObservePeerDeviation(peer, kind string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.n[peer+"/"+kind]++
}

// TestRegisterDeviationsCounted: the deviations of an NFRegister response are counted
// once each (nwdaf_sbi_peer_deviation_total); heartbeats add none.
func TestRegisterDeviationsCounted(t *testing.T) {
	nrf := newStub()
	nrf.devs = []interop.Deviation{interop.MissingLocation, interop.UnexpectedSuccessCode}
	clk := clock.NewManual(time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC))
	devs := &deviationCounter{n: map[string]int{}}
	r := New(nrf, Options{Profile: profile(), RetryInterval: retry, LossTolerance: 3, Clock: clk, Deviations: devs})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go r.Run(ctx)
	h := &harness{t: t, nrf: nrf, clk: clk, r: r, cancel: cancel}
	h.idle()
	h.step() // one heartbeat
	h.expectOps("register", "update/nfStatus")
	devs.mu.Lock()
	defer devs.mu.Unlock()
	if want := map[string]int{"NRF/missing-location": 1, "NRF/unexpected-success-code": 1}; fmt.Sprint(devs.n) != fmt.Sprint(want) {
		t.Errorf("deviations %v, want %v", devs.n, want)
	}
}
