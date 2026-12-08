// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//
//go:build integration && mtlfinterop

package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	sbiclient "github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodel"
)

const (
	provKey = "NF_LOAD/AMF/load_mean"
	opKey   = "key"      // the driver's command attribute naming a model key
	opArt   = "artefact" // the driver's command attribute holding an artefact
	// opPromoteArt is the driver's op that stores an artefact and makes it the active model.
	opPromoteArt = "promote_artefact"
)

type provRecorder struct {
	mu sync.Mutex
	n  map[string]int
}

func (r *provRecorder) ObserveMLModel(result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n[result]++
}

func (r *provRecorder) get(result string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n[result]
}

// provArtefact is the golden Holt-Winters artefact with the given key and modelId.
func provArtefact(t *testing.T, repo, modelID string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repo, "analytics/forecast/testdata/golden_hw.json"))
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		Artefact map[string]any `json:"artefact"`
	}
	if err = json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	g.Artefact["key"], g.Artefact["modelId"] = provKey, modelID
	out, err := json.Marshal(g.Artefact)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// eventually waits up to 5 s for cond.
func eventually(t *testing.T, what string, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for time.Since(start) < 5*time.Second {
		if cond() {
			return time.Since(start)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s: not within 5 s", what)
	return 0
}

// TestMTLFProvisionLifecycleInterop runs the model lifecycle between the real NWDAF client
// (mlmodel.Client: subscription, callback, artefact fetch and digest check, validity, revocation)
// and the real MTLF (nwdaf_mtlf Registry and Service, served by Hypercorn), over HTTP on
// loopback; MTLF_PY as for TestMTLFMonitorInterop. Synthetic artefacts (the golden one), no data.
//
// promote -> the 201 installs it with a validity period (the lease) and the AnLF registers it
// (Nnwdaf_MLModelMonitor_Register at the MTLF) -> retire + revocation: the AnLF drops it at once
// (no resubscription: the reported 15-minute stale window) and deregisters it -> the revocation
// again (duplicate): nothing changes -> MTLF restart (registrations kept) -> a replacement is
// notified, installed and registered -> the old revocation once more: the replacement stays ->
// AnLF restart: it registers the replacement again, the MTLF keeps one registration -> AnLF
// shutdown: deregistered.
func TestMTLFProvisionLifecycleInterop(t *testing.T) {
	py := os.Getenv("MTLF_PY")
	if py == "" {
		t.Fatal("MTLF_PY is not set (make mtlf-interop-test)")
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var cli *mlmodel.Client
	var cliMu sync.Mutex
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n mlmodel.NwdafMLModelProvNotif
		if derr := json.NewDecoder(r.Body).Decode(&n); derr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		cliMu.Lock()
		c := cli
		cliMu.Unlock()
		c.Notify(r.Context(), n)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(callback.Close)

	cmd := exec.CommandContext(t.Context(), py, "-I", "testdata/mtlf_monitor_driver.py", filepath.Join(repo, "mtlf"),
		t.TempDir(), "http://127.0.0.1:9/unused")
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	d := &mtlfDriver{t: t, in: in, out: bufio.NewScanner(stdout), cmd: cmd}
	t.Cleanup(func() {
		_ = in.Close()
		if werr := cmd.Wait(); werr != nil {
			t.Logf("MTLF driver: %v", werr)
		}
	})
	if !d.out.Scan() {
		t.Fatal("the MTLF did not start")
	}
	var hello struct {
		Port int `json:"port"`
	}
	if err = json.Unmarshal(d.out.Bytes(), &hello); err != nil {
		t.Fatal(err)
	}
	mtlf := fmt.Sprintf("http://127.0.0.1:%d", hello.Port)

	hc, err := sbiclient.New(sbiclient.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	rec := &provRecorder{n: map[string]int{}}
	d.do(map[string]any{"op": opPromoteArt, opKey: provKey, opArt: provArtefact(t, repo, "m-interop-1")})
	const consumer = "5a1c0b5e-1d2c-4f3a-9b8e-7d6c5b4a3f21"
	start := func() (*mlmodel.Client, context.CancelFunc) {
		c := mlmodel.New(mlmodel.Options{
			APIRoot: mtlf, HTTP: hc, NotifURI: callback.URL + "/ml-model-notify/x", NFTypes: []gen.NFType{gen.NFTypeAMF},
			Resubscribe: time.Hour, Recorder: rec, RegisterAt: mtlf, ConsumerID: consumer, CorrID: consumer, // as the runtime: both the NF instance ID
		})
		cliMu.Lock()
		cli = c
		cliMu.Unlock()
		ctx, cancel := context.WithCancel(context.Background())
		go c.Run(ctx)
		go c.RunEnforce(ctx, time.Minute)
		return c, cancel
	}
	registered := func(want ...float64) {
		t.Helper()
		eventually(t, "MTLF registrations", func() bool {
			got, _ := d.do(map[string]any{"op": "registrations"})["models"].([]any)
			if len(got) != len(want) {
				return false
			}
			for i := range got {
				if got[i] != want[i] {
					return false
				}
			}
			return true
		})
	}
	c, stop := start()
	t.Cleanup(func() { stop() })
	eventually(t, "the 201's model installed", func() bool { return c.Model(provKey) != nil })
	registered(1)

	// Retirement with revocation: dropped without any resubscription.
	if ans := d.do(map[string]any{"op": "retire_revoke", opKey: provKey}); ans["ok"] != true || ans["revoked"] != 1.0 {
		t.Fatalf("retire_revoke: %v", ans)
	}
	took := eventually(t, "the revoked model dropped", func() bool { return c.Model(provKey) == nil && len(c.Installed()) == 0 })
	t.Logf("revocation took effect %s after the MTLF's call returned (it delivers before returning; was: up to the "+
		"30-minute resubscription)", took.Round(time.Millisecond))
	registered()                              // deregistered
	d.do(map[string]any{"op": "revoke_last"}) // duplicate
	eventually(t, "the duplicate revocation counted", func() bool { return rec.get("revoked") >= 2 })
	if c.Model(provKey) != nil {
		t.Fatal("a duplicate revocation brought a model back")
	}

	// MTLF restart, then a replacement (another artefact, higher modelUniqueId), notified.
	d.do(map[string]any{"op": "restart"})
	d.do(map[string]any{"op": opPromoteArt, opKey: provKey, opArt: provArtefact(t, repo, "m-interop-2")})
	d.do(map[string]any{"op": "notify", opKey: provKey})
	eventually(t, "the replacement installed after the MTLF restart", func() bool {
		m := c.Model(provKey)
		return m != nil && m.ID() == "m-interop-2"
	})
	registered(2)
	// The old revocation once more (late, out of order): the replacement stays.
	d.do(map[string]any{"op": "revoke_last"})
	time.Sleep(300 * time.Millisecond)
	if m := c.Model(provKey); m == nil || m.ID() != "m-interop-2" {
		t.Fatalf("after the old revocation: %v", c.Installed())
	}
	// AnLF restart without a clean shutdown (its registrations stay at the MTLF): the new process
	// registers the model again; the MTLF answers with the existing registration.
	// (Two processes with one NF instance ID share the registration: the NWDAF Deployment is
	// Recreate, so the old one has ended before the new one registers.)
	c2, stop2 := start()
	eventually(t, "the replacement installed after the AnLF restart", func() bool { return c2.Model(provKey) != nil })
	eventually(t, "registered again", func() bool { return len(c2.Registered()) == 1 })
	registered(2)
	stop() // the first process ends: its shutdown deregisters too (the same registration)
	stop2()
	registered()
}

// TestMTLFShadowCandidateInterop: a candidate the MTLF validated and staged (automatic promotion
// off) is fetched by its SHA-256 from the real MTLF when the operator asks for shadow evaluation
// at the AnLF, held in shadow (not served), and becomes ACTIVE only after the operator's
// promotion at the MTLF and the MTLF's notification.
func TestMTLFShadowCandidateInterop(t *testing.T) {
	py := os.Getenv("MTLF_PY")
	if py == "" {
		t.Fatal("MTLF_PY is not set (make mtlf-interop-test)")
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var cli *mlmodel.Client
	var cliMu sync.Mutex
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n mlmodel.NwdafMLModelProvNotif
		if json.NewDecoder(r.Body).Decode(&n) == nil {
			cliMu.Lock()
			c := cli
			cliMu.Unlock()
			c.Notify(r.Context(), n)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(callback.Close)
	cmd := exec.CommandContext(t.Context(), py, "-I", "testdata/mtlf_monitor_driver.py", filepath.Join(repo, "mtlf"),
		t.TempDir(), "http://127.0.0.1:9/unused")
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	d := &mtlfDriver{t: t, in: in, out: bufio.NewScanner(stdout), cmd: cmd}
	t.Cleanup(func() {
		_ = in.Close()
		if werr := cmd.Wait(); werr != nil {
			t.Logf("MTLF driver: %v", werr)
		}
	})
	if !d.out.Scan() {
		t.Fatal("the MTLF did not start")
	}
	var hello struct {
		Port int `json:"port"`
	}
	if err = json.Unmarshal(d.out.Bytes(), &hello); err != nil {
		t.Fatal(err)
	}
	mtlf := fmt.Sprintf("http://127.0.0.1:%d", hello.Port)
	sha, _ := d.do(map[string]any{"op": "stage_artefact", opKey: provKey, opArt: provArtefact(t, repo, "m-cand-1")})["sha"].(string)
	hc, err := sbiclient.New(sbiclient.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	states := memory.New(memory.Options{}).ModelStates()
	c := mlmodel.New(mlmodel.Options{
		APIRoot: mtlf, HTTP: hc, NotifURI: callback.URL + "/ml-model-notify/x", NFTypes: []gen.NFType{gen.NFTypeAMF},
		Resubscribe: time.Hour, States: states,
	})
	cliMu.Lock()
	cli = c
	cliMu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go c.Run(ctx)
	eventually(t, "subscribed (no model offered)", func() bool { return len(c.Installed()) == 0 })
	if err = states.Put(ctx, store.ModelState{SHA256: sha, Key: provKey, State: store.ModelShadowRequested, At: time.Now(), By: "ops-1"}); err != nil {
		t.Fatal(err)
	}
	c.SyncStates(ctx)
	if c.Held()[sha] != "SHADOW" || c.Shadow(provKey) == nil || c.Model(provKey) != nil {
		t.Fatalf("held %v, shadow %v, served %v", c.Held(), c.Shadow(provKey), c.Model(provKey))
	}
	d.do(map[string]any{"op": "promote_staged", opKey: provKey, "sha": sha, "by": "ops-1"})
	d.do(map[string]any{"op": "notify", opKey: provKey})
	eventually(t, "active after the operator's promotion at the MTLF", func() bool {
		m := c.Model(provKey)
		return m != nil && m.ID() == "m-cand-1"
	})
	if _, held := c.Held()[sha]; held {
		t.Fatal("still held after activation")
	}
}
