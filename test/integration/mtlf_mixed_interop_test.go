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
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodel"
)

// TestMixedNewNWDAFOldMTLF: this NWDAF's provisioning client against an older MTLF (MTLF_SRC: the
// source directory of an MTLF version without model registrations, leases or revocation). It is
// skipped unless MTLF_PY and MTLF_SRC are set. Records
// what the combination does: the model is installed without a lease; registration is refused
// (404) and retried, the model stays in use; a retirement reaches the NWDAF only through the next
// resubscription (the old behaviour), and nothing else breaks.
func TestMixedNewNWDAFOldMTLF(t *testing.T) {
	py, src := os.Getenv("MTLF_PY"), os.Getenv("MTLF_SRC")
	if py == "" || src == "" {
		t.Skip("MTLF_PY and MTLF_SRC (an older MTLF) are needed")
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var cli *mlmodel.Client
	var mu sync.Mutex
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n mlmodel.NwdafMLModelProvNotif
		if json.NewDecoder(r.Body).Decode(&n) == nil {
			mu.Lock()
			c := cli
			mu.Unlock()
			c.Notify(r.Context(), n)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(callback.Close)
	cmd := exec.CommandContext(t.Context(), py, "-I", "testdata/mtlf_monitor_driver.py", src, t.TempDir(), "http://127.0.0.1:9/unused")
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
	if ans := d.do(map[string]any{"op": "registrations"}); ans["unsupported"] == nil {
		t.Fatalf("MTLF_SRC is not an MTLF without registrations: %v", ans)
	}
	hc, err := sbiclient.New(sbiclient.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	rec := &provRecorder{n: map[string]int{}}
	d.do(map[string]any{"op": opPromoteArt, opKey: provKey, opArt: provArtefact(t, repo, "m-mixed-1")})
	c := mlmodel.New(mlmodel.Options{
		APIRoot: mtlf, HTTP: hc, NotifURI: callback.URL + "/ml-model-notify/x", NFTypes: []gen.NFType{gen.NFTypeAMF},
		Resubscribe: 2 * time.Second, Recorder: rec, RegisterAt: mtlf, ConsumerID: "5a1c0b5e-1d2c-4f3a-9b8e-7d6c5b4a3f21",
	})
	mu.Lock()
	cli = c
	mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go c.Run(ctx)
	go c.RunEnforce(ctx, 200*time.Millisecond)
	eventually(t, "installed from the old MTLF's 201", func() bool { return c.Model(provKey) != nil })
	time.Sleep(time.Second) // several registration attempts
	if len(c.Registered()) != 0 || c.Model(provKey) == nil {
		t.Fatalf("registered %v, model %v: a refused registration must not stop the model's use", c.Registered(), c.Model(provKey))
	}
	if ans := d.do(map[string]any{"op": "retire_revoke", opKey: provKey}); ans["unsupported"] == nil {
		t.Fatalf("the old MTLF revoked: %v", ans)
	}
	d.do(map[string]any{"op": "retire", opKey: provKey})
	if c.Model(provKey) == nil {
		t.Fatal("dropped before any resubscription: not the old MTLF's behaviour")
	}
	took := eventually(t, "withdrawn at the next resubscription", func() bool { return c.Model(provKey) == nil })
	t.Logf("withdrawn %s after the retirement (resubscription period 2 s here, 30 min deployed)", took.Round(10*time.Millisecond))
}
