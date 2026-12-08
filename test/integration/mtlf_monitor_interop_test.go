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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sbiclient "github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodelmonitor"
	"github.com/gin-gonic/gin"
)

// The AnLF side: installed models and their accuracy, set by the test.
type interopModels struct {
	mu sync.Mutex
	m  map[int]mlmodelmonitor.InstalledModel
}

func (i *interopModels) InstalledByUID() map[int]mlmodelmonitor.InstalledModel {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := map[int]mlmodelmonitor.InstalledModel{}
	for k, v := range i.m {
		out[k] = v
	}
	return out
}

type interopAccuracy struct{ evaluated, correct atomic.Int64 }

func (a *interopAccuracy) TallyModel(string, string) (int, int, time.Time) {
	return int(a.evaluated.Load()), int(a.correct.Load()), time.Now().Add(-time.Hour)
}

// interopNotifier is the NWDAF's HTTPNotifier, counting what it delivered and what failed.
type interopNotifier struct {
	n          mlmodelmonitor.HTTPNotifier
	ok, failed atomic.Int64
}

func (r *interopNotifier) NotifyMonitor(ctx context.Context, uri string, b mlmodelmonitor.MLModelMonitorNotify) error {
	err := r.n.NotifyMonitor(ctx, uri, b)
	if err != nil {
		r.failed.Add(1)
	} else {
		r.ok.Add(1)
	}
	return err
}

// anlf is one NWDAF (AnLF) process: its MLModelMonitor service and the requests it answered.
type anlf struct {
	svc    *mlmodelmonitor.Service
	engine *gin.Engine
	mu     sync.Mutex
	seen   []string // "METHOD status"
}

func (a *anlf) count(s string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, v := range a.seen {
		if v == s {
			n++
		}
	}
	return n
}

type mtlfDriver struct {
	t   *testing.T
	in  io.WriteCloser
	out *bufio.Scanner
	cmd *exec.Cmd
}

// sync runs Monitor.sync and returns the MTLF's monitoring subscription Location ("" for none).
func (d *mtlfDriver) sync() string {
	loc, _ := d.do(map[string]any{"op": "sync"})["location"].(string)
	return loc
}

func (d *mtlfDriver) do(cmd map[string]any) map[string]any {
	d.t.Helper()
	b, err := json.Marshal(cmd)
	if err != nil {
		d.t.Fatal(err)
	}
	if _, err = d.in.Write(append(b, '\n')); err != nil {
		d.t.Fatal(err)
	}
	if !d.out.Scan() {
		d.t.Fatalf("%v: the MTLF driver ended: %v", cmd, d.out.Err())
	}
	var ans map[string]any
	if err = json.Unmarshal(d.out.Bytes(), &ans); err != nil {
		d.t.Fatalf("%v: %q", cmd, d.out.Text())
	}
	if e, ok := ans["error"]; ok {
		d.t.Fatalf("%v: %v", cmd, e)
	}
	return ans
}

// TestMTLFMonitorInterop runs the MLModelMonitor procedure of TS 23.288 V18.13.0 clause 6.2E.3.3
// between the real NWDAF service (mlmodelmonitor, its HTTP routes and HTTPNotifier over the SBI
// client) and the real MTLF consumer (nwdaf_mtlf Monitor and Service, served by Hypercorn), over
// HTTP on loopback; MTLF_PY names a Python with the MTLF requirements (make mtlf-interop-test).
// Synthetic models and accuracy; no data. The MTLF is configured with the AnLF as "localhost"
// while the AnLF's Location names 127.0.0.1 (its registered address, sbi.registerIPv4, may differ
// from the root the MTLF was given; in an Aether deployment both are
// nwdaf.aether-5gc.svc.cluster.local).
//
// Subscribe (201, Location) -> Notify (met, then not met: the MTLF asks to retrain the key) ->
// MTLF restart: the same subscription is renewed (PUT), not a second one created -> MTLF down:
// the notification fails, the next period delivers it -> AnLF restart: PUT 404, subscribed
// again -> lease: the AnLF ends a subscription at monDur, the MTLF subscribes again ->
// no active model: Unsubscribe (DELETE 204), the kept Location is gone.
func TestMTLFMonitorInterop(t *testing.T) {
	py := os.Getenv("MTLF_PY")
	if py == "" {
		t.Fatal("MTLF_PY is not set (make mtlf-interop-test)")
	}
	gin.SetMode(gin.TestMode)
	models := &interopModels{m: map[int]mlmodelmonitor.InstalledModel{}}
	acc := &interopAccuracy{}
	c, err := sbiclient.New(sbiclient.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	notifier := &interopNotifier{n: mlmodelmonitor.HTTPNotifier{Client: c}}

	var cur atomic.Pointer[anlf]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { cur.Load().engine.ServeHTTP(w, r) }))
	t.Cleanup(srv.Close)
	newANLF := func() *anlf {
		a := &anlf{}
		a.svc = mlmodelmonitor.New(mlmodelmonitor.Options{
			Models: models, Accuracy: acc, Notifier: notifier, MinEvaluated: 10,
			Root: srv.URL + "/" + mlmodelmonitor.API + "/" + mlmodelmonitor.Version,
		})
		a.engine = gin.New()
		a.engine.Use(func(g *gin.Context) {
			g.Next()
			a.mu.Lock()
			a.seen = append(a.seen, g.Request.Method+" "+http.StatusText(g.Writer.Status()))
			a.mu.Unlock()
		})
		mlmodelmonitor.AddRoutes(a.engine.Group("/"+mlmodelmonitor.API+"/"+mlmodelmonitor.Version), a.svc)
		cur.Store(a)
		return a
	}
	an := newANLF()

	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	regDir := t.TempDir()
	root := strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
	cmd := exec.CommandContext(t.Context(), py, "-I", "testdata/mtlf_monitor_driver.py", mtlfSrc(repo), regDir, root)
	cmd.Stderr = os.Stderr // the MTLF's log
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

	const key = "NSI_LOAD_LEVEL/1-010203/sessions_mean"
	ctx := context.Background()
	uid := int(d.do(map[string]any{"op": "promote", "key": key})["uid"].(float64))
	models.mu.Lock()
	models.m[uid] = mlmodelmonitor.InstalledModel{Key: key, ModelID: "interop"}
	models.mu.Unlock()

	// Subscribe.
	loc := d.sync()
	if !strings.HasPrefix(loc, srv.URL+"/nnwdaf-mlmodelmonitor/v1/subscriptions/") || an.count("POST Created") != 1 {
		t.Fatalf("subscribe: Location %q, %v", loc, an.seen)
	}
	// Notify: met (80 % >= 50 %), nothing to retrain; then not met (40 %): retrain the key.
	acc.evaluated.Store(100)
	acc.correct.Store(80)
	an.svc.Check(ctx, time.Now())
	if notifier.ok.Load() != 1 {
		t.Fatalf("notification met: %d delivered, %d failed", notifier.ok.Load(), notifier.failed.Load())
	}
	if keys := d.do(map[string]any{"op": "take"})["keys"].([]any); len(keys) != 0 {
		t.Errorf("accuracy met, retraining asked for %v", keys)
	}
	acc.correct.Store(40)
	an.svc.Check(ctx, time.Now())
	if keys := d.do(map[string]any{"op": "take"})["keys"].([]any); notifier.ok.Load() != 2 || len(keys) != 1 || keys[0] != key {
		t.Fatalf("not met: %d delivered, retrain %v", notifier.ok.Load(), keys)
	}

	// MTLF restart: the kept subscription is renewed, no second one.
	if got := d.do(map[string]any{"op": "restart"})["location"]; got != loc {
		t.Fatalf("after the MTLF restart the Location is %v, want %s", got, loc)
	}
	d.sync()
	if an.count("POST Created") != 1 || an.count("PUT OK") != 1 {
		t.Fatalf("MTLF restart: %v, want the subscription renewed (PUT), not a second POST", an.seen)
	}

	// MTLF down: the change to met fails; the next period delivers it.
	d.do(map[string]any{"op": "stop"})
	acc.correct.Store(90)
	an.svc.Check(ctx, time.Now())
	if notifier.failed.Load() != 1 {
		t.Fatalf("MTLF down: %d failed notifications, want 1", notifier.failed.Load())
	}
	d.do(map[string]any{"op": "start"})
	an.svc.Check(ctx, time.Now().Add(mlmodelmonitor.DefaultPeriod+time.Minute))
	if notifier.ok.Load() != 3 {
		t.Fatalf("after the MTLF came back: %d delivered, want 3", notifier.ok.Load())
	}

	// AnLF restart: its subscriptions are gone; the MTLF's PUT gets 404 and it subscribes again.
	an = newANLF()
	loc2 := d.sync()
	if an.count("PUT Not Found") != 1 || an.count("POST Created") != 1 || loc2 == loc {
		t.Fatalf("AnLF restart: %v, Location %s", an.seen, loc2)
	}

	// Lease: the AnLF ends a subscription not renewed by monDur (an hour); the MTLF subscribes again.
	an.svc.Check(ctx, time.Now().Add(61*time.Minute))
	loc3 := d.sync()
	if an.count("PUT Not Found") != 2 || an.count("POST Created") != 2 || loc3 == loc2 {
		t.Fatalf("after monDur: %v, Location %s", an.seen, loc3)
	}

	// No active model: Unsubscribe; the kept Location goes.
	d.do(map[string]any{"op": "retire", "key": key})
	if got := d.sync(); got != "" || an.count("DELETE No Content") != 1 {
		t.Fatalf("unsubscribe: Location %v, %v", got, an.seen)
	}
	if _, err := os.Stat(filepath.Join(regDir, "monitor.json")); !os.IsNotExist(err) {
		t.Errorf("monitor.json kept after the subscription was deleted: %v", err)
	}
	if notifier.failed.Load() != 1 {
		t.Errorf("%d failed notifications, want only the one while the MTLF was down", notifier.failed.Load())
	}
	d.sync()
	if an.count("DELETE No Content")+an.count("DELETE Not Found") != 1 {
		t.Errorf("deleted again: %v", an.seen)
	}
	if _, err := in.Write([]byte(`{"op": "quit"}` + "\n")); err != nil {
		t.Fatal(err)
	}
}

// mtlfSrc is the MTLF source the driver runs: MTLF_SRC (an older version, for the mixed-version
// tests), else this repository's.
func mtlfSrc(repo string) string {
	if d := os.Getenv("MTLF_SRC"); d != "" {
		return d
	}
	return filepath.Join(repo, "mtlf")
}
