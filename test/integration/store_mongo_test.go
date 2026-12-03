// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && mongo

package integration

// The NWDAF runtime with the MongoDB store against a throw-away single-member replica set of
// a user-level mongod on a free 127.0.0.1 port, with data in a temporary directory. Never
// port 27017 or a shared replica set.
// Run with: go test -race -tags 'integration mongo' -run TestStoreReadiness ./test/integration/

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const s7dSet = "rs-s7d"

type mongod struct {
	bin, dir string
	port     int
	cmd      *exec.Cmd
	exited   chan struct{}
	waitErr  error // exit status of the last run, set before exited is closed
}

func (m *mongod) addr() string { return "127.0.0.1:" + strconv.Itoa(m.port) }

// startMongod starts a one-member replica set and waits until it accepts writes.
func startMongod(t *testing.T) *mongod {
	t.Helper()
	bin := os.Getenv("NWDAF_TEST_MONGOD")
	if bin == "" {
		var err error
		if bin, err = exec.LookPath("mongod"); err != nil {
			t.Fatalf("mongod not found (set NWDAF_TEST_MONGOD): %v", err)
		}
	}
	m := &mongod{bin: bin, dir: t.TempDir()}
	for m.port == 0 || m.port == 27017 {
		m.port = freePort(t)
	}
	m.start(t)
	t.Cleanup(m.kill)
	c, err := mongodriver.Connect(options.Client().ApplyURI("mongodb://" + m.addr() + "/?directConnection=true"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Disconnect(context.Background()); err != nil {
			t.Logf("disconnect: %v", err)
		}
	}()
	ctx, cancel := contextWithTimeout(3 * time.Minute)
	defer cancel()
	cfg := bson.D{{Key: "_id", Value: s7dSet}, {Key: "members", Value: bson.A{bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: m.addr()}}}}}
	if err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: cfg}}).Err(); err != nil {
		t.Fatalf("replSetInitiate: %v", err)
	}
	m.waitWritable(t, c, ctx)
	return m
}

func (m *mongod) start(t *testing.T) {
	t.Helper()
	m.cmd = exec.CommandContext(context.Background(), m.bin, "--replSet", s7dSet, "--port", strconv.Itoa(m.port),
		"--bind_ip", "127.0.0.1", "--dbpath", m.dir, "--logpath", filepath.Join(m.dir, "mongod.log"), "--logappend",
		"--nounixsocket", "--wiredTigerCacheSizeGB", "0.25", "--oplogSize", "64")
	m.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := m.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	m.exited = exited
	cmd := m.cmd
	go func() {
		// A killed mongod exits with an error; it is kept for failure messages.
		m.waitErr = cmd.Wait()
		close(exited)
	}()
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		d := net.Dialer{Timeout: 200 * time.Millisecond}
		if c, err := d.DialContext(context.Background(), "tcp", m.addr()); err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	select {
	case <-exited:
		t.Fatalf("mongod on %d exited at start: %v (see %s/mongod.log)", m.port, m.waitErr, m.dir)
	default:
	}
	t.Fatalf("mongod on %d did not listen within 2 min (see %s/mongod.log)", m.port, m.dir)
}

func (m *mongod) waitWritable(t *testing.T, c *mongodriver.Client, ctx context.Context) {
	t.Helper()
	for {
		var hello struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}
		if c.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello) == nil && hello.IsWritablePrimary {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("the test replica set has no writable primary")
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// kill stops mongod at once (SIGKILL to its process group).
func (m *mongod) kill() {
	select {
	case <-m.exited:
		return
	default:
	}
	if err := syscall.Kill(-m.cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return // cannot signal it: do not wait forever
	}
	<-m.exited
}

func scrape(t *testing.T, addr, metric string) string {
	t.Helper()
	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+addr+"/metrics")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return ""
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if strings.HasPrefix(line, metric+" ") {
			return strings.TrimPrefix(line, metric+" ")
		}
	}
	return ""
}

func healthz(t *testing.T, addr string) int {
	t.Helper()
	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+addr+"/healthz")
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

// TestStoreReadinessThroughOutage: readiness waits for the store; a MongoDB outage
// shorter than readiness.mongoLossTolerance leaves /readyz ok, a longer one turns it to
// 503 "store: ...", /healthz stays alive throughout, nwdaf_mongodb_up follows the outage,
// and the NWDAF recovers when MongoDB returns, without a restart.
func TestStoreReadinessThroughOutage(t *testing.T) {
	m := startMongod(t)
	const tolerance = 20 * time.Second
	yes := true
	rt := startRuntime(t, "http", nil, nil, func(c *factory.Configuration) {
		c.Mongodb.Enabled = &yes
		c.Mongodb.Url = "mongodb://" + m.addr() + "/?replicaSet=" + s7dSet
		c.Mongodb.Name = "nwdaf_s7d"
		c.Readiness.MongoLossTolerance = tolerance
	})
	metricsAddr := rt.MetricsAddr().String()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		status, body := readyz(t, rt)
		if status == http.StatusOK && strings.Contains(body, "store") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not ready within 2 min: %d %q", status, body)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if up := scrape(t, metricsAddr, "nwdaf_mongodb_up"); up != "1" {
		t.Errorf("nwdaf_mongodb_up = %q while connected, want 1", up)
	}
	ctx, cancel := contextWithTimeout(time.Minute)
	defer cancel()
	sub := store.Subscription{CorrID: "s7d", Key: "s7d-key", Kind: store.KindAMFEventExposure, State: store.StatePending}
	if _, err := rt.Store.Subscriptions().Create(ctx, sub); err != nil {
		t.Fatalf("Create through the runtime's store: %v", err)
	}
	if ops := scrape(t, metricsAddr, `nwdaf_store_operations_total{op="subscription_create",result="ok"}`); ops != "1" {
		t.Errorf("nwdaf_store_operations_total for the Create = %q, want 1", ops)
	}

	// The prober must be running before the outage: the last contact advances within a
	// few probe intervals (every 2 s). Checked here, independently of the readiness check.
	before := rt.StoreLastContact()
	advanced := false
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if rt.StoreLastContact().After(before) {
			advanced = true
			break
		}
	}
	if !advanced {
		t.Fatalf("last MongoDB contact stuck at %s while MongoDB was up: the probe is not running", before)
	}

	m.kill()
	killedAt := time.Now()
	// Each answer is judged by when its request ran: the check is evaluated once per
	// request, somewhere between its start and its end.
	var lastOKStart, notReadyEnd time.Time
	for time.Since(killedAt) < tolerance+30*time.Second {
		if code := healthz(t, metricsAddr); code != http.StatusOK {
			t.Fatalf("/healthz = %d during the MongoDB outage, want 200", code)
		}
		reqStart := time.Now()
		status, body := readyz(t, rt)
		if status == http.StatusOK {
			lastOKStart = reqStart
			time.Sleep(250 * time.Millisecond)
			continue
		}
		if !strings.Contains(body, "store") {
			t.Fatalf("/readyz %d %q: not ready for another reason", status, body)
		}
		notReadyEnd = time.Now()
		t.Logf("/readyz %d %q after %s", status, body, notReadyEnd.Sub(killedAt).Round(time.Millisecond))
		break
	}
	if notReadyEnd.IsZero() {
		t.Fatalf("/readyz still ok %s after the outage began (tolerance %s)", tolerance+30*time.Second, tolerance)
	}
	// The tolerance counts from the store's last round trip, which precedes the kill by
	// about one probe interval (2 s), more on a loaded host (up to 3.3 s seen).
	// So readiness is judged against that contact, and the prober against the kill. A 200
	// is wrong for a request that started after the deadline; a 503 is wrong for a request
	// that ended before it.
	last := rt.StoreLastContact()
	readyUntil := last.Add(tolerance)
	t.Logf("last MongoDB contact %s before the kill; last 200 for a request started %s after it, 503 for one ended %s after it",
		killedAt.Sub(last).Round(time.Millisecond), lastOKStart.Sub(last).Round(time.Millisecond), notReadyEnd.Sub(last).Round(time.Millisecond))
	if !lastOKStart.IsZero() && lastOKStart.After(readyUntil) {
		t.Errorf("/readyz 200 for a request started %s after the last MongoDB contact (tolerance %s)", lastOKStart.Sub(last), tolerance)
	}
	if !notReadyEnd.After(readyUntil) {
		t.Errorf("/readyz 503 for a request ended %s after the last MongoDB contact, before the %s tolerance", notReadyEnd.Sub(last), tolerance)
	}
	// Three probe intervals: a prober that stopped would leave a longer gap. The largest gap
	// seen on a loaded host was 3.3 s.
	if gap := killedAt.Sub(last); gap > 6*time.Second || gap < -time.Second {
		t.Errorf("last MongoDB contact %s before the kill: more than three probe intervals (2 s)", gap)
	}
	if up := scrape(t, metricsAddr, "nwdaf_mongodb_up"); up != "0" {
		t.Errorf("nwdaf_mongodb_up = %q during the outage, want 0", up)
	}

	m.start(t)
	recovered := time.Now()
	for {
		status, _ := readyz(t, rt)
		if status == http.StatusOK {
			break
		}
		if time.Since(recovered) > 2*time.Minute {
			t.Fatal("not ready again within 2 min of MongoDB's return")
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("ready again %s after MongoDB returned", time.Since(recovered).Round(time.Millisecond))
	getCtx, cancelGet := contextWithTimeout(time.Minute) // the outage used up much of ctx
	defer cancelGet()
	got, err := rt.Store.Subscriptions().Get(getCtx, "s7d")
	if err != nil || got.Key != "s7d-key" {
		t.Errorf("Get after recovery: %+v %v", got, err)
	}
	if up := scrape(t, metricsAddr, "nwdaf_mongodb_up"); up != "1" {
		t.Errorf("nwdaf_mongodb_up = %q after recovery, want 1", up)
	}
	if code := healthz(t, metricsAddr); code != http.StatusOK {
		t.Errorf("/healthz = %d after recovery", code)
	}
}
