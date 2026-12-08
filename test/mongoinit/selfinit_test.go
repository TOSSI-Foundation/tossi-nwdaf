// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

// Package mongoinit tests deploy/mongodb-nwdaf/self-init.sh, the exec-free initialisation of the
// dedicated NWDAF MongoDB, against a throw-away mongod on 127.0.0.1 with synthetic secrets and a
// temporary data directory: first start, readiness only after initialisation, idempotent
// restart on the same data, completion of a partial earlier initialisation, a wrong password, a
// mongod that cannot start, clean shutdown on SIGTERM, and no secret in the output. Needs
// mongod and mongosh in PATH (or NWDAF_TEST_MONGOD, NWDAF_TEST_MONGOSH).
package mongoinit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/mongo"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	rootPassword  = "root-test-secret-7Q2"
	nwdafPassword = "nwdaf-test-secret-9K4"
	readyTimeout  = 3 * time.Minute
)

var script = filepath.Join("..", "..", "deploy", "mongodb-nwdaf", "self-init.sh")

func tool(t *testing.T, env, name string) string {
	t.Helper()
	if p := os.Getenv(env); p != "" {
		return p
	}
	p, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("%s not found (set %s)", name, env)
	}
	return p
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// pod is one emulated pod: its secrets, data directory and port.
type pod struct {
	t                *testing.T
	dir, secrets, db string
	port             int
	mongod, mongosh  string
	runs             int
}

func newPod(t *testing.T) *pod {
	t.Helper()
	dir := t.TempDir()
	l := &pod{
		t: t, dir: dir, secrets: filepath.Join(dir, "secrets"), db: filepath.Join(dir, "data", "db"),
		port: freePort(t), mongod: tool(t, "NWDAF_TEST_MONGOD", "mongod"), mongosh: tool(t, "NWDAF_TEST_MONGOSH", "mongosh"),
	}
	if err := os.MkdirAll(l.secrets, 0o700); err != nil {
		t.Fatal(err)
	}
	l.secret("mongodb-root-password", rootPassword)
	l.secret("mongodb-passwords", nwdafPassword)
	l.secret("mongodb-replica-set-key", strings.Repeat("k3yF1le", 20))
	return l
}

func (l *pod) secret(name, value string) {
	if err := os.WriteFile(filepath.Join(l.secrets, name), []byte(value), 0o600); err != nil {
		l.t.Fatal(err)
	}
}

func (l *pod) readyFile() string { return filepath.Join(l.dir, "ready") }

// run is one container start of the script.
type run struct {
	cmd  *exec.Cmd
	out  *safeBuffer
	done chan error
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func (l *pod) start() *run {
	l.t.Helper()
	l.runs++
	// Not the test's context: the script is stopped with SIGTERM, as the kubelet stops it.
	cmd := exec.CommandContext(context.Background(), "bash", script)
	cmd.Env = append(os.Environ(),
		"MONGOD="+l.mongod, "MONGOSH="+l.mongosh, "SECRETS_DIR="+l.secrets, "DBPATH="+l.db,
		"KEYFILE="+filepath.Join(l.dir, fmt.Sprintf("keyfile-%d", l.runs)), fmt.Sprintf("PORT=%d", l.port),
		"BIND_IP=127.0.0.1", fmt.Sprintf("RS_HOST=127.0.0.1:%d", l.port), "READY_FILE="+l.readyFile(),
		"INIT_RETRY_SECONDS=3", "INIT_TIMEOUT_SECONDS=150")
	r := &run{cmd: cmd, out: &safeBuffer{}, done: make(chan error, 1)}
	cmd.Stdout, cmd.Stderr = r.out, r.out
	if err := cmd.Start(); err != nil {
		l.t.Fatal(err)
	}
	go func() { r.done <- cmd.Wait() }()
	l.t.Cleanup(func() {
		if cmd.ProcessState == nil {
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				l.t.Logf("cleanup: SIGTERM: %v", err)
			}
			select {
			case err := <-r.done:
				if err != nil {
					l.t.Logf("cleanup: exited: %v", err)
				}
			case <-time.After(60 * time.Second):
				if err := cmd.Process.Kill(); err != nil {
					l.t.Logf("cleanup: kill: %v", err)
				}
			}
		}
		noSecret(l.t, r.out.String())
	})
	return r
}

// waitReady waits for the ready file, failing early if the script exits.
func (l *pod) waitReady(r *run) {
	l.t.Helper()
	deadline := time.Now().Add(readyTimeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(l.readyFile()); err == nil {
			return
		}
		select {
		case err := <-r.done:
			l.t.Fatalf("the script exited before it was ready (%v):\n%s", err, tail(r.out.String()))
		case <-time.After(250 * time.Millisecond):
		}
	}
	l.t.Fatalf("not ready after %s:\n%s", readyTimeout, tail(r.out.String()))
}

// stop sends SIGTERM and returns the exit code.
func (l *pod) stop(r *run) int {
	l.t.Helper()
	if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		l.t.Fatal(err)
	}
	select {
	case err := <-r.done:
		r.done <- err // for Cleanup
		var ee *exec.ExitError
		switch {
		case err == nil:
			return 0
		case errors.As(err, &ee):
			return ee.ExitCode()
		default:
			l.t.Fatal(err)
		}
	case <-time.After(90 * time.Second):
		l.t.Fatalf("no exit 90 s after SIGTERM:\n%s", tail(r.out.String()))
	}
	return -1
}

func tail(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > 40 {
		lines = lines[len(lines)-40:]
	}
	return strings.Join(lines, "\n")
}

func noSecret(t *testing.T, out string) {
	t.Helper()
	for _, s := range []string{rootPassword, nwdafPassword, "k3yF1le"} {
		if strings.Contains(out, s) {
			t.Errorf("a secret appears in the script output")
		}
	}
}

func (l *pod) client(user, password, db string) *mongodriver.Client {
	l.t.Helper()
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true&serverSelectionTimeoutMS=20000", l.port)
	o := options.Client().ApplyURI(uri)
	if user != "" {
		o.SetAuth(options.Credential{Username: user, Password: password, AuthSource: db})
	}
	c, err := mongodriver.Connect(o)
	if err != nil {
		l.t.Fatal(err)
	}
	l.t.Cleanup(func() {
		if err := c.Disconnect(context.Background()); err != nil {
			l.t.Logf("disconnect: %v", err)
		}
	})
	return c
}

// withStore opens the NWDAF's MongoDB store as user nwdaf (the URL the NWDAF gets from its
// Secret) and retries f until the store answers, at most two minutes.
func (l *pod) withStore(f func(*mongo.Store) error) {
	l.t.Helper()
	s, err := mongo.Open(mongo.Options{
		URL:      fmt.Sprintf("mongodb://nwdaf:%s@127.0.0.1:%d/nwdaf?authSource=nwdaf&replicaSet=rsnwdaf", nwdafPassword, l.port),
		Database: "nwdaf",
	})
	if err != nil {
		l.t.Fatal(err)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = s.Close(c)
	}()
	var last error
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		if last = f(s); last == nil {
			return
		}
	}
	l.t.Fatalf("the NWDAF store did not answer: %v", last)
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return c
}

// checkAccess: unauthenticated access is refused, root administers the replica set, and the
// nwdaf user writes database nwdaf only.
func (l *pod) checkAccess(wantDocs int64) {
	t := l.t
	t.Helper()
	if _, err := l.client("", "", "").Database("nwdaf").ListCollectionNames(ctx(t), bson.D{}); err == nil {
		t.Error("unauthenticated listCollections succeeded")
	}
	var st struct {
		Set     string `bson:"set"`
		Members []struct {
			StateStr string `bson:"stateStr"`
		} `bson:"members"`
	}
	if err := l.client("root", rootPassword, "admin").Database("admin").RunCommand(ctx(t), bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&st); err != nil {
		t.Fatalf("replSetGetStatus as root: %v", err)
	}
	if st.Set != "rsnwdaf" || len(st.Members) != 1 || st.Members[0].StateStr != "PRIMARY" {
		t.Errorf("replica set %+v, want rsnwdaf with one PRIMARY", st)
	}
	nw := l.client("nwdaf", nwdafPassword, "nwdaf")
	coll := nw.Database("nwdaf").Collection("selfinit_probe")
	if wantDocs == 0 {
		if _, err := coll.InsertOne(ctx(t), bson.D{{Key: "probe", Value: 1}}); err != nil {
			t.Fatalf("nwdaf insert into nwdaf: %v", err)
		}
		wantDocs = 1
	}
	if n, err := coll.CountDocuments(ctx(t), bson.D{}); err != nil || n != wantDocs {
		t.Errorf("documents in nwdaf.selfinit_probe: %d (%v), want %d", n, err, wantDocs)
	}
	if _, err := nw.Database("admin").ListCollectionNames(ctx(t), bson.D{}); err == nil {
		t.Error("the nwdaf user can read database admin")
	}
	if _, err := nw.Database("other").Collection("x").InsertOne(ctx(t), bson.D{{Key: "x", Value: 1}}); err == nil {
		t.Error("the nwdaf user can write another database")
	}
}

// TestFirstStartAndIdempotentRestart: the first start on an empty volume, then the
// persistence check (a restart on the same data): initialised once, the data kept, nothing
// re-created, clean exits, the ready file only while initialised.
func TestFirstStartAndIdempotentRestart(t *testing.T) {
	l := newPod(t)
	r1 := l.start()
	l.waitReady(r1)
	out := r1.out.String()
	for _, want := range []string{"replica set rsnwdaf initiated", "created user root@admin", "created user nwdaf@nwdaf", "nwdaf credentials verified", "initialised: ready"} {
		if !strings.Contains(out, want) {
			t.Errorf("first start: no %q in the output", want)
		}
	}
	l.checkAccess(0)
	// What the NWDAF keeps: an NB subscription written by the NWDAF's own store code as user
	// nwdaf must be read back after the restart.
	nb := store.NBSubscription{
		ID: "f4-persistence-probe", NotificationURI: "http://consumer.example.org/n",
		Body: []byte(`{"probe":true}`), CreatedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	nb.UpdatedAt = nb.CreatedAt
	l.withStore(func(s *mongo.Store) error {
		_, err := s.NBSubscriptions().Create(ctx(t), nb)
		return err
	})
	if code := l.stop(r1); code != 0 {
		t.Fatalf("first run: exit %d after SIGTERM:\n%s", code, tail(r1.out.String()))
	}
	if _, err := os.Stat(l.readyFile()); err == nil {
		t.Error("the ready file outlives mongod")
	}

	r2 := l.start()
	l.waitReady(r2)
	out = r2.out.String()
	for _, want := range []string{"replica set rsnwdaf already configured", "user root@admin exists", "user nwdaf@nwdaf exists", "nwdaf credentials verified"} {
		if !strings.Contains(out, want) {
			t.Errorf("restart: no %q in the output", want)
		}
	}
	for _, unwanted := range []string{"initiated", "created user"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("restart re-initialised (%q)", unwanted)
		}
	}
	l.checkAccess(1) // the document written before the restart is still there
	l.withStore(func(s *mongo.Store) error {
		got, err := s.NBSubscriptions().Get(ctx(t), nb.ID)
		if err == nil && (got.NotificationURI != nb.NotificationURI || string(got.Body) != string(nb.Body)) {
			t.Errorf("NB subscription after the restart: %+v", got)
		}
		return err
	})
	if code := l.stop(r2); code != 0 {
		t.Errorf("restart: exit %d after SIGTERM", code)
	}
}

// TestStaleReadyFileRemoved: a ready file left in the pod's /tmp by an earlier container (it
// survives a container restart) does not make the new one ready before it has initialised.
func TestStaleReadyFileRemoved(t *testing.T) {
	l := newPod(t)
	if err := os.WriteFile(l.readyFile(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r := l.start()
	time.Sleep(1500 * time.Millisecond)
	if _, err := os.Stat(l.readyFile()); err == nil && !strings.Contains(r.out.String(), "initialised: ready") {
		t.Fatal("the stale ready file is still there before initialisation")
	}
	l.waitReady(r)
}

// TestPartialInitialisationIsCompleted: a member whose replica set was initiated but whose
// users were never created (an earlier start stopped between the two) is completed through
// the localhost exception.
func TestPartialInitialisationIsCompleted(t *testing.T) {
	l := newPod(t)
	if err := os.MkdirAll(l.db, 0o700); err != nil {
		t.Fatal(err)
	}
	m := exec.CommandContext(context.Background(), l.mongod, "--dbpath", l.db, "--port", fmt.Sprint(l.port), "--bind_ip", "127.0.0.1", "--replSet", "rsnwdaf")
	var mout bytes.Buffer
	m.Stdout, m.Stderr = &mout, &mout
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	js := fmt.Sprintf(`rs.initiate({_id: "rsnwdaf", members: [{_id: 0, host: "127.0.0.1:%d"}]});
for (let i = 0; i < 120 && !db.hello().isWritablePrimary; i++) sleep(500);
print("primary " + db.hello().isWritablePrimary);`, l.port)
	var out []byte
	var err error
	for i := 0; i < 60; i++ {
		out, err = exec.CommandContext(context.Background(), l.mongosh, "--quiet", fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true", l.port), "--eval", js).CombinedOutput()
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil || !strings.Contains(string(out), "primary true") {
		t.Fatalf("preparing the half-initialised member: %v\n%s", err, out)
	}
	if err := m.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := m.Wait(); err != nil {
		t.Fatalf("the preparing mongod did not stop cleanly: %v\n%s", err, mout.String())
	}

	r := l.start()
	l.waitReady(r)
	got := r.out.String()
	if !strings.Contains(got, "already configured") || !strings.Contains(got, "created user root@admin") || !strings.Contains(got, "created user nwdaf@nwdaf") {
		t.Errorf("partial initialisation not completed as expected:\n%s", tail(got))
	}
	l.checkAccess(0)
}

// TestWrongPasswordStaysNotReady: when the users exist but the Secret no longer matches (a
// rotated password), the member is never reported ready, mongod keeps running, it retries, and
// it still stops cleanly.
func TestWrongPasswordStaysNotReady(t *testing.T) {
	l := newPod(t)
	r1 := l.start()
	l.waitReady(r1)
	if code := l.stop(r1); code != 0 {
		t.Fatalf("exit %d", code)
	}
	l.secret("mongodb-passwords", "a-different-test-secret")
	r2 := l.start()
	time.Sleep(40 * time.Second)
	if _, err := os.Stat(l.readyFile()); err == nil {
		t.Fatal("ready although the nwdaf password does not authenticate")
	}
	out := r2.out.String()
	if !strings.Contains(out, "initialisation not complete; retrying") || !strings.Contains(out, "does not authenticate") {
		t.Errorf("no retry or no reason in the output:\n%s", tail(out))
	}
	select {
	case err := <-r2.done:
		t.Fatalf("the script exited while mongod should keep running: %v", err)
	default:
	}
	if strings.Contains(out, "a-different-test-secret") {
		t.Error("the new password appears in the output")
	}
	if code := l.stop(r2); code != 0 {
		t.Errorf("exit %d after SIGTERM", code)
	}
}

// TestMongodFailureEndsTheContainer: a mongod that cannot start ends the script with a non-zero
// status (the kubelet restarts the container); nothing is reported ready.
func TestMongodFailureEndsTheContainer(t *testing.T) {
	l := newPod(t)
	if err := os.MkdirAll(filepath.Dir(l.db), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.db, []byte("not a directory"), 0o600); err != nil { // DBPATH is a file
		t.Fatal(err)
	}
	r := l.start()
	select {
	case err := <-r.done:
		r.done <- err
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() == 0 {
			t.Errorf("exit %v, want a non-zero status", err)
		}
	case <-time.After(90 * time.Second):
		t.Fatal("the script did not exit")
	}
	if _, err := os.Stat(l.readyFile()); err == nil {
		t.Error("ready although mongod never ran")
	}
}
