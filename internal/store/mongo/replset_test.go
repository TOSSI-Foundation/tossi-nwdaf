// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// replSet is a throw-away replica set of user-level mongod processes on 127.0.0.1,
// with data in a temporary directory. It never touches a deployed replica set or the
// host's MongoDB on 27017.
type replSet struct {
	name    string
	dir     string
	bin     string
	members []*member
	// preferFirst gives member 0 priority 2, so that it is primary whenever it is up.
	// Failover tests leave it off, so that a restarted member does not take over again.
	preferFirst bool
}

type member struct {
	port    int
	dbpath  string
	arbiter bool
	cmd     *exec.Cmd
	exited  chan struct{}
	waitErr error // the process's exit status, set before exited is closed
}

func (m *member) addr() string { return "127.0.0.1:" + strconv.Itoa(m.port) }

// running reports whether the member's process is up.
func (m *member) running() bool {
	if m.exited == nil {
		return false
	}
	select {
	case <-m.exited:
		return false
	default:
		return true
	}
}

const cmdReplSetGetStatus = "replSetGetStatus"

// memberStartTimeout bounds the wait for a started mongod to listen.
const memberStartTimeout = 2 * time.Minute

// forbiddenPorts are never used by a test replica set: 27017 is the host MongoDB's.
var forbiddenPorts = map[int]bool{27017: true}

func mongodPath() (string, error) {
	if p := os.Getenv("NWDAF_TEST_MONGOD"); p != "" {
		return p, nil
	}
	return exec.LookPath("mongod")
}

func freePort() (int, error) {
	for range 10 {
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			return 0, err
		}
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		if !forbiddenPorts[port] {
			return port, nil
		}
	}
	return 0, errors.New("no free port")
}

func freePorts(n int) ([]int, error) {
	ports := make([]int, n)
	for i := range ports {
		p, err := freePort()
		if err != nil {
			return nil, err
		}
		ports[i] = p
	}
	return ports, nil
}

// startReplSet starts data members (the first preferred as primary) and, if arbiter is
// set, an arbiter, then initiates the set, waits for a primary and a healthy secondary,
// and sets the cluster-wide default write concern to majority, as a deployed set has.
func startReplSet(name string, data int, arbiter bool) (*replSet, error) {
	n := data
	if arbiter {
		n++
	}
	ports, err := freePorts(n)
	if err != nil {
		return nil, err
	}
	return newReplSet(name, ports, arbiter, true)
}

// startReplSetOn is startReplSet on given ports; the last is the arbiter if arbiter is set.
func startReplSetOn(name string, ports []int, arbiter bool) (*replSet, error) {
	return newReplSet(name, ports, arbiter, true)
}

// startFailoverSet starts a primary, a secondary and an arbiter (a PSA layout) with equal
// priorities and the MongoDB default election settings (election timeout 10 s, heartbeat
// 2 s).
func startFailoverSet(name string) (*replSet, error) {
	ports, err := freePorts(3)
	if err != nil {
		return nil, err
	}
	return newReplSet(name, ports, true, false)
}

func newReplSet(name string, ports []int, arbiter, preferFirst bool) (*replSet, error) {
	bin, err := mongodPath()
	if err != nil {
		return nil, fmt.Errorf("mongod not found (set NWDAF_TEST_MONGOD): %w", err)
	}
	for _, p := range ports {
		if forbiddenPorts[p] {
			return nil, fmt.Errorf("port %d is reserved for the host MongoDB", p)
		}
	}
	dir, err := os.MkdirTemp("", "nwdaf-rs-")
	if err != nil {
		return nil, err
	}
	rs := &replSet{name: name, dir: dir, bin: bin, preferFirst: preferFirst}
	n := len(ports)
	for i, port := range ports {
		m := &member{port: port, dbpath: filepath.Join(dir, fmt.Sprintf("m%d", i)), arbiter: arbiter && i == n-1}
		rs.members = append(rs.members, m)
		if err := rs.startMember(m); err != nil {
			rs.stop()
			return nil, err
		}
	}
	if err := rs.initiate(); err != nil {
		rs.stop()
		return nil, err
	}
	return rs, nil
}

func (rs *replSet) startMember(m *member) error {
	if err := os.MkdirAll(m.dbpath, 0o700); err != nil {
		return err
	}
	// No cancellation: members are stopped by stop and kill, through their process group.
	m.cmd = exec.CommandContext(context.Background(), rs.bin,
		"--replSet", rs.name, "--port", strconv.Itoa(m.port), "--bind_ip", "127.0.0.1",
		"--dbpath", m.dbpath, "--logpath", filepath.Join(m.dbpath, "mongod.log"), "--logappend", "--nounixsocket",
		"--wiredTigerCacheSizeGB", "0.25", "--oplogSize", "64", "--setParameter", "enableTestCommands=1")
	m.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := m.cmd.Start(); err != nil {
		return fmt.Errorf("start mongod on %d: %w", m.port, err)
	}
	exited := make(chan struct{})
	m.exited = exited
	cmd := m.cmd
	go func() { m.waitErr = cmd.Wait(); close(exited) }()
	// Generous: on a heavily loaded host (load average above 50 on 16 CPUs) a mongod has
	// taken more than 30 s to start listening.
	deadline := time.Now().Add(memberStartTimeout)
	for time.Now().Before(deadline) {
		select {
		case <-exited:
			return fmt.Errorf("mongod on %d exited at start: %v (see %s/mongod.log)", m.port, m.waitErr, m.dbpath)
		default:
		}
		d := net.Dialer{Timeout: 200 * time.Millisecond}
		if c, err := d.DialContext(context.Background(), "tcp", m.addr()); err == nil {
			_ = c.Close()
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("mongod on %d did not listen within %s", m.port, memberStartTimeout)
}

// restart starts a stopped member again on its port and data directory.
func (rs *replSet) restart(m *member) error {
	if m.running() {
		return fmt.Errorf("mongod on %d is still running", m.port)
	}
	return rs.startMember(m)
}

// direct connects to one member only.
func direct(m *member) (*mongodriver.Client, error) {
	return mongodriver.Connect(options.Client().ApplyURI("mongodb://" + m.addr() + "/?directConnection=true&serverSelectionTimeoutMS=2000&appName=nwdaf-test-harness"))
}

// disconnect closes a test client; a failure only leaks a connection to a throw-away set.
func disconnect(c *mongodriver.Client) {
	if err := c.Disconnect(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "disconnect test client: %v\n", err)
	}
}

// adminCommand runs cmd on one member's admin database and decodes the reply into out
// unless out is nil.
func adminCommand(ctx context.Context, m *member, cmd bson.D, out any) error {
	c, err := direct(m)
	if err != nil {
		return err
	}
	defer disconnect(c)
	res := c.Database("admin").RunCommand(ctx, cmd)
	if out == nil {
		return res.Err()
	}
	return res.Decode(out)
}

func (rs *replSet) initiate() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	members := bson.A{}
	for i, m := range rs.members {
		doc := bson.D{{Key: fieldID, Value: i}, {Key: "host", Value: m.addr()}}
		switch {
		case m.arbiter:
			doc = append(doc, bson.E{Key: "arbiterOnly", Value: true})
		case i == 0 && rs.preferFirst:
			doc = append(doc, bson.E{Key: "priority", Value: 2})
		}
		members = append(members, doc)
	}
	cfg := bson.D{{Key: fieldID, Value: rs.name}, {Key: "members", Value: members}}
	if err := adminCommand(ctx, rs.members[0], bson.D{{Key: "replSetInitiate", Value: cfg}}, nil); err != nil {
		return fmt.Errorf("replSetInitiate: %w", err)
	}
	if err := rs.waitHealthy(ctx); err != nil {
		return err
	}
	p, err := rs.primary(ctx)
	if err != nil {
		return err
	}
	err = adminCommand(ctx, p, bson.D{
		{Key: "setDefaultRWConcern", Value: 1},
		{Key: "defaultWriteConcern", Value: bson.D{{Key: "w", Value: "majority"}}},
	}, nil)
	if err != nil {
		return fmt.Errorf("setDefaultRWConcern: %w", err)
	}
	return nil
}

// waitHealthy waits until every member is up, one data member is a writable primary
// (member 0 if preferFirst), every other data member is SECONDARY and the arbiter is
// ARBITER.
func (rs *replSet) waitHealthy(ctx context.Context) error {
	if err := waitFor(ctx, func() (bool, error) { return rs.healthy(ctx) }); err != nil {
		return fmt.Errorf("replica set not healthy: %w", err)
	}
	return nil
}

func (rs *replSet) healthy(ctx context.Context) (bool, error) {
	var st struct {
		Members []struct {
			StateStr string `bson:"stateStr"`
		} `bson:"members"`
	}
	if err := adminCommand(ctx, rs.members[0], bson.D{{Key: cmdReplSetGetStatus, Value: 1}}, &st); err != nil {
		return false, nil // not initialised or not up yet: keep waiting
	}
	if len(st.Members) != len(rs.members) {
		return false, nil
	}
	primary := -1
	for i, m := range st.Members {
		switch {
		case rs.members[i].arbiter:
			if m.StateStr != "ARBITER" {
				return false, nil
			}
		case m.StateStr == "PRIMARY":
			primary = i
		case m.StateStr != "SECONDARY":
			return false, nil
		}
	}
	if primary < 0 || rs.preferFirst && primary != 0 {
		return false, nil
	}
	// A new primary reports PRIMARY before it accepts writes (it first catches up and
	// drains); hello says when it does.
	return isWritablePrimary(ctx, rs.members[primary]), nil
}

func isWritablePrimary(ctx context.Context, m *member) bool {
	if !m.running() {
		return false
	}
	var hello struct {
		IsWritablePrimary bool `bson:"isWritablePrimary"`
	}
	err := adminCommand(ctx, m, bson.D{{Key: "hello", Value: 1}}, &hello)
	return err == nil && hello.IsWritablePrimary
}

// primary waits for a writable primary and returns it.
func (rs *replSet) primary(ctx context.Context) (*member, error) {
	var p *member
	err := waitFor(ctx, func() (bool, error) {
		for _, m := range rs.dataMembers(nil) {
			if isWritablePrimary(ctx, m) {
				p = m
				return true, nil
			}
		}
		return false, nil
	})
	return p, err
}

// dataMembers returns the data-bearing members other than not.
func (rs *replSet) dataMembers(not *member) []*member {
	var out []*member
	for _, m := range rs.members {
		if !m.arbiter && m != not {
			out = append(out, m)
		}
	}
	return out
}

// failPoint configures a server fail point on one member (enableTestCommands is set).
func failPoint(ctx context.Context, m *member, name string, mode any, data bson.D) error {
	cmd := bson.D{{Key: "configureFailPoint", Value: name}, {Key: "mode", Value: mode}}
	if data != nil {
		cmd = append(cmd, bson.E{Key: "data", Value: data})
	}
	return adminCommand(ctx, m, cmd, nil)
}

// failPointOff turns a fail point off and returns how often it was entered.
func failPointOff(ctx context.Context, m *member, name string) (int64, error) {
	var res struct {
		Count int64 `bson:"count"`
	}
	err := adminCommand(ctx, m, bson.D{{Key: "configureFailPoint", Value: name}, {Key: "mode", Value: "off"}}, &res)
	return res.Count, err
}

func waitFor(ctx context.Context, cond func() (bool, error)) error {
	for {
		ok, err := cond()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// uri is the connection string for the set (data members only).
func (rs *replSet) uri() string {
	var hosts []string
	for _, m := range rs.dataMembers(nil) {
		hosts = append(hosts, m.addr())
	}
	return "mongodb://" + strings.Join(hosts, ",") + "/?replicaSet=" + rs.name
}

// kill stops one member at once (SIGKILL to its process group).
func (rs *replSet) kill(m *member) {
	if !m.running() {
		return
	}
	if err := signal(m, syscall.SIGKILL); err != nil {
		fmt.Fprintf(os.Stderr, "kill mongod on %d: %v\n", m.port, err)
		return
	}
	<-m.exited
}

// signal sends sig to the member's process group. A group that has already exited is not
// an error.
func signal(m *member, sig syscall.Signal) error {
	if err := syscall.Kill(-m.cmd.Process.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// stopMembers terminates every running member (SIGTERM, then SIGKILL after 10 s).
func (rs *replSet) stopMembers() {
	for _, m := range rs.members {
		if !m.running() {
			continue
		}
		if err := signal(m, syscall.SIGTERM); err != nil {
			fmt.Fprintf(os.Stderr, "stop mongod on %d: %v\n", m.port, err)
		}
		select {
		case <-m.exited:
		case <-time.After(10 * time.Second):
			rs.kill(m)
		}
	}
}

// stop terminates every member and removes the data.
func (rs *replSet) stop() {
	rs.stopMembers()
	_ = os.RemoveAll(rs.dir)
}

// wipe replaces the set with an empty one on the same ports and name: every member is
// killed, its data removed, and the set started and initiated again. This is a MongoDB
// without persistence coming back without its data.
func (rs *replSet) wipe() error {
	for _, m := range rs.members {
		rs.kill(m)
	}
	for _, m := range rs.members {
		if err := os.RemoveAll(m.dbpath); err != nil {
			return err
		}
	}
	for _, m := range rs.members {
		if err := rs.startMember(m); err != nil {
			return err
		}
	}
	return rs.initiate()
}
