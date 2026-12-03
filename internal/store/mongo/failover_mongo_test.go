// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

// The store against real failures of a throw-away replica set in a PSA layout (primary,
// secondary, arbiter; election timeout 10 s; default write concern majority).
// Every scenario starts its own set on free 127.0.0.1 ports (replset_test.go). Nothing
// here uses test hooks: errors come from the server or from killed processes.
//
// The checks on a write follow the store's contract:
//   - success: the record is committed exactly once;
//   - ErrUnavailable: the write was not applied;
//   - ErrUnknownOutcome: either, and a repeat of the same call settles it.
//
// Latency is judged by latencyBound (bound_test.go); a call whose duration cannot be
// judged because of host stalls makes the scenario inconclusive, reported as a skip.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Names used throughout the MongoDB tests of this package.
const (
	opCreate, opUpdate, opGet            = "create", "update", "get"
	cmdInsert, cmdUpdate                 = "insert", "update"
	fpFailCommands, fpTimes, fpErrorCode = "failCommands", "times", "errorCode"
	fieldKey                             = "key"
	testProducerType, testProducer       = "AMF", "amf-1"
)

// requestBound is the bound for a call with the default request timeout (5 s).
var requestBound = latencyBound{Deadline: 5 * time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}

func failoverSet(t *testing.T, name string) *replSet {
	t.Helper()
	rs, err := startFailoverSet(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rs.stop)
	return rs
}

func rawOn(t *testing.T, uri string) *mongodriver.Client {
	t.Helper()
	c, err := mongodriver.Connect(options.Client().ApplyURI(uri + "&appName=nwdaf-test-check"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Disconnect(context.Background()); err != nil {
			t.Errorf("disconnect: %v", err)
		}
	})
	return c
}

func ctxFor(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// committed counts the subscription records matching filter in a majority read: what survives
// any failover.
func committed(t *testing.T, c *mongodriver.Client, db string, filter bson.D) int64 {
	t.Helper()
	col := c.Database(db).Collection(collSubscriptions, options.Collection().SetReadConcern(readconcern.Majority()))
	n, err := col.CountDocuments(ctxFor(t, 30*time.Second), filter)
	if err != nil {
		t.Fatalf("count %s: %v", collSubscriptions, err)
	}
	return n
}

// local counts the documents matching filter on one member, including writes that are
// not majority-committed.
func local(t *testing.T, m *member, db, coll string, filter bson.D) int64 {
	t.Helper()
	c, err := direct(m)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnect(c)
	col := c.Database(db).Collection(coll, options.Collection().SetReadConcern(readconcern.Local()))
	n, err := col.CountDocuments(ctxFor(t, 10*time.Second), filter)
	if err != nil {
		t.Fatalf("local count %s on %d: %v", coll, m.port, err)
	}
	return n
}

func byID(id string) bson.D { return bson.D{{Key: fieldID, Value: id}} }

func testSub(corrID string) store.Subscription {
	now := time.Now()
	return store.Subscription{
		CorrID: corrID, Key: "key-" + corrID, Kind: store.KindAMFEventExposure, ProducerNfType: testProducerType,
		State: store.StatePending, CreatedAt: now, UpdatedAt: now, RequestBody: []byte(`{"corr":"` + corrID + `"}`),
	}
}

// testNB builds a northbound subscription record, a second collection's write.
func testNB(id string) store.NBSubscription {
	now := time.Now()
	return store.NBSubscription{
		ID: id, NotificationURI: "https://consumer.example/notify", Body: []byte(`{"id":"` + id + `"}`),
		CreatedAt: now, UpdatedAt: now,
	}
}

type call struct {
	op, id string // create, update, get; corrId
	sub    store.Subscription
	err    error
	j      judgement
	at     time.Time
}

// tally counts the results of calls by error class and latency verdict.
type tally struct {
	mu                          sync.Mutex
	calls                       []call
	ok, unavailable, unknown    int
	unexpected                  []string
	overruns, inconclusiveCalls int
}

func (ty *tally) add(t *testing.T, c call) {
	t.Helper()
	ty.mu.Lock()
	defer ty.mu.Unlock()
	ty.calls = append(ty.calls, c)
	switch {
	case c.err == nil:
		ty.ok++
	case errors.Is(c.err, store.ErrUnknownOutcome):
		ty.unknown++
	case errors.Is(c.err, store.ErrUnavailable):
		ty.unavailable++
	default:
		ty.unexpected = append(ty.unexpected, fmt.Sprintf("%s %s: %v", c.op, c.id, c.err))
	}
	switch c.j.Verdict {
	case overrun:
		ty.overruns++
		t.Errorf("%s %s at %s: %s; returned %v", c.op, c.id, c.at.UTC().Format("15:04:05.000"), c.j, c.err)
	case inconclusive:
		ty.inconclusiveCalls++
		t.Logf("%s %s at %s: %s", c.op, c.id, c.at.UTC().Format("15:04:05.000"), c.j)
	}
}

func (ty *tally) String() string {
	return fmt.Sprintf("%d calls: %d ok, %d ErrUnavailable, %d ErrUnknownOutcome, %d unexpected; latency %d overruns, %d inconclusive",
		len(ty.calls), ty.ok, ty.unavailable, ty.unknown, len(ty.unexpected), ty.overruns, ty.inconclusiveCalls)
}

// finish fails on unexpected errors and reports an inconclusive latency check as a skip,
// once every other check has run.
func (ty *tally) finish(t *testing.T) {
	t.Helper()
	t.Log(ty)
	for _, u := range ty.unexpected {
		t.Errorf("unexpected error: %s", u)
	}
	if ty.inconclusiveCalls > 0 && !t.Failed() {
		t.Skipf("INCONCLUSIVE: correctness checks passed, but host stalls kept %d of %d calls from being judged for latency",
			ty.inconclusiveCalls, len(ty.calls))
	}
}

func createCall(s *Store, b latencyBound, in store.Subscription) call {
	c := call{op: opCreate, id: in.CorrID, sub: in, at: time.Now()}
	c.j, c.err = timeCall(b, 1, func(ctx context.Context) error {
		var e error
		c.sub, e = s.Subscriptions().Create(ctx, in)
		return e
	})
	if c.err != nil {
		c.sub = in
	}
	return c
}

func updateCall(s *Store, b latencyBound, next store.Subscription, transition string) call {
	c := call{op: opUpdate, id: next.CorrID, sub: next, at: time.Now()}
	c.j, c.err = timeCall(b, 1, func(ctx context.Context) error {
		_, e := s.Subscriptions().Update(ctx, next, transition)
		return e
	})
	return c
}

// barrier makes a majority write through cli. Once it is acknowledged, every write the
// current primary applied before it is majority-committed too (commit order follows the
// oplog), so the counts that follow see every acknowledged write that survived.
func barrier(t *testing.T, cli *mongodriver.Client, db string) {
	t.Helper()
	col := cli.Database(db).Collection("s7c_barrier", options.Collection().SetWriteConcern(writeconcern.Majority()))
	if _, err := col.InsertOne(ctxFor(t, 60*time.Second), bson.D{{Key: "at", Value: time.Now()}}); err != nil {
		t.Fatalf("majority barrier: %v", err)
	}
}

// verifyCalls checks every recorded call against the committed data of a settled set,
// then repeats each call that did not succeed and checks that the repeat settles it
// without a duplicate.
func verifyCalls(t *testing.T, s *Store, cli *mongodriver.Client, ty *tally) (unknownApplied, unknownNotApplied int) {
	t.Helper()
	db := s.opts.Database
	barrier(t, cli, db)
	for _, c := range ty.calls {
		filter := byID(c.id)
		n := committed(t, cli, db, filter)
		switch {
		case c.op == opUpdate:
			var got store.Subscription
			err := cli.Database(db).Collection(collSubscriptions).FindOne(ctxFor(t, 10*time.Second), filter).Decode(&got)
			applied := err == nil && got.Rev == c.sub.Rev+1
			switch {
			case err != nil:
				t.Errorf("update %s: record gone: %v", c.id, err)
			case c.err == nil && !applied:
				t.Errorf("update %s acknowledged but rev %d", c.id, got.Rev)
			case errors.Is(c.err, store.ErrUnknownOutcome) && applied:
				unknownApplied++
			case errors.Is(c.err, store.ErrUnknownOutcome):
				unknownNotApplied++
			case c.err != nil && applied:
				t.Errorf("update %s reported %v (not applied) but landed", c.id, c.err)
			}
		case c.err == nil && n != 1:
			t.Errorf("%s %s acknowledged but %d committed records", c.op, c.id, n)
		case errors.Is(c.err, store.ErrUnknownOutcome) && n == 1:
			unknownApplied++
		case errors.Is(c.err, store.ErrUnknownOutcome):
			unknownNotApplied++
		case c.err != nil && n != 0:
			t.Errorf("%s %s reported %v (not applied) but %d records committed", c.op, c.id, c.err, n)
		}
	}
	// Repeat every call that did not succeed: the repeat must succeed and leave one record.
	var repeated []call
	for _, c := range ty.calls {
		if c.err == nil {
			continue
		}
		ctx := ctxFor(t, 20*time.Second)
		var err error
		switch c.op {
		case opCreate:
			_, err = s.Subscriptions().Create(ctx, c.sub)
		case opUpdate:
			_, err = s.Subscriptions().Update(ctx, c.sub, "t-"+c.id)
		}
		if err != nil {
			t.Errorf("repeat %s %s: %v", c.op, c.id, err)
		}
		repeated = append(repeated, c)
	}
	barrier(t, cli, db)
	for _, c := range repeated {
		switch c.op {
		case opCreate:
			if n := committed(t, cli, db, bson.D{{Key: fieldKey, Value: c.sub.Key}}); n != 1 {
				t.Errorf("create %s: %d records with its key after the repeat", c.id, n)
			}
		}
	}
	return unknownApplied, unknownNotApplied
}

// writeStream runs writers until stop is closed: each creates a subscription and moves it to
// active.
func writeStream(t *testing.T, s *Store, ty *tally, writers int, stop <-chan struct{}) *sync.WaitGroup {
	t.Helper()
	var wg sync.WaitGroup
	for g := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("g%d-%d", g, i)
				c := createCall(s, requestBound, testSub(id))
				ty.add(t, c)
				if c.err == nil {
					next := c.sub
					next.State = store.StateActive
					ty.add(t, updateCall(s, requestBound, next, "t-"+id))
				}
			}
		}()
	}
	return &wg
}

// TestS7cStepDownDuringWrites (scenario 1): a planned step-down while four writers run.
// No acknowledged write is lost or duplicated, "not applied" is never wrong, every call
// is bounded, and writing continues on the new primary.
func TestS7cStepDownDuringWrites(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-stepdown")
	s := openOn(t, rs.uri(), nil)
	cli := rawOn(t, rs.uri())
	ctx := ctxFor(t, 5*time.Minute)

	var ty tally
	stop := make(chan struct{})
	wg := writeStream(t, s, &ty, 4, stop)
	time.Sleep(3 * time.Second)

	old, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stepAt := time.Now()
	err = adminCommand(ctx, old, bson.D{{Key: "replSetStepDown", Value: 30}, {Key: "secondaryCatchUpPeriodSecs", Value: 15}}, nil)
	t.Logf("replSetStepDown on %d: %v", old.port, err)
	var next *member
	if err := waitFor(ctx, func() (bool, error) {
		p := rs.dataMembers(old)[0]
		if isWritablePrimary(ctx, p) {
			next = p
			return true, nil
		}
		return false, nil
	}); err != nil {
		t.Fatalf("no new primary: %v", err)
	}
	electedAt := time.Now()
	t.Logf("step-down at %s; new primary %d writable %s later", stepAt.UTC().Format("15:04:05.000"), next.port, electedAt.Sub(stepAt).Round(time.Millisecond))
	time.Sleep(8 * time.Second)
	close(stop)
	wg.Wait()

	if err := rs.waitHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	var during, after int
	for _, c := range ty.calls {
		switch {
		case c.at.After(electedAt) && c.err == nil:
			after++
		case !c.at.Before(stepAt.Add(-requestBound.Deadline)) && c.at.Before(electedAt):
			during++
		}
	}
	t.Logf("%d calls overlapped the step-down, %d succeeded after the new primary was writable", during, after)
	if after == 0 {
		t.Error("no write succeeded on the new primary")
	}
	applied, notApplied := verifyCalls(t, s, cli, &ty)
	t.Logf("unknown outcomes: %d applied, %d not applied", applied, notApplied)
	ty.finish(t)
}

// TestS7cPrimaryKilled (scenario 2): the primary process is killed (SIGKILL). Calls stay
// bounded while there is no primary; after the election majority writes cannot be
// acknowledged with one data member; after the member
// returns, the same store object recovers and every outcome checks out.
func TestS7cPrimaryKilled(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-kill")
	s := openOn(t, rs.uri(), nil)
	cli := rawOn(t, rs.uri())
	ctx := ctxFor(t, 5*time.Minute)

	var ty tally
	for i := range 10 {
		c := createCall(s, requestBound, testSub(fmt.Sprintf("base-%d", i)))
		ty.add(t, c)
	}
	if ty.ok != 10 {
		t.Fatalf("baseline: %s", &ty)
	}

	old, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	survivor := rs.dataMembers(old)[0]
	rs.kill(old)
	killedAt := time.Now()

	// Until the survivor is elected, and then for a while with one data member.
	var electedAt time.Time
	for i := 0; time.Since(killedAt) < 40*time.Second; i++ {
		if electedAt.IsZero() && isWritablePrimary(ctx, survivor) {
			electedAt = time.Now()
		}
		id := fmt.Sprintf("out-%d", i)
		ty.add(t, createCall(s, requestBound, testSub(id)))
		gj, gerr := timeCall(requestBound, 1, func(ctx context.Context) error {
			_, e := s.Subscriptions().Get(ctx, "base-0")
			return e
		})
		ty.add(t, call{op: opGet, id: "base-0", err: gerr, j: gj, at: time.Now()})
	}
	if electedAt.IsZero() {
		t.Fatal("the survivor was not elected within 40 s")
	}
	t.Logf("survivor writable %s after the kill", electedAt.Sub(killedAt).Round(time.Millisecond))
	var majorityAfter, getAfter int
	for _, c := range ty.calls {
		if c.at.Before(electedAt) || c.err != nil {
			continue
		}
		switch c.op {
		case opCreate:
			majorityAfter++
		case opGet:
			getAfter++
		}
	}
	t.Logf("with one data member: %d majority creates, %d majority reads succeeded", majorityAfter, getAfter)
	if majorityAfter != 0 {
		t.Errorf("%d majority creates acknowledged with one data member", majorityAfter)
	}

	if err := rs.restart(old); err != nil {
		t.Fatal(err)
	}
	if err := rs.waitHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	c := createCall(s, requestBound, testSub("after-recovery"))
	if c.err != nil {
		t.Fatalf("create after recovery: %v", c.err)
	}
	ty.add(t, c)
	removeCalls(&ty, isGet)
	applied, notApplied := verifyCalls(t, s, cli, &ty)
	t.Logf("unknown outcomes: %d applied, %d not applied", applied, notApplied)
	ty.finish(t)
}

// removeCalls drops calls from a tally before verifyCalls: reads, which it does not
// check, and writes to records a scenario changed afterwards on purpose.
func removeCalls(ty *tally, drop func(call) bool) {
	kept := ty.calls[:0]
	for _, c := range ty.calls {
		if !drop(c) {
			kept = append(kept, c)
		}
	}
	ty.calls = kept
}

func isGet(c call) bool { return c.op == opGet }

// TestS7cSecondaryDown (scenario 3): with the secondary down the primary stays primary,
// majority writes are applied on it but cannot be acknowledged, so they fail within the
// deadline as unknown outcomes. When the secondary returns, the unknown writes commit and a
// repeat settles them.
func TestS7cSecondaryDown(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-secondary")
	s := openOn(t, rs.uri(), nil)
	cli := rawOn(t, rs.uri())
	ctx := ctxFor(t, 5*time.Minute)
	b := latencyBound{Deadline: 2 * time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}

	var ty tally
	base := createCall(s, b, testSub("base"))
	if base.err != nil {
		t.Fatal(base.err)
	}
	p, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sec := rs.dataMembers(p)[0]
	rs.kill(sec)

	c := createCall(s, b, testSub("while-down"))
	ty.add(t, c)
	if !errors.Is(c.err, store.ErrUnknownOutcome) {
		t.Errorf("majority create with the secondary down: %v, want ErrUnknownOutcome", c.err)
	}
	if n := committed(t, cli, s.opts.Database, byID("while-down")); n != 0 {
		t.Errorf("while-down: %d majority-committed records, want 0", n)
	}
	if n := local(t, p, s.opts.Database, collSubscriptions, byID("while-down")); n != 1 {
		t.Errorf("while-down: %d records on the primary, want 1 (applied, not acknowledged)", n)
	}
	next := base.sub
	next.State = store.StateActive
	u := updateCall(s, b, next, "t-base")
	ty.add(t, u)
	if !errors.Is(u.err, store.ErrUnknownOutcome) {
		t.Errorf("majority update with the secondary down: %v, want ErrUnknownOutcome", u.err)
	}

	gj, gerr := timeCall(b, 1, func(ctx context.Context) error {
		got, e := s.Subscriptions().Get(ctx, "base")
		if e == nil && got.Rev != 1 {
			e = fmt.Errorf("majority read returned rev %d, want the committed rev 1", got.Rev)
		}
		return e
	})
	checkBound(t, opGet, gj)
	if gerr != nil {
		t.Errorf("majority read with the secondary down: %v", gerr)
	}

	if err := rs.restart(sec); err != nil {
		t.Fatal(err)
	}
	if err := rs.waitHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	// The writes applied on the primary commit once the secondary has caught up.
	if err := waitFor(ctx, func() (bool, error) {
		return committed(t, cli, s.opts.Database, byID("while-down")) == 1, nil
	}); err != nil {
		t.Errorf("while-down did not commit after the secondary returned: %v", err)
	}
	applied, notApplied := verifyCalls(t, s, cli, &ty)
	t.Logf("unknown outcomes: %d applied, %d not applied", applied, notApplied)
	ty.finish(t)
}

// failCommand arms the server's failCommand fail point for the store's connections only
// (appName), on the primary.
func failCommand(t *testing.T, p *member, mode any, data bson.D) {
	t.Helper()
	data = append(data, bson.E{Key: "appName", Value: "nwdaf-s7c-fp"})
	if err := failPoint(ctxFor(t, 10*time.Second), p, "failCommand", mode, data); err != nil {
		t.Fatalf("failCommand: %v", err)
	}
}

func failCommandOff(t *testing.T, p *member) int64 {
	t.Helper()
	n, err := failPointOff(ctxFor(t, 10*time.Second), p, "failCommand")
	if err != nil {
		t.Fatalf("failCommand off: %v", err)
	}
	return n
}

// wceData makes the server run cmd and then answer with a write concern error of the
// given code: the write is applied, its acknowledgement is lost.
func wceData(cmd string, code int) bson.D {
	return bson.D{
		{Key: fpFailCommands, Value: bson.A{cmd}},
		{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: code}, {Key: "errmsg", Value: "S7c: acknowledgement lost"}}},
	}
}

// settle waits until the store reaches the primary again. After a state-change error
// (for example ShutdownInProgress) the driver marks the primary unknown and waits for its
// next heartbeat; without this, the next case would only measure that rediscovery.
func settle(t *testing.T, s *Store) time.Duration {
	t.Helper()
	start := time.Now()
	ctx := ctxFor(t, 60*time.Second)
	if err := waitFor(ctx, func() (bool, error) {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := s.Subscriptions().Get(c, "settle")
		return errors.Is(err, store.ErrNotFound), nil
	}); err != nil {
		t.Fatalf("store did not reach the primary again: %v", err)
	}
	return time.Since(start)
}

// TestS7cFailPointOutcomes (scenario 4): real unknown outcomes from the server's
// failCommand fail point, restricted to the store's connections.
//   - A write concern error is returned after the write was applied: the acknowledgement
//     is lost. The store must find the record and report success.
//   - closeConnection and errorCode fail the command before it runs: the store must not
//     report success, and may report "not applied" only because it is true.
func TestS7cFailPointOutcomes(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-failpoint")
	s := openOn(t, rs.uri()+"&appName=nwdaf-s7c-fp", nil)
	cli := rawOn(t, rs.uri())
	ctx := ctxFor(t, 10*time.Minute)
	p, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	db := s.opts.Database
	b := latencyBound{Deadline: 3 * time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}
	var ty tally
	const writeConcernTimeout, shutdownInProgress = 64, 91

	t.Run("create applied, acknowledgement lost twice", func(t *testing.T) {
		failCommand(t, p, bson.D{{Key: fpTimes, Value: 2}}, wceData(cmdInsert, writeConcernTimeout))
		c := createCall(s, b, testSub("fp-create"))
		entered := failCommandOff(t, p)
		ty.add(t, c)
		t.Logf("fail point count %d; Create: rev %d, %v", entered, c.sub.Rev, c.err)
		if c.err != nil || c.sub.Rev != 1 {
			t.Errorf("Create: rev %d, %v; want success", c.sub.Rev, c.err)
		}
		barrier(t, cli, db)
		if n := committed(t, cli, db, byID("fp-create")); n != 1 {
			t.Errorf("%d records, want 1", n)
		}
	})
	t.Run("update applied, acknowledgement lost twice", func(t *testing.T) {
		cur, err := s.Subscriptions().Get(ctx, "fp-create")
		if err != nil {
			t.Fatal(err)
		}
		cur.State = store.StateActive
		failCommand(t, p, bson.D{{Key: fpTimes, Value: 2}}, wceData(cmdUpdate, writeConcernTimeout))
		u := updateCall(s, b, cur, "t-fp")
		entered := failCommandOff(t, p)
		ty.add(t, u)
		got, gerr := s.Subscriptions().Get(ctx, "fp-create")
		t.Logf("fail point count %d; Update: %v", entered, u.err)
		if u.err != nil || gerr != nil || got.Rev != 2 || got.LastTransitionID != "t-fp" {
			t.Errorf("Update: %v; stored rev %d transition %q (%v); want success, rev 2", u.err, got.Rev, got.LastTransitionID, gerr)
		}
	})
	t.Run("delete applied, acknowledgement lost twice", func(t *testing.T) {
		failCommand(t, p, bson.D{{Key: fpTimes, Value: 2}}, wceData("delete", writeConcernTimeout))
		dj, derr := timeCall(b, 1, func(ctx context.Context) error { return s.Subscriptions().Delete(ctx, "fp-create", 2) })
		entered := failCommandOff(t, p)
		ty.add(t, call{op: "delete", id: "fp-create", err: derr, j: dj, at: time.Now()})
		t.Logf("fail point count %d; Delete: %v", entered, derr)
		if derr != nil {
			t.Errorf("Delete: %v; want success", derr)
		}
		barrier(t, cli, db)
		if n := committed(t, cli, db, byID("fp-create")); n != 0 {
			t.Errorf("%d records after Delete", n)
		}
	})
	t.Run("create applied, then ShutdownInProgress", func(t *testing.T) {
		// A state-change code makes the driver drop its connections and wait for the
		// next heartbeat to find the primary again, so this case gets a longer deadline.
		long := latencyBound{Deadline: 20 * time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}
		failCommand(t, p, bson.D{{Key: fpTimes, Value: 1}}, wceData(cmdInsert, shutdownInProgress))
		c := createCall(s, long, testSub("fp-shutdown"))
		entered := failCommandOff(t, p)
		ty.add(t, c)
		t.Logf("fail point count %d; Create returned after %s: %v", entered, c.j.Elapsed.Round(time.Millisecond), c.err)
		if c.err != nil && !errors.Is(c.err, store.ErrUnknownOutcome) {
			t.Errorf("Create: %v; the write was applied, so only success or ErrUnknownOutcome is right", c.err)
		}
		barrier(t, cli, db)
		if n := committed(t, cli, db, byID("fp-shutdown")); n != 1 {
			t.Errorf("%d records, want 1", n)
		}
		t.Logf("store reached the primary again after %s", settle(t, s).Round(time.Millisecond))
	})
	notApplied := []struct {
		name string
		data bson.D
	}{
		{"connection closed before the command ran", bson.D{{Key: "closeConnection", Value: true}}},
		{"ShutdownInProgress before the command ran", bson.D{{Key: fpErrorCode, Value: shutdownInProgress}}},
		{"InterruptedDueToReplStateChange before the command ran", bson.D{{Key: fpErrorCode, Value: 11602}}},
		{"NotWritablePrimary before the command ran", bson.D{{Key: fpErrorCode, Value: 10107}}},
	}
	for i, tc := range notApplied {
		t.Run(tc.name, func(t *testing.T) {
			id := fmt.Sprintf("fp-not-applied-%d", i)
			failCommand(t, p, "alwaysOn", append(bson.D{{Key: fpFailCommands, Value: bson.A{cmdInsert}}}, tc.data...))
			c := createCall(s, b, testSub(id))
			entered := failCommandOff(t, p)
			ty.add(t, c)
			t.Logf("fail point count %d; Create: %v", entered, c.err)
			if c.err == nil {
				t.Error("Create reported success for a command that never ran")
			}
			if n := local(t, p, db, collSubscriptions, byID(id)); n != 0 {
				t.Errorf("%d records on the primary, want 0 (the command never ran)", n)
			}
			t.Logf("store reached the primary again after %s", settle(t, s).Round(time.Millisecond))
		})
	}
	// fp-create was updated and deleted on purpose; its subtests checked each step.
	removeCalls(&ty, func(c call) bool { return isGet(c) || c.id == "fp-create" })
	applied, notAppliedN := verifyCalls(t, s, cli, &ty)
	t.Logf("unknown outcomes: %d applied, %d not applied", applied, notAppliedN)
	ty.finish(t)
}

// pause stops a member's processes (SIGSTOP), as a mongod stalls on a loaded host, and
// returns the function that resumes them; the test's cleanup resumes them in any case.
func pause(t *testing.T, m *member) (resume func()) {
	t.Helper()
	if err := signal(m, syscall.SIGSTOP); err != nil {
		t.Fatalf("SIGSTOP mongod on %d: %v", m.port, err)
	}
	var once sync.Once
	resume = func() {
		once.Do(func() {
			if err := signal(m, syscall.SIGCONT); err != nil {
				t.Errorf("SIGCONT mongod on %d: %v", m.port, err)
			}
		})
	}
	t.Cleanup(resume)
	return resume
}

// within polls check until it is true or d has passed, and returns how long it took, or
// -1 if it never became true.
func within(d time.Duration, check func() bool) time.Duration {
	start := time.Now()
	for time.Since(start) < d {
		if check() {
			return time.Since(start)
		}
		time.Sleep(100 * time.Millisecond)
	}
	return -1
}

// TestS7cWriteCompletesAfterDeadline (scenario 5): writes that the server completes after
// the client's deadline. The store must report them as unknown outcomes (never "not
// applied"), and a repeat must settle them.
//   - Stalled secondary: the primary applies the write at once, but it can only commit
//     (become majority-visible) when the secondary resumes, after the deadline.
//   - Stalled primary with the request queued, and a request held by blockConnection:
//     whether the server still runs the write after the client left is recorded; either
//     way the store's answer must be consistent with what landed.
func TestS7cWriteCompletesAfterDeadline(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-late")
	s := openOn(t, rs.uri()+"&appName=nwdaf-s7c-fp", nil)
	cli := rawOn(t, rs.uri())
	ctx := ctxFor(t, 10*time.Minute)
	p, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sec := rs.dataMembers(p)[0]
	db := s.opts.Database
	b := latencyBound{Deadline: time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}
	var ty tally
	isCommitted := func(id string) func() bool {
		return func() bool { return committed(t, cli, db, byID(id)) == 1 }
	}

	t.Run("secondary stalled: create commits after the deadline", func(t *testing.T) {
		resume := pause(t, sec)
		c := createCall(s, b, testSub("late-create"))
		ty.add(t, c)
		onPrimary := local(t, p, db, collSubscriptions, byID("late-create"))
		before := committed(t, cli, db, byID("late-create"))
		time.Sleep(2 * time.Second)
		resume()
		after := within(15*time.Second, isCommitted("late-create"))
		t.Logf("Create returned after %s: %v; on the primary %d, committed %d at the return; committed %s after the secondary resumed",
			c.j.Elapsed.Round(time.Millisecond), c.err, onPrimary, before, after.Round(time.Millisecond))
		if !errors.Is(c.err, store.ErrUnknownOutcome) {
			t.Errorf("Create: %v, want ErrUnknownOutcome (applied on the primary, not yet committed)", c.err)
		}
		if onPrimary != 1 || before != 0 || after < 0 {
			t.Errorf("not reproduced: on the primary %d, committed before %d, committed later %t", onPrimary, before, after >= 0)
		}
	})
	t.Run("secondary stalled: update commits after the deadline", func(t *testing.T) {
		cur, err := s.Subscriptions().Get(ctx, "late-create")
		if err != nil {
			t.Fatal(err)
		}
		next := cur
		next.State = store.StateActive
		resume := pause(t, sec)
		u := updateCall(s, b, next, "t-late-create")
		ty.add(t, u)
		time.Sleep(2 * time.Second)
		resume()
		after := within(15*time.Second, func() bool {
			got, err := s.Subscriptions().Get(context.Background(), "late-create")
			return err == nil && got.Rev == 2
		})
		t.Logf("Update returned after %s: %v; rev 2 committed %s after the secondary resumed",
			u.j.Elapsed.Round(time.Millisecond), u.err, after.Round(time.Millisecond))
		if !errors.Is(u.err, store.ErrUnknownOutcome) || after < 0 {
			t.Errorf("Update: %v, committed later %t; want ErrUnknownOutcome and a later commit", u.err, after >= 0)
		}
		// The caller repeats the same transition: recognised. A different transition
		// on the old revision conflicts.
		if _, err := s.Subscriptions().Update(ctx, next, "t-late-create"); err != nil {
			t.Errorf("repeat of the late transition: %v", err)
		}
		if _, err := s.Subscriptions().Update(ctx, next, "t-other"); !errors.Is(err, store.ErrConflict) {
			t.Errorf("a different transition on the old revision: %v, want ErrConflict", err)
		}
	})
	t.Run("primary stalled with the request queued", func(t *testing.T) {
		resume := pause(t, p)
		c := createCall(s, b, testSub("queued"))
		ty.add(t, c)
		time.Sleep(2 * time.Second)
		resume()
		after := within(15*time.Second, isCommitted("queued"))
		t.Logf("Create returned after %s: %v; the request ran after the primary resumed: %t",
			c.j.Elapsed.Round(time.Millisecond), c.err, after >= 0)
		if after >= 0 && c.err != nil && !errors.Is(c.err, store.ErrUnknownOutcome) {
			t.Errorf("Create: %v, but the write landed later", c.err)
		}
		t.Logf("store reached the primary again after %s", settle(t, s).Round(time.Millisecond))
	})
	t.Run("request held by blockConnection", func(t *testing.T) {
		failCommand(t, p, bson.D{{Key: fpTimes, Value: 1}}, bson.D{
			{Key: fpFailCommands, Value: bson.A{cmdInsert}},
			{Key: "blockConnection", Value: true},
			{Key: "blockTimeMS", Value: 3000},
		})
		c := createCall(s, b, testSub("held"))
		ty.add(t, c)
		after := within(10*time.Second, isCommitted("held"))
		entered := failCommandOff(t, p)
		t.Logf("Create returned after %s: %v; fail point count %d; the held insert ran after the client left: %t",
			c.j.Elapsed.Round(time.Millisecond), c.err, entered, after >= 0)
		if after >= 0 && c.err != nil && !errors.Is(c.err, store.ErrUnknownOutcome) {
			t.Errorf("Create: %v, but the write landed later", c.err)
		}
	})
	// late-create was checked and then updated on purpose above, so a repeat of its
	// Create rightly reports ErrExists.
	removeCalls(&ty, func(c call) bool { return c.id == "late-create" })
	applied, notApplied := verifyCalls(t, s, cli, &ty)
	t.Logf("unknown outcomes: %d applied, %d not applied", applied, notApplied)
	ty.finish(t)
}

// initMeta calls Meta.Init until it succeeds or budget has passed, and returns the result
// and the last error.
func initMeta(t *testing.T, st *Store, epoch string, budget time.Duration) (m store.Meta, created bool, last error) {
	t.Helper()
	ctx := ctxFor(t, budget)
	ok := waitFor(ctx, func() (bool, error) {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		m, created, last = st.Meta().Init(c, store.Meta{SchemaVersion: store.SchemaVersion, Epoch: epoch, CreatedAt: time.Now()})
		return last == nil, nil
	}) == nil
	if ok {
		last = nil
	}
	return m, created, last
}

func keyUniquePresent(t *testing.T, cli *mongodriver.Client, db string) bool {
	t.Helper()
	specs, err := cli.Database(db).Collection(collSubscriptions).Indexes().ListSpecifications(ctxFor(t, 10*time.Second))
	if err != nil {
		return false // no collection yet
	}
	for _, spec := range specs {
		if spec.Name == "key_unique" {
			return true
		}
	}
	return false
}

// TestS7cEmptyStoreReset (scenario 6): the set comes back empty on the same ports (a
// MongoDB without persistence), here with the same election term as before.
//   - First reset: the running store recovers without a restart, and a new epoch shows
//     the reset; a restarted store sees the post-reset epoch, not a second reset.
//   - Second reset, with no new store opened: the unique key must hold right away.
func TestS7cEmptyStoreReset(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-reset")
	s := openOn(t, rs.uri(), nil)
	cli := rawOn(t, rs.uri())
	db := s.opts.Database

	if m, created, err := initMeta(t, s, "e1", time.Minute); err != nil || !created || m.Epoch != "e1" {
		t.Fatalf("first Init: %+v created=%t %v", m, created, err)
	}
	if c := createCall(s, requestBound, testSub("before-reset")); c.err != nil {
		t.Fatal(c.err)
	}
	if m, created, err := initMeta(t, s, "e1-again", time.Minute); err != nil || created || m.Epoch != "e1" {
		t.Errorf("Init without a reset: %+v created=%t %v; want epoch e1, not created", m, created, err)
	}
	t.Run("restart without reset", func(t *testing.T) {
		s2 := openOn(t, rs.uri(), func(o *Options) { o.Database = db })
		if m, created, err := initMeta(t, s2, "e-restart", time.Minute); err != nil || created || m.Epoch != "e1" {
			t.Errorf("Init after a restart: %+v created=%t %v; want epoch e1, not created", m, created, err)
		}
	})

	if err := rs.wipe(); err != nil {
		t.Fatal(err)
	}
	wipedAt := time.Now()
	t.Run("running store detects the reset", func(t *testing.T) {
		m, created, err := initMeta(t, s, "e2", 2*time.Minute)
		t.Logf("Init succeeded %s after the set was back (last error %v)", time.Since(wipedAt).Round(time.Millisecond), err)
		if err != nil || !created || m.Epoch != "e2" {
			t.Fatalf("Init after the reset: %+v created=%t %v; want a new epoch", m, created, err)
		}
		if _, err := s.Subscriptions().Get(ctxFor(t, 10*time.Second), "before-reset"); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Get of a record from before the reset: %v, want ErrNotFound", err)
		}
	})
	t.Run("restart against the empty store", func(t *testing.T) {
		s3 := openOn(t, rs.uri(), func(o *Options) { o.Database = db })
		if m, created, err := initMeta(t, s3, "e3", time.Minute); err != nil || created || m.Epoch != "e2" {
			t.Errorf("Init after restarting: %+v created=%t %v; want the post-reset epoch e2", m, created, err)
		}
	})

	// A second reset, with no store opened afterwards: only the running store's own
	// index check (every IndexCheckInterval, 5 min by default) restores the indexes.
	if err := rs.wipe(); err != nil {
		t.Fatal(err)
	}
	wipedAt = time.Now()
	if _, _, err := initMeta(t, s, "e4", 2*time.Minute); err != nil {
		t.Fatalf("Init after the second reset: %v", err)
	}
	t.Run("unique key right after the reset", func(t *testing.T) {
		present := keyUniquePresent(t, cli, db)
		a, b := testSub("after-a"), testSub("after-b")
		b.Key = a.Key
		_, errA := s.Subscriptions().Create(ctxFor(t, 10*time.Second), a)
		_, errB := s.Subscriptions().Create(ctxFor(t, 10*time.Second), b)
		t.Logf("%s after the reset: key_unique present %t; same key twice: %v / %v",
			time.Since(wipedAt).Round(time.Millisecond), present, errA, errB)
		if errA != nil || !errors.Is(errB, store.ErrExists) {
			t.Errorf("the unique key is not enforced after the reset: second Create %v, want ErrExists", errB)
		}
	})
}

// TestS7cEmptyStoreResetAfterElections (scenario 6, high term): the same reset after the
// set has had elections. A long-running set has had many, so its term is high, while a set
// that comes back empty starts again at term 1.
func TestS7cEmptyStoreResetAfterElections(t *testing.T) {
	rs := failoverSet(t, "rs-s7c-reset-term")
	s := openOn(t, rs.uri(), nil)
	ctx := ctxFor(t, 10*time.Minute)
	db := s.opts.Database
	if _, _, err := initMeta(t, s, "e1", time.Minute); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		for _, m := range rs.dataMembers(nil) {
			if !isWritablePrimary(ctx, m) {
				stepUp(t, ctx, m)
				break
			}
		}
	}
	p, err := rs.primary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before := currentTerm(t, ctx, p)
	// The store has seen the higher term before the set is wiped.
	t.Logf("store on the term-%d primary after %s", before, settle(t, s).Round(time.Millisecond))
	if err = rs.wipe(); err != nil {
		t.Fatal(err)
	}
	if p, err = rs.primary(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("term before the wipe %d, after %d", before, currentTerm(t, ctx, p))

	t.Run("running store recovers", func(t *testing.T) {
		m, created, err := initMeta(t, s, "e2", 2*time.Minute)
		t.Logf("Init: %+v created=%t; last error: %v", m, created, err)
		if err != nil || !created || m.Epoch != "e2" {
			t.Errorf("the running store did not recover within 2 min of the reset")
		}
	})
	t.Run("restarted store recovers", func(t *testing.T) {
		s2 := openOn(t, rs.uri(), func(o *Options) { o.Database = db })
		m, created, err := initMeta(t, s2, "e3", time.Minute)
		t.Logf("Init: %+v created=%t; last error: %v", m, created, err)
		if err != nil || m.Epoch == "e1" {
			t.Errorf("a new store did not recover: %v", err)
		}
	})
}

// stepUp makes m primary through an election, which raises the term.
// A forced election can lose (the other member may not grant its vote yet, for example
// while it catches up on a loaded host), so a failed election is retried within ctx.
func stepUp(t *testing.T, ctx context.Context, m *member) {
	t.Helper()
	var last error
	if err := waitFor(ctx, func() (bool, error) {
		last = adminCommand(ctx, m, bson.D{{Key: "replSetStepUp", Value: 1}}, nil)
		return last == nil || isWritablePrimary(ctx, m), nil
	}); err != nil {
		t.Fatalf("replSetStepUp on %d: %v (last attempt: %v)", m.port, err, last)
	}
	if err := waitFor(ctx, func() (bool, error) { return isWritablePrimary(ctx, m), nil }); err != nil {
		t.Fatalf("%d not primary after replSetStepUp: %v", m.port, err)
	}
}

func currentTerm(t *testing.T, ctx context.Context, m *member) int64 {
	t.Helper()
	var st struct {
		Term int64 `bson:"term"`
	}
	if err := adminCommand(ctx, m, bson.D{{Key: cmdReplSetGetStatus, Value: 1}}, &st); err != nil {
		t.Fatal(err)
	}
	return st.Term
}
