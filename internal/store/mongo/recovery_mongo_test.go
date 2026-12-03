// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

// Tests of store recovery: the client is replaced after RecoverAfter without a usable
// primary, and the unique key is confirmed by Create (duplicates reported, never removed).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// dupKey is the subscription key the duplicate tests write twice behind the store's back.
const dupKey = "dup-key"

// fastRecovery shortens the manager's timers for tests.
func fastRecovery(o *Options) {
	o.ProbeInterval = 300 * time.Millisecond
	o.RecoverAfter = 3 * time.Second
	o.ConnectRetryMin = 200 * time.Millisecond
	o.ConnectRetryMax = time.Second
}

// raiseTerm runs two elections, so that a set that comes back empty has a lower term.
func raiseTerm(t *testing.T, ctx context.Context, rs *replSet) int64 {
	t.Helper()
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
	return currentTerm(t, ctx, p)
}

// checkClients fails if more than one client was ever open at once, or if the open count
// is not want.
func checkClients(t *testing.T, s *Store, want int64) {
	t.Helper()
	if m := s.maxOpenClients.Load(); m > 1 {
		t.Errorf("%d clients were open at the same time", m)
	}
	if n := s.openClients.Load(); n != want {
		t.Errorf("%d clients open, want %d", n, want)
	}
}

// TestRecoveryAfterRepeatedResets: the set comes back empty at a lower term twice
// in a row; the running store replaces its client each time and recovers, one client at
// a time, and the unique key holds after each recovery.
func TestRecoveryAfterRepeatedResets(t *testing.T) {
	rs := failoverSet(t, "rs-fix-repeat")
	s := openOn(t, rs.uri(), fastRecovery)
	ctx := ctxFor(t, 10*time.Minute)
	for cycle := 1; cycle <= 2; cycle++ {
		before := raiseTerm(t, ctx, rs)
		settle(t, s)
		if err := rs.wipe(); err != nil {
			t.Fatal(err)
		}
		wipedAt := time.Now()
		epoch := fmt.Sprintf("cycle-%d", cycle)
		m, created, err := initMeta(t, s, epoch, 90*time.Second)
		t.Logf("cycle %d: term %d before the wipe; recovered after %s; replacements %d; last error %v",
			cycle, before, time.Since(wipedAt).Round(time.Millisecond), s.replacements.Load(), err)
		if err != nil || !created || m.Epoch != epoch {
			t.Fatalf("cycle %d: no recovery: %+v created=%t %v", cycle, m, created, err)
		}
		a, b := testSub(fmt.Sprintf("c%d-a", cycle)), testSub(fmt.Sprintf("c%d-b", cycle))
		b.Key = a.Key
		if _, err := s.Subscriptions().Create(ctxFor(t, 10*time.Second), a); err != nil {
			t.Fatalf("cycle %d: Create after recovery: %v", cycle, err)
		}
		if _, err := s.Subscriptions().Create(ctxFor(t, 10*time.Second), b); !errors.Is(err, store.ErrExists) {
			t.Errorf("cycle %d: second Create with the same key: %v, want ErrExists", cycle, err)
		}
	}
	if r := s.replacements.Load(); r < 2 {
		t.Errorf("%d client replacements, want at least 2", r)
	}
	checkClients(t, s, 1)
}

// TestRecoveryOutageAndTimer: with every member down the store replaces its client
// once RecoverAfter has passed, keeps trying to connect with back-off and answers every
// call within its deadline; when the members return it recovers, and while the primary
// is usable it never replaces the client again.
func TestRecoveryOutageAndTimer(t *testing.T) {
	rs := failoverSet(t, "rs-fix-outage")
	s := openOn(t, rs.uri(), fastRecovery)
	ctx := ctxFor(t, 10*time.Minute)
	if c := createCall(s, requestBound, testSub("before")); c.err != nil {
		t.Fatal(c.err)
	}
	for _, m := range rs.members {
		rs.kill(m)
	}
	b := latencyBound{Deadline: 2 * time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}
	var ty tally
	start := time.Now()
	for i := 0; time.Since(start) < 15*time.Second; i++ {
		ty.add(t, createCall(s, b, testSub(fmt.Sprintf("down-%d", i))))
		gj, gerr := timeCall(b, 1, func(ctx context.Context) error {
			_, e := s.Subscriptions().Get(ctx, "before")
			return e
		})
		ty.add(t, call{op: opGet, id: "before", err: gerr, j: gj, at: time.Now()})
	}
	_, last := s.Status()
	t.Logf("during the outage: %s; replacements %d; ready %t; last error %v", &ty, s.replacements.Load(), s.Ready(), last)
	if ty.ok != 0 {
		t.Errorf("%d calls succeeded with every member down", ty.ok)
	}
	if s.replacements.Load() != 1 {
		t.Errorf("%d replacements during one outage, want 1 (later attempts are connection retries)", s.replacements.Load())
	}
	checkClients(t, s, 0)

	for _, m := range rs.members {
		if err := rs.restart(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := rs.waitHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	waitReady(t, s, 60*time.Second)
	if _, err := s.Subscriptions().Get(ctxFor(t, 10*time.Second), "before"); err != nil {
		t.Errorf("Get after recovery: %v", err)
	}
	// The outage timer is reset by successful probes: no replacement while healthy.
	r := s.replacements.Load()
	time.Sleep(3 * s.opts.RecoverAfter)
	if got := s.replacements.Load(); got != r {
		t.Errorf("%d replacements while the primary was usable", got-r)
	}
	checkClients(t, s, 1)
	removeCalls(&ty, isGet)
	ty.finish(t)
}

// TestRecoveryConcurrentCalls: calls from many goroutines while the client is
// replaced. No call uses a closed client, every error is a store error, only one client
// is ever open, and all goroutines succeed again afterwards.
func TestRecoveryConcurrentCalls(t *testing.T) {
	rs := failoverSet(t, "rs-fix-concurrent")
	s := openOn(t, rs.uri(), fastRecovery)
	ctx := ctxFor(t, 10*time.Minute)
	raiseTerm(t, ctx, rs)
	settle(t, s)

	var (
		stop        atomic.Bool
		wg          sync.WaitGroup
		mu          sync.Mutex
		bad         []string
		okAfter     atomic.Int64
		expired     atomic.Int64
		recoveredAt atomic.Int64
	)
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				var err error
				switch i % 3 {
				case 0:
					_, err = s.Subscriptions().Get(cctx, "x")
					if errors.Is(err, store.ErrNotFound) {
						err = nil
					}
				case 1:
					_, err = s.Subscriptions().Create(cctx, testSub(fmt.Sprintf("w%d-%d", g, i)))
				default:
					_, err = s.NBSubscriptions().Create(cctx, testNB(fmt.Sprintf("w%d-%d", g, i)))
				}
				ended := cctx.Err()
				cancel()
				switch {
				case ended != nil && errors.Is(err, ended) && !errors.Is(err, store.ErrUnavailable) && !errors.Is(err, store.ErrUnknownOutcome):
					// The caller's own context ended before the call started (host
					// stalls); the contract returns the context's error (storetest
					// CancelledContext).
					expired.Add(1)
				case err == nil:
					if r := recoveredAt.Load(); r != 0 && time.Now().UnixNano() > r {
						okAfter.Add(1)
					}
				case errors.Is(err, mongodriver.ErrClientDisconnected):
					mu.Lock()
					bad = append(bad, "use of a closed client: "+err.Error())
					mu.Unlock()
				case !errors.Is(err, store.ErrUnavailable) && !errors.Is(err, store.ErrUnknownOutcome):
					mu.Lock()
					bad = append(bad, err.Error())
					mu.Unlock()
				}
			}
		}()
	}
	if err := rs.wipe(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := initMeta(t, s, "after", 90*time.Second); err != nil {
		t.Fatalf("no recovery: %v", err)
	}
	recoveredAt.Store(time.Now().UnixNano())
	time.Sleep(3 * time.Second)
	stop.Store(true)
	wg.Wait()
	t.Logf("replacements %d; successful calls after the recovery %d; calls whose context had ended %d; bad errors %d",
		s.replacements.Load(), okAfter.Load(), expired.Load(), len(bad))
	for i, b := range bad {
		if i < 10 {
			t.Errorf("unexpected error: %.300s", b)
		}
	}
	if s.replacements.Load() < 1 {
		t.Error("the client was not replaced")
	}
	if okAfter.Load() == 0 {
		t.Error("no call succeeded after the recovery")
	}
	checkClients(t, s, 1)
}

// TestRecoveryCloseDuringOutage: Close during an outage, with a call in flight,
// returns within its bound, ends the call, and leaves no client open.
func TestRecoveryCloseDuringOutage(t *testing.T) {
	rs := failoverSet(t, "rs-fix-close")
	s := openOn(t, rs.uri(), fastRecovery)
	for _, m := range rs.dataMembers(nil) {
		rs.kill(m)
	}
	inFlight := make(chan error, 1)
	go func() {
		_, err := s.Subscriptions().Get(ctxFor(t, time.Minute), "x")
		inFlight <- err
	}()
	time.Sleep(time.Second)
	j, err := timeCall(latencyBound{Deadline: DefaultShutdownTimeout, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}, 1,
		func(context.Context) error { return s.Close(context.Background()) })
	t.Logf("Close: %v", err)
	unsure := checkBound(t, "close", j)
	select {
	case err := <-inFlight:
		if !errors.Is(err, store.ErrUnavailable) && !errors.Is(err, store.ErrUnknownOutcome) {
			t.Errorf("call in flight at Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a call in flight did not end within 5 s of Close")
	}
	if _, err := s.Subscriptions().Get(context.Background(), "x"); !errors.Is(err, store.ErrUnavailable) {
		t.Errorf("Get after Close: %v, want ErrUnavailable", err)
	}
	// A connection attempt under way finishes its 2 s ping first.
	if within(5*time.Second, func() bool { return s.openClients.Load() == 0 }) < 0 {
		t.Errorf("%d clients still open 5 s after Close", s.openClients.Load())
	}
	if unsure && !t.Failed() {
		t.Skip("INCONCLUSIVE: host stalls kept Close from being judged for latency")
	}
}

// TestUniqueKeyHoldsAfterReset: right after a reset, concurrent Creates with the
// same key store exactly one subscription per key; the others are refused or wait for
// the index. Two resets: the set coming back empty, and the database dropped under a
// running set (no reconnect at all).
func TestUniqueKeyHoldsAfterReset(t *testing.T) {
	rs := failoverSet(t, "rs-fix-unique")
	s := openOn(t, rs.uri(), nil) // default index check interval: Create must not depend on it
	cli := rawOn(t, rs.uri())
	db := s.opts.Database
	resets := []struct {
		name  string
		reset func() error
	}{
		{"set back empty", rs.wipe},
		{"database dropped", func() error { return cli.Database(db).Drop(ctxFor(t, 30*time.Second)) }},
	}
	for r, rc := range resets {
		t.Run(rc.name, func(t *testing.T) {
			if _, _, err := initMeta(t, s, fmt.Sprintf("before-%d", r), time.Minute); err != nil {
				t.Fatal(err)
			}
			if err := rc.reset(); err != nil {
				t.Fatal(err)
			}
			// While the store reconnects (or replaces its client), Create is refused
			// as not ready; the race to test starts once it accepts calls again.
			waitReady(t, s, 2*time.Minute)
			present := keyUniquePresent(t, cli, db)
			const keys, perKey = 2, 10
			results := make([][]error, keys)
			var wg sync.WaitGroup
			for k := range keys {
				results[k] = make([]error, perKey)
				for i := range perKey {
					wg.Add(1)
					go func() {
						defer wg.Done()
						in := testSub(fmt.Sprintf("r%d-k%d-%d", r, k, i))
						in.Key = fmt.Sprintf("r%d-key-%d", r, k)
						_, results[k][i] = s.Subscriptions().Create(ctxFor(t, 20*time.Second), in)
					}()
				}
			}
			wg.Wait()
			t.Logf("key_unique present right after the reset: %t", present)
			for k := range keys {
				var ok, exists, other int
				for _, err := range results[k] {
					switch {
					case err == nil:
						ok++
					case errors.Is(err, store.ErrExists):
						exists++
					default:
						other++
						t.Logf("key %d: %v", k, err)
					}
				}
				n := committed(t, cli, db, bson.D{{Key: fieldKey, Value: fmt.Sprintf("r%d-key-%d", r, k)}})
				t.Logf("key %d: %d created, %d ErrExists, %d other; %d records", k, ok, exists, other, n)
				if ok != 1 || n != 1 {
					t.Errorf("key %d: %d Creates succeeded and %d records stored, want 1 and 1", k, ok, n)
				}
			}
			if !keyUniquePresent(t, cli, db) {
				t.Error("key_unique missing after the Creates")
			}
		})
	}
}

// TestDuplicatesBlockUniqueIndex: records with the same key, written behind the
// store's back while the index was missing, keep the index from being built. The store
// reports the keys, refuses Create, changes no data, keeps serving other calls, and
// recovers once the duplicates are removed by hand.
func TestDuplicatesBlockUniqueIndex(t *testing.T) {
	s := open(t, func(o *Options) { o.IndexCheckInterval = 5 * time.Second })
	cli := raw(t)
	db := s.opts.Database
	coll := cli.Database(db).Collection(collSubscriptions)
	if err := coll.Indexes().DropOne(ctx10(t), uniqueKeyIndex); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"dup-1", "dup-2"} {
		in := testSub(id)
		in.Key = dupKey
		in.Rev, in.SchemaVersion = 1, store.SchemaVersion
		if _, err := coll.InsertOne(ctx10(t), in); err != nil {
			t.Fatal(err)
		}
	}

	_, err := s.Subscriptions().Create(ctxFor(t, 15*time.Second), testSub("blocked"))
	t.Logf("Create: %v", err)
	if !errors.Is(err, store.ErrUnavailable) {
		t.Errorf("Create while the unique index cannot be built: %v, want ErrUnavailable", err)
	}
	if err == nil || !strings.Contains(err.Error(), dupKey) || !strings.Contains(err.Error(), "dup-1") {
		t.Errorf("the error does not name the duplicate key and its records: %v", err)
	}
	_, last := s.Status()
	t.Logf("Status: %v", last)
	if last == nil || !strings.Contains(last.Error(), dupKey) {
		t.Errorf("Status does not report the duplicate key: %v", last)
	}
	if n := committed(t, cli, db, bson.D{{Key: fieldKey, Value: dupKey}}); n != 2 {
		t.Errorf("%d records with the duplicate key, want 2: the store must not change them", n)
	}
	if n := committed(t, cli, db, byID("blocked")); n != 0 {
		t.Errorf("the refused Create stored %d records", n)
	}
	if _, err := s.Subscriptions().Get(ctx10(t), "dup-1"); err != nil {
		t.Errorf("Get while Create is refused: %v", err)
	}
	if _, err := s.NBSubscriptions().Create(ctx10(t), testNB("dup-1")); err != nil {
		t.Errorf("northbound Create while Create is refused: %v", err)
	}

	t.Run("new store not ready", func(t *testing.T) {
		s2, err := Open(Options{
			URL: testRS.uri(), Database: db,
			ConnectRetryMin: 100 * time.Millisecond, ConnectRetryMax: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s2.Close(context.Background()) }()
		within(60*time.Second, func() bool {
			_, last := s2.Status()
			return last != nil && strings.Contains(last.Error(), dupKey)
		})
		ready, last := s2.Status()
		t.Logf("ready %t; %v", ready, last)
		if ready || last == nil || !strings.Contains(last.Error(), dupKey) {
			t.Errorf("a new store on the database: ready %t, status %v; want not ready, naming dup-key", ready, last)
		}
	})

	// Resolved by hand: the next check (after the duplicates back-off, IndexCheckInterval)
	// builds the index and Create works again.
	if _, err := coll.DeleteOne(ctx10(t), byID("dup-2")); err != nil {
		t.Fatal(err)
	}
	var cerr error
	if within(2*s.opts.IndexCheckInterval+30*time.Second, func() bool {
		_, cerr = s.Subscriptions().Create(ctxFor(t, 15*time.Second), testSub("after-fix"))
		return cerr == nil
	}) < 0 {
		t.Errorf("Create after the duplicates were removed: %v", cerr)
	}
	if !keyUniquePresent(t, cli, db) {
		t.Error("key_unique not rebuilt after the duplicates were removed")
	}
}

// TestUniqueKeyBuildInProgressNotAccepted: listIndexes lists a unique index while
// its build is still running, and that build fails if duplicates exist. The store's check
// must never take such a build for a finished index.
func TestUniqueKeyBuildInProgressNotAccepted(t *testing.T) {
	cli := raw(t)
	coll := cli.Database("nwdaf_build_probe").Collection(collSubscriptions)
	t.Cleanup(func() {
		if err := coll.Database().Drop(context.Background()); err != nil {
			t.Errorf("drop: %v", err)
		}
	})
	docs := make([]any, 0, 1000)
	for i := range 200000 {
		// Key 0 is held twice (records 0 and 199999), so the unique build fails.
		docs = append(docs, bson.D{{Key: fieldKey, Value: fmt.Sprintf("k%d", i%199999)}})
		if len(docs) == cap(docs) {
			if _, err := coll.InsertMany(ctxFor(t, time.Minute), docs); err != nil {
				t.Fatal(err)
			}
			docs = docs[:0]
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := coll.Indexes().CreateOne(ctxFor(t, 5*time.Minute), mongodriver.IndexModel{
			Keys: bson.D{{Key: fieldKey, Value: 1}}, Options: options.Index().SetName(uniqueKeyIndex).SetUnique(true),
		})
		done <- err
	}()
	var building, listed int
	for finished := false; !finished; {
		select {
		case err := <-done:
			t.Logf("build ended: %v", err)
			if !mongodriver.IsDuplicateKeyError(err) {
				t.Errorf("the build should fail on the duplicate key: %v", err)
			}
			finished = true
			continue
		default:
		}
		ready, inProgress, err := hasUniqueKey(ctxFor(t, 10*time.Second), coll)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			t.Fatal("an unfinished unique index build was taken for a finished index")
		}
		if inProgress {
			building++
			if specs, err := coll.Indexes().ListSpecifications(ctxFor(t, 10*time.Second)); err == nil {
				for _, s := range specs {
					if s.Name == uniqueKeyIndex {
						listed++
					}
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	ready, inProgress, err := hasUniqueKey(ctxFor(t, 10*time.Second), coll)
	t.Logf("checks during the build: %d saw it in progress, %d of those found it in plain listIndexes; after: ready %t, building %t, %v",
		building, listed, ready, inProgress, err)
	if ready {
		t.Error("the failed build was taken for a finished index")
	}
	if building == 0 && !t.Failed() {
		t.Skip("INCONCLUSIVE: the build ended before a check saw it in progress")
	}
}

// TestReplacementPublishedWithDuplicates: a running store loses every member
// for longer than RecoverAfter while Creates keep asking for index checks; it replaces
// its client anyway. The members return with duplicate keys written behind the store's
// back, so key_unique cannot be built: the replacement is published with the unique-key
// gate closed. Create is refused naming the keys, GetByKey refuses an ambiguous key, every
// other call works, no record changes, and a newly opened store stays not ready.
func TestReplacementPublishedWithDuplicates(t *testing.T) {
	rs := failoverSet(t, "rs-fix-degraded")
	s := openOn(t, rs.uri(), fastRecovery)
	cli := rawOn(t, rs.uri())
	ctx := ctxFor(t, 10*time.Minute)
	db := s.opts.Database
	coll := cli.Database(db).Collection(collSubscriptions)
	if _, err := s.Subscriptions().Create(ctx10(t), testSub("kept")); err != nil {
		t.Fatal(err)
	}
	if err := coll.Indexes().DropOne(ctx10(t), uniqueKeyIndex); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"dup-1", "dup-2"} {
		in := testSub(id)
		in.Key, in.Rev, in.SchemaVersion = dupKey, 1, store.SchemaVersion
		if _, err := coll.InsertOne(ctx10(t), in); err != nil {
			t.Fatal(err)
		}
	}
	barrier(t, cli, db)

	// Creates keep asking for index checks while every member is down.
	var refused atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				c, cancel := context.WithTimeout(context.Background(), time.Second)
				if _, err := s.Subscriptions().Create(c, testSub(fmt.Sprintf("traffic-%d-%d", g, i))); err != nil {
					refused.Add(1) // expected while the members are down
				}
				cancel()
			}
		}()
	}
	for _, m := range rs.members {
		rs.kill(m)
	}
	replaced := within(time.Minute, func() bool { return s.replacements.Load() >= 1 })
	t.Logf("client replaced %s after the outage began, under Create traffic (%d Creates refused so far)",
		replaced.Round(time.Millisecond), refused.Load())
	if replaced < 0 {
		t.Error("no replacement within 1 min of the outage under Create traffic")
	}
	for _, m := range rs.members {
		if err := rs.restart(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := rs.waitHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()

	waitReady(t, s, 2*time.Minute)
	if within(time.Minute, func() bool {
		_, why := s.UniqueKeyConfirmed()
		return mongodriver.IsDuplicateKeyError(why)
	}) < 0 {
		ok, why := s.UniqueKeyConfirmed()
		t.Fatalf("UniqueKeyConfirmed = %t, %v; want the duplicate-key reason", ok, why)
	}
	_, last := s.Status()
	t.Logf("Status: %v", last)
	if _, err := s.Subscriptions().Get(ctx10(t), "kept"); err != nil {
		t.Errorf("Get while degraded: %v", err)
	}
	if _, err := s.NBSubscriptions().Create(ctx10(t), testNB("kept")); err != nil {
		t.Errorf("northbound Create while degraded: %v", err)
	}
	if _, err := s.Subscriptions().GetByKey(ctx10(t), "key-kept"); err != nil {
		t.Errorf("GetByKey of an unambiguous key while degraded: %v", err)
	}
	_, err := s.Subscriptions().GetByKey(ctx10(t), dupKey)
	t.Logf("GetByKey dup-key: %v", err)
	if !errors.Is(err, store.ErrUnavailable) || !strings.Contains(err.Error(), "dup-") {
		t.Errorf("GetByKey of a duplicated key: %v; want a refusal naming the records", err)
	}
	_, err = s.Subscriptions().Create(ctx10(t), testSub("refused"))
	t.Logf("Create: %v", err)
	if !errors.Is(err, store.ErrUnavailable) || !strings.Contains(err.Error(), dupKey) {
		t.Errorf("Create while degraded: %v; want ErrUnavailable naming dup-key", err)
	}
	barrier(t, cli, db)
	if n := committed(t, cli, db, bson.D{{Key: fieldKey, Value: dupKey}}); n != 2 {
		t.Errorf("%d records hold dup-key, want 2: the store must not change them", n)
	}
	if n := committed(t, cli, db, byID("refused")); n != 0 {
		t.Errorf("the refused Create stored %d records", n)
	}

	s2, err := Open(Options{
		URL: rs.uri(), Database: db,
		ConnectRetryMin: 100 * time.Millisecond, ConnectRetryMax: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close(context.Background()) }()
	within(time.Minute, func() bool {
		_, last := s2.Status()
		return last != nil && strings.Contains(last.Error(), dupKey)
	})
	if ready, last := s2.Status(); ready {
		t.Errorf("a new store is ready on a database with duplicate keys: %v", last)
	}
	checkClients(t, s, 1)
}

// TestReplacementWithAnotherIndexFailing: a running store replaces its client
// after an outage, and on the replacement every index check fails on an index other than
// key_unique, which is in place. The unique-key gate guards key_unique alone, so Create
// works again, as on a store that was never replaced, while the failure stays reported.
func TestReplacementWithAnotherIndexFailing(t *testing.T) {
	rs := failoverSet(t, "rs-fix-other-index")
	s := openOn(t, rs.uri(), fastRecovery)
	ctx := ctxFor(t, 10*time.Minute)
	waitReady(t, s, 2*time.Minute)
	if _, err := s.Subscriptions().Create(ctx10(t), testSub("before")); err != nil {
		t.Fatal(err)
	}

	fault := errors.New("injected: TTL index cannot be ensured")
	s.indexFault.Store(&fault)
	for _, m := range rs.members {
		rs.kill(m)
	}
	if within(time.Minute, func() bool { return s.replacements.Load() >= 1 }) < 0 {
		t.Fatal("no replacement within 1 min of the outage")
	}
	for _, m := range rs.members {
		if err := rs.restart(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := rs.waitHealthy(ctx); err != nil {
		t.Fatal(err)
	}

	var createErr error
	if within(2*time.Minute, func() bool {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, createErr = s.Subscriptions().Create(c, testSub("after"))
		return createErr == nil || errors.Is(createErr, store.ErrExists)
	}) < 0 {
		_, last := s.Status()
		t.Fatalf("Create still refused 2 min after the members returned: %v (status: %v)", createErr, last)
	}
	if ok, why := s.UniqueKeyConfirmed(); !ok {
		t.Errorf("UniqueKeyConfirmed = false, %v", why)
	}
	if _, last := s.Status(); last == nil || !strings.Contains(last.Error(), "injected") {
		t.Errorf("Status error %v, want the failing index check still reported", last)
	}
	clash := testSub("clash")
	clash.Key = testSub("before").Key
	if _, err := s.Subscriptions().Create(ctx10(t), clash); !errors.Is(err, store.ErrExists) {
		t.Errorf("Create with a key already held: %v, want ErrExists (key_unique still enforced)", err)
	}
}
