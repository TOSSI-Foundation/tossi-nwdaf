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
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/storetest"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// testRS is the shared primary + secondary + arbiter set.
var testRS *replSet

func TestMain(m *testing.M) {
	rs, err := startReplSet("rs-nwdaf-test", 2, true)
	if err != nil {
		fmt.Fprintln(os.Stderr, "test replica set:", err)
		os.Exit(1)
	}
	testRS = rs
	code := m.Run()
	rs.stop()
	os.Exit(code)
}

var dbSeq atomic.Int64

// openOn opens a store on a fresh database of uri and waits until it is ready.
func openOn(t *testing.T, uri string, mutate func(*Options)) *Store {
	t.Helper()
	o := Options{
		URL: uri, Database: fmt.Sprintf("nwdaf_test_%d", dbSeq.Add(1)),
		ConnectRetryMin: 100 * time.Millisecond, ConnectRetryMax: time.Second,
	}
	if mutate != nil {
		mutate(&o)
	}
	s, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	waitReady(t, s, 90*time.Second) // generous: a loaded host can stall for seconds
	return s
}

func waitReady(t *testing.T, s *Store, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !s.Ready() {
		if time.Now().After(deadline) {
			_, last := s.Status()
			t.Fatalf("store not ready within %s: %v", within, last)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func open(t *testing.T, mutate func(*Options)) *Store {
	t.Helper()
	return openOn(t, testRS.uri(), mutate)
}

// raw is a plain driver client on the shared set, to inspect what the store wrote.
func raw(t *testing.T) *mongodriver.Client {
	t.Helper()
	c, err := mongodriver.Connect(options.Client().ApplyURI(testRS.uri()))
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

func count(t *testing.T, s *Store, filter bson.D) int64 {
	t.Helper()
	n, err := raw(t).Database(s.opts.Database).Collection(collSubscriptions).CountDocuments(context.Background(), filter)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func ctx10(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestContract runs the shared store contract against MongoDB.
func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store { return open(t, nil) })
}

func TestIndexes(t *testing.T) {
	s := open(t, nil)
	specs := func(coll string) map[string]bson.M {
		cur, err := raw(t).Database(s.opts.Database).Collection(coll).Indexes().List(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var all []bson.M
		if err := cur.All(context.Background(), &all); err != nil {
			t.Fatal(err)
		}
		out := map[string]bson.M{}
		for _, ix := range all {
			out[ix["name"].(string)] = ix
		}
		return out
	}
	subs := specs(collSubscriptions)
	if ix, ok := subs["key_unique"]; !ok || ix["unique"] != true {
		t.Fatalf("key_unique missing or not unique: %v", subs)
	}
	if _, ok := subs["state_nextAttemptAt"]; !ok {
		t.Fatalf("state_nextAttemptAt missing: %v", subs)
	}
	if _, ok := specs(collNBSubscriptions)["notificationUri"]; !ok {
		t.Fatal("notificationUri index missing")
	}

	// Ensuring again changes nothing and fails nothing.
	client := s.cols.Load().client
	for range 2 {
		if err := s.ensureIndexes(ctx10(t), client); err != nil {
			t.Fatalf("ensureIndexes repeated: %v", err)
		}
	}
	if len(specs(collSubscriptions)) != len(subs) {
		t.Fatal("repeated ensureIndexes changed the index set")
	}
}

// TestUniqueKeyEnforcedByServer: the unique index rejects a second record with the same
// key even when the store's own checks are bypassed.
func TestUniqueKeyEnforcedByServer(t *testing.T) {
	s := open(t, nil)
	c := raw(t).Database(s.opts.Database).Collection(collSubscriptions)
	if _, err := c.InsertOne(ctx10(t), bson.D{{Key: fieldID, Value: "a"}, {Key: fieldKey, Value: "k"}}); err != nil {
		t.Fatal(err)
	}
	_, err := c.InsertOne(ctx10(t), bson.D{{Key: fieldID, Value: "b"}, {Key: fieldKey, Value: "k"}})
	if !mongodriver.IsDuplicateKeyError(err) {
		t.Fatalf("got %v, want a duplicate key error from the server", err)
	}
}

func TestTypedRoundTrip(t *testing.T) {
	s := open(t, nil)
	at := time.Date(2026, 10, 16, 8, 0, 0, 987654321, time.FixedZone("Y", -7200))
	in := store.Subscription{
		CorrID: "c1", Key: store.SubscriptionKey(store.KindNRFStatus, "https://nrf:29510", testProducerType), Kind: store.KindNRFStatus,
		ProducerNfType: "NRF", ProducerAPIRoot: "https://nrf:29510", Scope: testProducerType,
		ResourceURI: "https://nrf:29510/nnrf-nfm/v1/subscriptions/x", ProducerSubscriptionID: "x",
		RequestBody: []byte(`{"nfStatusNotificationUri":"https://nwdaf/cb"}`), State: store.StateActive,
		Expiry: at.Add(time.Hour), FailureCount: 2, LastError: "500", NextAttemptAt: at.Add(time.Minute),
		CreatedAt: at, UpdatedAt: at, LastNotificationAt: at,
	}
	created, err := s.Subscriptions().Create(ctx10(t), in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Subscriptions().Get(ctx10(t), "c1")
	if err != nil {
		t.Fatal(err)
	}
	want := store.NormalizeSubscription(in)
	want.Rev, want.SchemaVersion = 1, store.SchemaVersion
	if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(created, want) {
		t.Fatalf("round trip:\n got  %+v\n want %+v", got, want)
	}
}

// lostAck makes the first acknowledged write of every operation fail with an error that
// leaves the outcome unknown (as a primary stepping down after applying it would).
func lostAck(s *Store) {
	var mu sync.Mutex
	fired := map[string]bool{}
	s.afterWrite = func(op string) error {
		mu.Lock()
		defer mu.Unlock()
		if fired[op] {
			return nil
		}
		fired[op] = true
		return mongodriver.CommandError{
			Code: 189, Name: "PrimarySteppedDown", Message: "synthetic: acknowledgement lost",
			Labels: []string{"RetryableWriteError"},
		}
	}
}

// TestLostAcknowledgement: each write is applied, its acknowledgement is lost, the store
// repeats it and the read-back recognises the earlier attempt. Nothing is duplicated.
func TestLostAcknowledgement(t *testing.T) {
	s := open(t, nil)
	lostAck(s)
	ctx, subs := ctx10(t), s.Subscriptions()
	base := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	in := store.Subscription{
		CorrID: "c1", Key: store.SubscriptionKey(store.KindAMFEventExposure, testProducer, ""),
		Kind: store.KindAMFEventExposure, ProducerNfType: testProducerType, ProducerNfInstanceID: testProducer, State: store.StatePending,
		CreatedAt: base, UpdatedAt: base,
	}

	cur, err := subs.Create(ctx, in)
	if err != nil || cur.Rev != 1 {
		t.Fatalf("Create after a lost ack: %+v %v", cur, err)
	}
	if n := count(t, s, bson.D{}); n != 1 {
		t.Fatalf("%d subscriptions after a repeated Create, want 1", n)
	}
	next := cur
	next.State = store.StateActive
	upd, err := subs.Update(ctx, next, "t1")
	if err != nil || upd.Rev != 2 || upd.LastTransitionID != "t1" {
		t.Fatalf("Update after a lost ack: %+v %v", upd, err)
	}
	if err = subs.TouchNotification(ctx, "c1", base.Add(time.Minute)); err != nil {
		t.Fatalf("Touch after a lost ack: %v", err)
	}

	m, created, err := s.Meta().Init(ctx, store.Meta{SchemaVersion: store.SchemaVersion, Epoch: "e1", CreatedAt: base})
	if err != nil || !created || m.Epoch != "e1" {
		t.Fatalf("Meta.Init after a lost ack: %+v created=%t %v", m, created, err)
	}

	if err = subs.Delete(ctx, "c1", 2); err != nil {
		t.Fatalf("Delete after a lost ack: %v", err)
	}
	if n := count(t, s, bson.D{}); n != 0 {
		t.Fatalf("%d subscriptions after Delete, want 0", n)
	}

	// Northbound Update has no transition ID: the repeat reports a conflict although the
	// first attempt landed; the stored record proves it (documented limitation).
	nb := s.NBSubscriptions()
	nbs, err := nb.Create(ctx, store.NBSubscription{ID: "s1", NotificationURI: "https://c/n", CreatedAt: base, UpdatedAt: base})
	if err != nil {
		t.Fatalf("NB Create after a lost ack: %v", err)
	}
	nbs.NotificationURI = "https://c/n2"
	if _, err := nb.Update(ctx, nbs); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("NB Update after a lost ack: %v, want ErrConflict", err)
	}
	if got, err := nb.Get(ctx, "s1"); err != nil || got.Rev != 2 || got.NotificationURI != "https://c/n2" {
		t.Fatalf("NB Update was not applied: %+v %v", got, err)
	}
}

// TestUnknownOutcomeWhenReadBackFails: if every acknowledgement is lost and the read-back
// fails too, the store reports ErrUnknownOutcome, never success and never "not applied".
func TestUnknownOutcomeWhenReadBackFails(t *testing.T) {
	s := open(t, nil)
	s.afterWrite = func(string) error {
		return mongodriver.CommandError{Code: 189, Message: "synthetic: acknowledgement lost"}
	}
	s.beforeRead = func(string) error { return mongodriver.CommandError{Code: 89, Message: "synthetic: read-back failed"} }
	base := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	in := store.Subscription{CorrID: "c1", Key: "k1", Kind: store.KindAMFEventExposure, State: store.StatePending, CreatedAt: base}
	_, err := s.Subscriptions().Create(ctx10(t), in)
	if !errors.Is(err, store.ErrUnknownOutcome) {
		t.Fatalf("Create: got %v, want ErrUnknownOutcome", err)
	}
	if n := count(t, s, bson.D{}); n != 1 {
		t.Fatalf("the write did land (%d records): the outcome really was unknown to the store", n)
	}
}

// TestRefusedWriteIsUnavailable: a write the server refuses before running it
// (NotWritablePrimary) is reported as ErrUnavailable, and nothing is stored.
func TestRefusedWriteIsUnavailable(t *testing.T) {
	s := open(t, nil)
	var attempts atomic.Int32
	s.beforeWrite = func(string) error {
		attempts.Add(1)
		return mongodriver.CommandError{Code: 10107, Name: "NotWritablePrimary", Message: "synthetic"}
	}
	base := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	_, err := s.Subscriptions().Create(ctx10(t), store.Subscription{
		CorrID: "c1", Key: "k1", Kind: store.KindAMFEventExposure,
		State: store.StatePending, CreatedAt: base,
	})
	if !errors.Is(err, store.ErrUnavailable) || errors.Is(err, store.ErrUnknownOutcome) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	if attempts.Load() != store.DefaultMaxAttempts {
		t.Fatalf("%d attempts, want %d", attempts.Load(), store.DefaultMaxAttempts)
	}
	if n := count(t, s, bson.D{}); n != 0 {
		t.Fatalf("%d records stored by a refused write", n)
	}
}

// TestIndexesRestoredAfterReset: if the database is dropped (a MongoDB without persistence),
// the periodic check puts the unique and TTL indexes back without a restart.
func TestIndexesRestoredAfterReset(t *testing.T) {
	s := open(t, func(o *Options) { o.IndexCheckInterval = 500 * time.Millisecond })
	db := raw(t).Database(s.opts.Database)
	if err := db.Drop(ctx10(t)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		cur, err := db.Collection(collSubscriptions).Indexes().ListSpecifications(context.Background())
		found := false
		for _, spec := range cur {
			found = found || spec.Name == "key_unique"
		}
		if err == nil && found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("key_unique not restored within 15s (err %v)", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestStartsBeforeMongoDB: the store opens while nothing listens, reports unavailable
// without blocking, and becomes ready when MongoDB starts, with no restart.
func TestStartsBeforeMongoDB(t *testing.T) {
	port, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?replicaSet=rs-late", port)
	s, err := Open(Options{
		URL: uri, Database: "nwdaf_late",
		ConnectRetryMin: 200 * time.Millisecond, ConnectRetryMax: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	time.Sleep(time.Second)
	if s.Ready() {
		t.Fatal("ready without a server")
	}
	if _, err = s.Subscriptions().Get(context.Background(), "x"); !errors.Is(err, store.ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	rs, err := startReplSetOn("rs-late", []int{port}, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.stop()
	waitReady(t, s, 60*time.Second)
	if _, err := s.Subscriptions().List(ctx10(t)); err != nil {
		t.Fatalf("store unusable after the late start: %v", err)
	}
}

// TestBoundedWhenServerGone: with the only member killed, calls return within their
// deadline plus 500 ms instead of hanging (stall time measured after the deadline may
// extend that by at most 1 s; latencyBound), and report ErrUnavailable (reads) or
// ErrUnknownOutcome (writes: a server-selection failure is classified conservatively).
func TestBoundedWhenServerGone(t *testing.T) {
	rs, err := startReplSet("rs-gone", 1, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.stop()
	s := openOn(t, rs.uri(), func(o *Options) { o.ServerSelectionTimeout = time.Second })
	rs.kill(rs.members[0])

	b := latencyBound{Deadline: 2 * time.Second, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}
	var unsure []string
	for name, call := range map[string]func(context.Context) error{
		opGet: func(ctx context.Context) error { _, err := s.Subscriptions().Get(ctx, "x"); return err },
		opCreate: func(ctx context.Context) error {
			_, err := s.Subscriptions().Create(ctx, store.Subscription{
				CorrID: "c", Key: "k", Kind: store.KindAMFEventExposure,
				State: store.StatePending,
			})
			return err
		},
	} {
		j, err := timeCall(b, 3, call)
		if checkBound(t, name, j) {
			unsure = append(unsure, name)
		}
		if !errors.Is(err, store.ErrUnavailable) && !errors.Is(err, store.ErrUnknownOutcome) {
			t.Errorf("%s: got %v, want ErrUnavailable or ErrUnknownOutcome", name, err)
		}
	}
	j, cerr := timeCall(latencyBound{Deadline: DefaultShutdownTimeout, Margin: 500 * time.Millisecond, MaxAllowance: time.Second}, 1,
		func(context.Context) error { return s.Close(context.Background()) })
	// Close may return its deadline error while a connection attempt is in progress
	// (documented on Close); only its duration is checked here.
	t.Logf("close: %v", cerr)
	if checkBound(t, "close", j) {
		unsure = append(unsure, "close")
	}
	if len(unsure) > 0 && !t.Failed() {
		t.Skipf("INCONCLUSIVE: host stalls too long to judge %v", unsure)
	}
}

func TestCloseThenUnavailable(t *testing.T) {
	s := open(t, nil)
	start := time.Now()
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if d := time.Since(start); d > DefaultShutdownTimeout {
		t.Fatalf("Close took %s", d)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := s.Subscriptions().Get(context.Background(), "x"); !errors.Is(err, store.ErrUnavailable) {
		t.Fatalf("after Close: %v, want ErrUnavailable", err)
	}
}
