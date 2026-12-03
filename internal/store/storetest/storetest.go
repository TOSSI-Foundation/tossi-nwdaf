// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package storetest checks that a store.Store follows the rules of package store. The
// memory store runs it in unit tests and the MongoDB store against a test replica set, so
// both implementations behave the same.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// NewStore returns an empty store; the test closes it.
type NewStore func(t *testing.T) store.Store

// Run runs every check against stores made by newStore.
func Run(t *testing.T, newStore NewStore) {
	t.Helper()
	for _, tc := range []struct {
		name string
		fn   func(*testing.T, store.Store)
	}{
		{"CreateAndGet", testCreateAndGet},
		{"CreateIsRetrySafe", testCreateIsRetrySafe},
		{"CreateConflicts", testCreateConflicts},
		{"CreateValidates", testCreateValidates},
		{"UpdateCompareAndSet", testUpdateCompareAndSet},
		{"UpdateReplay", testUpdateReplay},
		{"UpdateKeepsImmutableFields", testUpdateImmutable},
		{"DeleteByRevision", testDeleteByRevision},
		{"DelayedDeleteSparesNewRecord", testDelayedDelete},
		{"TouchNotification", testTouchNotification},
		{"UpdateKeepsNotificationTime", testUpdateKeepsNotificationTime},
		{"ListByState", testList},
		{"ConcurrentCreate", testConcurrentCreate},
		{"ConcurrentUpdate", testConcurrentUpdate},
		{"ReturnedValuesAreCopies", testCopies},
		{"NorthboundCRUD", testNorthbound},
		{"MetaInit", testMeta},
		{"CancelledContext", testCancelled},
		{"Closed", testClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t)
			defer func() { _ = s.Close(context.Background()) }()
			tc.fn(t, s)
		})
	}
}

// base is a fixed instant with a sub-millisecond part, to check normalization.
var base = time.Date(2026, 10, 16, 8, 0, 0, 123456789, time.FixedZone("X", 3600))

func sub(corrID, producer string) store.Subscription {
	return store.Subscription{
		CorrID:               corrID,
		Key:                  store.SubscriptionKey(store.KindAMFEventExposure, producer, ""),
		Kind:                 store.KindAMFEventExposure,
		ProducerNfType:       "AMF",
		ProducerNfInstanceID: producer,
		ProducerAPIRoot:      "https://amf:29518",
		RequestBody:          []byte(`{"subscription":{"eventList":[]}}`),
		State:                store.StatePending,
		CreatedAt:            base,
		UpdatedAt:            base,
	}
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// helper fails the test on an unexpected error and passes the value through; one method
// per result type, because a multi-value call cannot share an argument list.
type helper struct{ t *testing.T }

func (h helper) ok(err error) {
	h.t.Helper()
	if err != nil {
		h.t.Fatalf("unexpected error: %v", err)
	}
}

func (h helper) sub(v store.Subscription, err error) store.Subscription {
	h.t.Helper()
	h.ok(err)
	return v
}

func (h helper) subs(v []store.Subscription, err error) []store.Subscription {
	h.t.Helper()
	h.ok(err)
	return v
}

func (h helper) nb(v store.NBSubscription, err error) store.NBSubscription {
	h.t.Helper()
	h.ok(err)
	return v
}

func (h helper) nbs(v []store.NBSubscription, err error) []store.NBSubscription {
	h.t.Helper()
	h.ok(err)
	return v
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want %v", err, target)
	}
}

func testCreateAndGet(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	got := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	if got.Rev != 1 || got.SchemaVersion != store.SchemaVersion || got.LastTransitionID != "" {
		t.Fatalf("created %+v: want Rev 1, schema %d, no transition", got, store.SchemaVersion)
	}
	if !got.CreatedAt.Equal(store.Normalize(base)) || got.CreatedAt.Nanosecond()%int(time.Millisecond) != 0 || got.CreatedAt.Location() != time.UTC {
		t.Fatalf("createdAt %v not normalized to UTC milliseconds", got.CreatedAt)
	}
	if read := h.sub(subs.Get(ctx, "c1")); !store.SameCreate(read, got) || read.Rev != 1 {
		t.Fatalf("Get returned %+v, want %+v", read, got)
	}
	if read := h.sub(subs.GetByKey(ctx, got.Key)); read.CorrID != "c1" {
		t.Fatalf("GetByKey returned %s", read.CorrID)
	}
	_, err := subs.Get(ctx, "nope")
	wantErr(t, err, store.ErrNotFound)
	_, err = subs.GetByKey(ctx, "nope")
	wantErr(t, err, store.ErrNotFound)
}

func testCreateIsRetrySafe(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	first := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	// The same request again, as after an unknown outcome: success, nothing new.
	again := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	if !store.SameCreate(first, again) || again.Rev != 1 {
		t.Fatalf("replayed Create returned %+v", again)
	}
	if all := h.subs(subs.List(ctx)); len(all) != 1 {
		t.Fatalf("%d records after a replayed Create, want 1", len(all))
	}
}

func testCreateConflicts(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	h.sub(subs.Create(ctx, sub("c1", "amf-1")))

	other := sub("c1", "amf-1")
	other.RequestBody = []byte(`{"different":true}`)
	_, err := subs.Create(ctx, other)
	wantErr(t, err, store.ErrExists) // same corrId, different content

	_, err = subs.Create(ctx, sub("c2", "amf-1")) // same key, another corrId
	var ee *store.ExistsError
	if !errors.As(err, &ee) || ee.CorrID != "c1" || !errors.Is(err, store.ErrExists) {
		t.Fatalf("got %v, want an ExistsError naming c1", err)
	}

	// After an Update the record no longer matches its Create request.
	cur := h.sub(subs.Get(ctx, "c1"))
	cur.State = store.StateActive
	h.sub(subs.Update(ctx, cur, "t1"))
	_, err = subs.Create(ctx, sub("c1", "amf-1"))
	wantErr(t, err, store.ErrExists)
}

func testCreateValidates(t *testing.T, s store.Store) {
	ctx, subs := ctxT(t), s.Subscriptions()
	for name, mutate := range map[string]func(*store.Subscription){
		"no corrId": func(x *store.Subscription) { x.CorrID = "" },
		"no key":    func(x *store.Subscription) { x.Key = "" },
		"no kind":   func(x *store.Subscription) { x.Kind = "" },
		"no state":  func(x *store.Subscription) { x.State = "" },
	} {
		in := sub("c1", "amf-1")
		mutate(&in)
		if _, err := subs.Create(ctx, in); !errors.Is(err, store.ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func testUpdateCompareAndSet(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	next := cur
	next.State, next.ResourceURI, next.Expiry = store.StateActive, "https://amf:29518/namf-evts/v1/subscriptions/7", base.Add(time.Hour)
	got := h.sub(subs.Update(ctx, next, "t1"))
	if got.Rev != 2 || got.LastTransitionID != "t1" || got.State != store.StateActive || !got.Expiry.Equal(store.Normalize(base.Add(time.Hour))) {
		t.Fatalf("updated %+v", got)
	}
	stale := cur // still at Rev 1
	stale.State = store.StateRetryWait
	_, err := subs.Update(ctx, stale, "t2")
	wantErr(t, err, store.ErrConflict)
	if read := h.sub(subs.Get(ctx, "c1")); read.State != store.StateActive || read.Rev != 2 {
		t.Fatalf("a stale update changed the record: %+v", read)
	}
	missing := next
	missing.CorrID = "nope"
	_, err = subs.Update(ctx, missing, "t3")
	wantErr(t, err, store.ErrNotFound)
	_, err = subs.Update(ctx, got, "")
	wantErr(t, err, store.ErrInvalid)
}

func testUpdateReplay(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	next := cur
	next.State = store.StateActive
	first := h.sub(subs.Update(ctx, next, "t1"))
	// The same transition repeated after an unknown outcome: success, Rev stays 2.
	again := h.sub(subs.Update(ctx, next, "t1"))
	if again.Rev != 2 || again.LastTransitionID != "t1" || first.Rev != 2 {
		t.Fatalf("replay gave %+v", again)
	}
	// Another transition from the same old revision is a real conflict.
	_, err := subs.Update(ctx, next, "t9")
	wantErr(t, err, store.ErrConflict)
	// Once the record has moved on, the old transition is a conflict, not a replay.
	moved := first
	moved.State = store.StateRenewing
	h.sub(subs.Update(ctx, moved, "t2"))
	_, err = subs.Update(ctx, next, "t1")
	wantErr(t, err, store.ErrConflict)
}

func testUpdateImmutable(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	for name, mutate := range map[string]func(*store.Subscription){
		"key":       func(x *store.Subscription) { x.Key = "other" },
		"kind":      func(x *store.Subscription) { x.Kind = store.KindSMFEventExposure },
		"producer":  func(x *store.Subscription) { x.ProducerNfInstanceID = "amf-2" },
		"apiRoot":   func(x *store.Subscription) { x.ProducerAPIRoot = "https://other" },
		"scope":     func(x *store.Subscription) { x.Scope = "x" },
		"createdAt": func(x *store.Subscription) { x.CreatedAt = base.Add(time.Second) },
	} {
		next := cur
		mutate(&next)
		if _, err := subs.Update(ctx, next, "t-"+name); !errors.Is(err, store.ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
	if read := h.sub(subs.Get(ctx, "c1")); read.Rev != 1 {
		t.Fatalf("a rejected update changed the record: %+v", read)
	}
}

func testDeleteByRevision(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	wantErr(t, subs.Delete(ctx, "c1", cur.Rev+1), store.ErrConflict)
	h.ok(subs.Delete(ctx, "c1", cur.Rev))
	_, err := subs.Get(ctx, "c1")
	wantErr(t, err, store.ErrNotFound)
	// Deleting again, as after an unknown outcome, succeeds.
	h.ok(subs.Delete(ctx, "c1", cur.Rev))
	// The key is free again.
	h.sub(subs.Create(ctx, sub("c2", "amf-1")))
}

// testDelayedDelete: a recreated subscription gets a new corrId, so an old delete that
// arrives late cannot remove it; and a delete with an old revision cannot remove a record
// that has moved on.
func testDelayedDelete(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	old := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	h.ok(subs.Delete(ctx, "c1", old.Rev))
	fresh := h.sub(subs.Create(ctx, sub("c2", "amf-1")))
	h.ok(subs.Delete(ctx, "c1", old.Rev)) // late repeat of the old delete
	if read := h.sub(subs.Get(ctx, "c2")); read.Rev != fresh.Rev {
		t.Fatalf("the new record changed: %+v", read)
	}
	next := fresh
	next.State = store.StateActive
	h.sub(subs.Update(ctx, next, "t1"))
	wantErr(t, subs.Delete(ctx, "c2", fresh.Rev), store.ErrConflict)
	h.sub(subs.Get(ctx, "c2"))
}

func testTouchNotification(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	later := base.Add(time.Minute)
	h.ok(subs.TouchNotification(ctx, "c1", later))
	h.ok(subs.TouchNotification(ctx, "c1", base)) // older: ignored
	read := h.sub(subs.Get(ctx, "c1"))
	if !read.LastNotificationAt.Equal(store.Normalize(later)) || read.Rev != cur.Rev {
		t.Fatalf("lastNotificationAt %v rev %d, want %v and an unchanged revision", read.LastNotificationAt, read.Rev, later)
	}
	wantErr(t, subs.TouchNotification(ctx, "nope", later), store.ErrNotFound)
}

// testUpdateKeepsNotificationTime: an Update carrying an older (or no) lastNotificationAt
// does not lower the one TouchNotification set; a later one raises it; fields the update
// leaves empty are removed.
func testUpdateKeepsNotificationTime(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	later := base.Add(time.Minute)
	h.ok(subs.TouchNotification(ctx, "c1", later))
	next := cur // read before the touch: no lastNotificationAt
	next.State, next.ResourceURI, next.Expiry = store.StateActive, "http://amf/namf-evts/v1/subscriptions/1", base.Add(time.Hour)
	cur = h.sub(subs.Update(ctx, next, "t1"))
	read := h.sub(subs.Get(ctx, "c1"))
	if !read.LastNotificationAt.Equal(store.Normalize(later)) || read.State != store.StateActive || read.ResourceURI == "" {
		t.Fatalf("after update: %+v, want lastNotificationAt %v kept and the new state", read, later)
	}
	next = read
	next.State, next.ResourceURI, next.Expiry = store.StatePending, "", time.Time{}
	next.LastNotificationAt = later.Add(time.Minute)
	h.sub(subs.Update(ctx, next, "t2"))
	read = h.sub(subs.Get(ctx, "c1"))
	if !read.LastNotificationAt.Equal(store.Normalize(later.Add(time.Minute))) || read.ResourceURI != "" || !read.Expiry.IsZero() ||
		read.Rev != cur.Rev+1 {
		t.Fatalf("after second update: %+v, want lastNotificationAt raised and resourceUri and expiry removed", read)
	}
}

func testList(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	for i := range 3 {
		in := sub(fmt.Sprintf("c%d", i), fmt.Sprintf("amf-%d", i))
		in.CreatedAt = base.Add(time.Duration(i) * time.Second)
		h.sub(subs.Create(ctx, in))
	}
	cur := h.sub(subs.Get(ctx, "c1"))
	cur.State = store.StateActive
	h.sub(subs.Update(ctx, cur, "t1"))
	if all := h.subs(subs.List(ctx)); len(all) != 3 || all[0].CorrID != "c0" || all[2].CorrID != "c2" {
		t.Fatalf("List() = %v", all)
	}
	if active := h.subs(subs.List(ctx, store.StateActive)); len(active) != 1 || active[0].CorrID != "c1" {
		t.Fatalf("List(ACTIVE) = %v", active)
	}
	if two := h.subs(subs.List(ctx, store.StateActive, store.StatePending)); len(two) != 3 {
		t.Fatalf("List(ACTIVE, PENDING) has %d records", len(two))
	}
}

const workers = 16

func testConcurrentCreate(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			if _, err := subs.Create(ctx, sub("c1", "amf-1")); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent identical Create failed: %v", err)
	}
	if all := h.subs(subs.List(ctx)); len(all) != 1 {
		t.Fatalf("%d records, want 1", len(all))
	}
}

func testConcurrentUpdate(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	cur := h.sub(subs.Create(ctx, sub("c1", "amf-1")))
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins, conflicts := 0, 0
	for i := range workers {
		wg.Go(func() {
			next := cur
			next.State = store.StateActive
			_, err := subs.Update(ctx, next, fmt.Sprintf("t%d", i))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				wins++
			case errors.Is(err, store.ErrConflict):
				conflicts++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()
	if wins != 1 || conflicts != workers-1 {
		t.Fatalf("%d updates won and %d conflicted, want exactly 1 winner", wins, conflicts)
	}
	if read := h.sub(subs.Get(ctx, "c1")); read.Rev != 2 {
		t.Fatalf("rev %d after concurrent updates, want 2", read.Rev)
	}
}

func testCopies(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, subs := ctxT(t), s.Subscriptions()
	in := sub("c1", "amf-1")
	got := h.sub(subs.Create(ctx, in))
	in.RequestBody[0] = 'X'
	got.RequestBody[1] = 'Y'
	if read := h.sub(subs.Get(ctx, "c1")); string(read.RequestBody) != `{"subscription":{"eventList":[]}}` {
		t.Fatalf("stored body changed through a caller's slice: %s", read.RequestBody)
	}
}

func testNorthbound(t *testing.T, s store.Store) {
	h := helper{t}
	ctx, nb := ctxT(t), s.NBSubscriptions()
	in := store.NBSubscription{
		ID: "s1", NotificationURI: "https://consumer/notify", Body: []byte(`{"eventSubscriptions":[]}`),
		CreatedAt: base, UpdatedAt: base,
	}
	cur := h.nb(nb.Create(ctx, in))
	if cur.Rev != 1 {
		t.Fatalf("rev %d", cur.Rev)
	}
	if again := h.nb(nb.Create(ctx, in)); again.Rev != 1 { // replay
		t.Fatalf("replayed create gave rev %d", again.Rev)
	}
	other := in
	other.NotificationURI = "https://elsewhere"
	_, err := nb.Create(ctx, other)
	wantErr(t, err, store.ErrExists)

	next := cur
	next.NotificationURI = "https://consumer/notify2"
	updated := h.nb(nb.Update(ctx, next))
	if updated.Rev != 2 {
		t.Fatalf("rev %d after update", updated.Rev)
	}
	_, err = nb.Update(ctx, next) // stale revision
	wantErr(t, err, store.ErrConflict)
	if list := h.nbs(nb.List(ctx)); len(list) != 1 || list[0].NotificationURI != "https://consumer/notify2" {
		t.Fatalf("List = %+v", list)
	}
	wantErr(t, nb.Delete(ctx, "s1", 1), store.ErrConflict)
	h.ok(nb.Delete(ctx, "s1", 2))
	h.ok(nb.Delete(ctx, "s1", 2))
	_, err = nb.Get(ctx, "s1")
	wantErr(t, err, store.ErrNotFound)
	_, err = nb.Create(ctx, store.NBSubscription{})
	wantErr(t, err, store.ErrInvalid)
}

func testMeta(t *testing.T, s store.Store) {
	ctx, m := ctxT(t), s.Meta()
	first, created, err := m.Init(ctx, store.Meta{SchemaVersion: store.SchemaVersion, Epoch: "e1", CreatedAt: base})
	if err != nil || !created || first.Epoch != "e1" {
		t.Fatalf("first Init: %+v created=%t err=%v", first, created, err)
	}
	second, created, err := m.Init(ctx, store.Meta{SchemaVersion: store.SchemaVersion, Epoch: "e2", CreatedAt: base})
	if err != nil || created || second.Epoch != "e1" {
		t.Fatalf("second Init: %+v created=%t err=%v, want the stored epoch e1", second, created, err)
	}
	_, _, err = m.Init(ctx, store.Meta{})
	wantErr(t, err, store.ErrInvalid)
}

func testCancelled(t *testing.T, s store.Store) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.Subscriptions().Create(ctx, sub("c1", "amf-1"))
	wantErr(t, err, context.Canceled)
	_, err = s.NBSubscriptions().List(ctx)
	wantErr(t, err, context.Canceled)
}

func testClosed(t *testing.T, s store.Store) {
	h := helper{t}
	h.ok(s.Close(context.Background()))
	ctx := ctxT(t)
	_, err := s.Subscriptions().Get(ctx, "c1")
	wantErr(t, err, store.ErrUnavailable)
	_, err = s.NBSubscriptions().List(ctx)
	wantErr(t, err, store.ErrUnavailable)
	_, _, err = s.Meta().Init(ctx, store.Meta{Epoch: "e"})
	wantErr(t, err, store.ErrUnavailable)
}
