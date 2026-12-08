// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package memory is an in-memory store.Store, for unit tests and for mongodb.enabled:
// false. It follows the same rules as the MongoDB store (internal/store/storetest checks
// both). Nothing survives a restart.
package memory

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Options configures New.
type Options struct {
	Clock clock.Clock
	// HistoryRetention is how long history points are kept (default DefaultHistoryRetention).
	HistoryRetention time.Duration
}

// Store is safe for concurrent use. Records are copied in and out, so callers cannot
// change stored state through a returned value.
type Store struct {
	mu      sync.Mutex
	opts    Options
	closed  bool
	subs    map[string]store.Subscription // by CorrID
	keys    map[string]string             // Key -> CorrID
	nb      map[string]store.NBSubscription
	meta    *store.Meta
	hist    map[historyKey]store.HistoryPoint
	acc     map[string]store.AccuracyGroup
	mstates map[string]store.ModelState
	pending map[string]store.PendingPrediction
}

// New returns an empty store.
func New(opts Options) *Store {
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &Store{
		opts: opts,
		subs: map[string]store.Subscription{},
		keys: map[string]string{},
		nb:   map[string]store.NBSubscription{},
	}
}

func (s *Store) Subscriptions() store.Subscriptions     { return subscriptions{s} }
func (s *Store) NBSubscriptions() store.NBSubscriptions { return nbSubscriptions{s} }
func (s *Store) Meta() store.MetaStore                  { return meta{s} }

// Close makes every later call fail with store.ErrUnavailable.
func (s *Store) Close(context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

// lock takes the lock unless ctx has ended or the store is closed; on success the caller
// must unlock.
func (s *Store) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return store.ErrUnavailable
	}
	return nil
}

type subscriptions struct{ s *Store }

func (x subscriptions) Create(ctx context.Context, in store.Subscription) (store.Subscription, error) {
	if err := store.ValidateCreate(in); err != nil {
		return store.Subscription{}, err
	}
	in = store.NormalizeSubscription(in)
	in.RequestBody = bytes.Clone(in.RequestBody)
	in.Rev, in.LastTransitionID, in.SchemaVersion = 1, "", store.SchemaVersion

	if err := x.s.lock(ctx); err != nil {
		return store.Subscription{}, err
	}
	defer x.s.mu.Unlock()
	if cur, ok := x.s.subs[in.CorrID]; ok {
		if cur.Rev == 1 && store.SameCreate(cur, in) {
			return copySub(cur), nil // an earlier attempt of this Create landed
		}
		return store.Subscription{}, fmt.Errorf("%w: corrId %s", store.ErrExists, in.CorrID)
	}
	if holder, ok := x.s.keys[in.Key]; ok {
		return store.Subscription{}, &store.ExistsError{Key: in.Key, CorrID: holder}
	}
	x.s.subs[in.CorrID] = in
	x.s.keys[in.Key] = in.CorrID
	return copySub(in), nil
}

func (x subscriptions) Get(ctx context.Context, corrID string) (store.Subscription, error) {
	if err := x.s.lock(ctx); err != nil {
		return store.Subscription{}, err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.subs[corrID]
	if !ok {
		return store.Subscription{}, fmt.Errorf("%w: subscription %s", store.ErrNotFound, corrID)
	}
	return copySub(cur), nil
}

func (x subscriptions) GetByKey(ctx context.Context, key string) (store.Subscription, error) {
	if err := x.s.lock(ctx); err != nil {
		return store.Subscription{}, err
	}
	defer x.s.mu.Unlock()
	corrID, ok := x.s.keys[key]
	if !ok {
		return store.Subscription{}, fmt.Errorf("%w: subscription key %s", store.ErrNotFound, key)
	}
	return copySub(x.s.subs[corrID]), nil
}

func (x subscriptions) List(ctx context.Context, states ...store.State) ([]store.Subscription, error) {
	if err := x.s.lock(ctx); err != nil {
		return nil, err
	}
	defer x.s.mu.Unlock()
	out := []store.Subscription{}
	for _, cur := range x.s.subs {
		if len(states) == 0 || slices.Contains(states, cur.State) {
			out = append(out, copySub(cur))
		}
	}
	slices.SortFunc(out, func(a, b store.Subscription) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.CorrID, b.CorrID))
	})
	return out, nil
}

func (x subscriptions) Update(ctx context.Context, next store.Subscription, transitionID string) (store.Subscription, error) {
	if transitionID == "" {
		return store.Subscription{}, fmt.Errorf("%w: update of %s without a transition ID", store.ErrInvalid, next.CorrID)
	}
	next = store.NormalizeSubscription(next)
	if err := x.s.lock(ctx); err != nil {
		return store.Subscription{}, err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.subs[next.CorrID]
	switch {
	case !ok:
		return store.Subscription{}, fmt.Errorf("%w: subscription %s", store.ErrNotFound, next.CorrID)
	case cur.Rev == next.Rev+1 && cur.LastTransitionID == transitionID:
		return copySub(cur), nil // this transition landed earlier
	case cur.Rev != next.Rev:
		return store.Subscription{}, fmt.Errorf("%w: subscription %s is at revision %d, not %d",
			store.ErrConflict, next.CorrID, cur.Rev, next.Rev)
	}
	if err := store.CheckImmutable(cur, next); err != nil {
		return store.Subscription{}, err
	}
	next.RequestBody = bytes.Clone(next.RequestBody)
	next.Rev, next.LastTransitionID, next.SchemaVersion = cur.Rev+1, transitionID, cur.SchemaVersion
	if cur.LastNotificationAt.After(next.LastNotificationAt) {
		next.LastNotificationAt = cur.LastNotificationAt // set by TouchNotification, never lowered
	}
	x.s.subs[next.CorrID] = next
	return copySub(next), nil
}

func (x subscriptions) TouchNotification(ctx context.Context, corrID string, at time.Time) error {
	at = store.Normalize(at)
	if err := x.s.lock(ctx); err != nil {
		return err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.subs[corrID]
	if !ok {
		return fmt.Errorf("%w: subscription %s", store.ErrNotFound, corrID)
	}
	if at.After(cur.LastNotificationAt) {
		cur.LastNotificationAt = at
		x.s.subs[corrID] = cur
	}
	return nil
}

func (x subscriptions) Delete(ctx context.Context, corrID string, rev int64) error {
	if err := x.s.lock(ctx); err != nil {
		return err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.subs[corrID]
	switch {
	case !ok:
		return nil
	case cur.Rev != rev:
		return fmt.Errorf("%w: subscription %s is at revision %d, not %d", store.ErrConflict, corrID, cur.Rev, rev)
	}
	delete(x.s.subs, corrID)
	delete(x.s.keys, cur.Key)
	return nil
}

type nbSubscriptions struct{ s *Store }

func (x nbSubscriptions) Create(ctx context.Context, in store.NBSubscription) (store.NBSubscription, error) {
	if in.ID == "" {
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription without ID", store.ErrInvalid)
	}
	in = normalizeNB(in)
	in.Rev = 1
	if err := x.s.lock(ctx); err != nil {
		return store.NBSubscription{}, err
	}
	defer x.s.mu.Unlock()
	if cur, ok := x.s.nb[in.ID]; ok {
		if cur.Rev == 1 && sameNB(cur, in) {
			return copyNB(cur), nil
		}
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s", store.ErrExists, in.ID)
	}
	x.s.nb[in.ID] = in
	return copyNB(in), nil
}

func (x nbSubscriptions) Get(ctx context.Context, id string) (store.NBSubscription, error) {
	if err := x.s.lock(ctx); err != nil {
		return store.NBSubscription{}, err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.nb[id]
	if !ok {
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s", store.ErrNotFound, id)
	}
	return copyNB(cur), nil
}

func (x nbSubscriptions) List(ctx context.Context) ([]store.NBSubscription, error) {
	if err := x.s.lock(ctx); err != nil {
		return nil, err
	}
	defer x.s.mu.Unlock()
	out := []store.NBSubscription{}
	for _, cur := range x.s.nb {
		out = append(out, copyNB(cur))
	}
	slices.SortFunc(out, func(a, b store.NBSubscription) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}

func (x nbSubscriptions) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	next = normalizeNB(next)
	if err := x.s.lock(ctx); err != nil {
		return store.NBSubscription{}, err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.nb[next.ID]
	switch {
	case !ok:
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s", store.ErrNotFound, next.ID)
	case cur.Rev != next.Rev:
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s is at revision %d, not %d",
			store.ErrConflict, next.ID, cur.Rev, next.Rev)
	case !cur.CreatedAt.Equal(next.CreatedAt):
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s: createdAt cannot change", store.ErrInvalid, next.ID)
	}
	next.Rev = cur.Rev + 1
	x.s.nb[next.ID] = next
	return copyNB(next), nil
}

func (x nbSubscriptions) Delete(ctx context.Context, id string, rev int64) error {
	if err := x.s.lock(ctx); err != nil {
		return err
	}
	defer x.s.mu.Unlock()
	cur, ok := x.s.nb[id]
	switch {
	case !ok:
		return nil
	case cur.Rev != rev:
		return fmt.Errorf("%w: northbound subscription %s is at revision %d, not %d", store.ErrConflict, id, cur.Rev, rev)
	}
	delete(x.s.nb, id)
	return nil
}

type meta struct{ s *Store }

func (x meta) Init(ctx context.Context, fresh store.Meta) (store.Meta, bool, error) {
	if fresh.Epoch == "" {
		return store.Meta{}, false, fmt.Errorf("%w: schema record without epoch", store.ErrInvalid)
	}
	if err := x.s.lock(ctx); err != nil {
		return store.Meta{}, false, err
	}
	defer x.s.mu.Unlock()
	if x.s.meta != nil {
		return *x.s.meta, false, nil
	}
	fresh.CreatedAt = store.Normalize(fresh.CreatedAt)
	x.s.meta = &fresh
	return fresh, true, nil
}

func copySub(s store.Subscription) store.Subscription {
	s.RequestBody = bytes.Clone(s.RequestBody)
	return s
}

func copyNB(s store.NBSubscription) store.NBSubscription {
	s.Body = bytes.Clone(s.Body)
	return s
}

func normalizeNB(s store.NBSubscription) store.NBSubscription {
	s = copyNB(s)
	s.CreatedAt = store.Normalize(s.CreatedAt)
	s.UpdatedAt = store.Normalize(s.UpdatedAt)
	return s
}

func sameNB(a, b store.NBSubscription) bool {
	return a.ID == b.ID && a.NotificationURI == b.NotificationURI && bytes.Equal(a.Body, b.Body) &&
		a.CreatedAt.Equal(b.CreatedAt) && a.UpdatedAt.Equal(b.UpdatedAt)
}
