// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Observer receives the store's metrics: nwdaf_mongodb_up,
// nwdaf_store_operations_total{op,result}, nwdaf_store_retries_total{op} and
// nwdaf_store_operation_seconds{op}. The op label is one of a fixed set of names (opKinds),
// never a record identity.
type Observer interface {
	SetMongoUp(up bool)
	ObserveStoreOperation(op, result string, d time.Duration)
	ObserveStoreRetry(op string)
}

// opKinds maps the start of an operation's description to its metric name, longest first.
var opKinds = []struct{ prefix, kind string }{
	{"get subscription by key", "subscription_get_by_key"},
	{"get subscription", "subscription_get"},
	{"create subscription", "subscription_create"},
	{"list subscriptions", "subscription_list"},
	{"update subscription", "subscription_update"},
	{"touch subscription", "subscription_touch"},
	{"delete subscription", "subscription_delete"},
	{"create northbound subscription", "nb_subscription_create"},
	{"get northbound subscription", "nb_subscription_get"},
	{"list northbound subscriptions", "nb_subscription_list"},
	{"update northbound subscription", "nb_subscription_update"},
	{"delete northbound subscription", "nb_subscription_delete"},
	{"initialise schema record", "meta_init"},
	{"check the unique key index", "unique_key_check"},
}

// kindOf returns the metric name of an operation description.
func kindOf(op string) string {
	for _, k := range opKinds {
		if strings.HasPrefix(op, k.prefix) {
			return k.kind
		}
	}
	return "other"
}

// resultOf maps a store call's error to the result label.
func resultOf(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, store.ErrUnknownOutcome):
		return "unknown_outcome"
	case errors.Is(err, store.ErrUnavailable):
		return "unavailable"
	case errors.Is(err, store.ErrNotFound):
		return "not_found"
	case errors.Is(err, store.ErrExists):
		return "exists"
	case errors.Is(err, store.ErrConflict):
		return "conflict"
	case errors.Is(err, store.ErrInvalid):
		return "invalid"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "cancelled"
	}
	return "error"
}

// observe records one public call; use as defer s.observe("kind", time.Now())(&err).
func (s *Store) observe(kind string, start time.Time) func(*error) {
	return func(err *error) {
		if s.opts.Observer != nil {
			s.opts.Observer.ObserveStoreOperation(kind, resultOf(*err), time.Since(start))
		}
	}
}

func (s *Store) retried(op string) {
	if s.opts.Observer != nil {
		s.opts.Observer.ObserveStoreRetry(kindOf(op))
	}
}

// contact records a round trip that reached a usable primary (a connection, a probe or
// an index check), for readiness, and the state of nwdaf_mongodb_up.
func (s *Store) contact(up bool) {
	if up {
		s.lastContact.Store(s.opts.Clock.Now().UnixNano())
	}
	if s.opts.Observer != nil {
		s.opts.Observer.SetMongoUp(up)
	}
}

// LastContact returns when the store last reached a usable primary, or the zero time if it
// never has. Readiness uses it with readiness.mongoLossTolerance: it does not
// change while the client is replaced.
func (s *Store) LastContact() time.Time {
	if n := s.lastContact.Load(); n != 0 {
		return time.Unix(0, n)
	}
	return time.Time{}
}

// Wrappers that time every public call; the implementations call each other directly, so
// a call is counted once.

type observedSubscriptions struct{ subscriptions }

func (x observedSubscriptions) Create(ctx context.Context, in store.Subscription) (out store.Subscription, err error) {
	defer x.s.observe("subscription_create", time.Now())(&err)
	return x.subscriptions.Create(ctx, in)
}

func (x observedSubscriptions) Get(ctx context.Context, corrID string) (out store.Subscription, err error) {
	defer x.s.observe("subscription_get", time.Now())(&err)
	return x.subscriptions.Get(ctx, corrID)
}

func (x observedSubscriptions) GetByKey(ctx context.Context, key string) (out store.Subscription, err error) {
	defer x.s.observe("subscription_get_by_key", time.Now())(&err)
	return x.subscriptions.GetByKey(ctx, key)
}

func (x observedSubscriptions) List(ctx context.Context, states ...store.State) (out []store.Subscription, err error) {
	defer x.s.observe("subscription_list", time.Now())(&err)
	return x.subscriptions.List(ctx, states...)
}

func (x observedSubscriptions) Update(ctx context.Context, next store.Subscription, transitionID string) (out store.Subscription, err error) {
	defer x.s.observe("subscription_update", time.Now())(&err)
	return x.subscriptions.Update(ctx, next, transitionID)
}

func (x observedSubscriptions) TouchNotification(ctx context.Context, corrID string, at time.Time) (err error) {
	defer x.s.observe("subscription_touch", time.Now())(&err)
	return x.subscriptions.TouchNotification(ctx, corrID, at)
}

func (x observedSubscriptions) Delete(ctx context.Context, corrID string, rev int64) (err error) {
	defer x.s.observe("subscription_delete", time.Now())(&err)
	return x.subscriptions.Delete(ctx, corrID, rev)
}

type observedNBSubscriptions struct{ nbSubscriptions }

func (x observedNBSubscriptions) Create(ctx context.Context, in store.NBSubscription) (out store.NBSubscription, err error) {
	defer x.s.observe("nb_subscription_create", time.Now())(&err)
	return x.nbSubscriptions.Create(ctx, in)
}

func (x observedNBSubscriptions) Get(ctx context.Context, id string) (out store.NBSubscription, err error) {
	defer x.s.observe("nb_subscription_get", time.Now())(&err)
	return x.nbSubscriptions.Get(ctx, id)
}

func (x observedNBSubscriptions) List(ctx context.Context) (out []store.NBSubscription, err error) {
	defer x.s.observe("nb_subscription_list", time.Now())(&err)
	return x.nbSubscriptions.List(ctx)
}

func (x observedNBSubscriptions) Update(ctx context.Context, next store.NBSubscription) (out store.NBSubscription, err error) {
	defer x.s.observe("nb_subscription_update", time.Now())(&err)
	return x.nbSubscriptions.Update(ctx, next)
}

func (x observedNBSubscriptions) Delete(ctx context.Context, id string, rev int64) (err error) {
	defer x.s.observe("nb_subscription_delete", time.Now())(&err)
	return x.nbSubscriptions.Delete(ctx, id, rev)
}

type observedMeta struct{ meta }

func (x observedMeta) Init(ctx context.Context, fresh store.Meta) (stored store.Meta, created bool, err error) {
	defer x.s.observe("meta_init", time.Now())(&err)
	return x.meta.Init(ctx, fresh)
}
