// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type subscriptions struct{ s *Store }

// Create writes only once the unique key index is confirmed (unique.go), and confirms it
// again before it reports success: the index being there after the write proves that no
// other record holds the key, even if the set was reset while the write was under way.
func (x subscriptions) Create(ctx context.Context, in store.Subscription) (store.Subscription, error) {
	if err := store.ValidateCreate(in); err != nil {
		return store.Subscription{}, err
	}
	in = store.NormalizeSubscription(in)
	in.Rev, in.LastTransitionID, in.SchemaVersion = 1, "", store.SchemaVersion
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.Subscription{}, err
	}
	defer cancel()
	if err = x.s.confirmUniqueKey(ctx, cols); err != nil {
		return store.Subscription{}, err // nothing written
	}
	out, err := x.create(ctx, cols, in)
	if err != nil {
		return out, err
	}
	if err = x.s.confirmUniqueKey(ctx, cols); err != nil {
		return store.Subscription{}, fmt.Errorf("%w: create subscription %s: stored, but the unique key index could not be confirmed afterwards (%v)",
			store.ErrUnknownOutcome, in.CorrID, err)
	}
	return out, nil
}

func (x subscriptions) create(ctx context.Context, cols *collections, in store.Subscription) (store.Subscription, error) {
	werr, uncertain := x.s.runWrite(ctx, "create subscription", func(ctx context.Context) error {
		_, e := cols.subs.InsertOne(ctx, in)
		return e
	})
	if werr == nil {
		return in, nil
	}
	if Classify(werr) != store.Duplicate && !uncertain && Classify(werr) != store.Transient {
		return store.Subscription{}, readFailure("create subscription", werr)
	}
	// Duplicate key, or an outcome to verify: read back by identity, then by key.
	var cur store.Subscription
	rerr := x.s.readBack(ctx, "create subscription", func(ctx context.Context) error {
		return findOne(ctx, cols.subs, bson.D{{Key: fieldID, Value: in.CorrID}}, &cur)
	})
	switch {
	case rerr == nil && cur.Rev == 1 && store.SameCreate(cur, in):
		return cur, nil // this Create, or an earlier attempt of it, is stored
	case rerr == nil:
		return store.Subscription{}, fmt.Errorf("%w: corrId %s", store.ErrExists, in.CorrID)
	case !errors.Is(rerr, mongodriver.ErrNoDocuments):
		return store.Subscription{}, writeFailure("create subscription", werr, true, rerr)
	}
	var holder store.Subscription
	rerr = x.s.readBack(ctx, "create subscription", func(ctx context.Context) error {
		return findOne(ctx, cols.subs, bson.D{{Key: "key", Value: in.Key}}, &holder)
	})
	switch {
	case rerr == nil:
		return store.Subscription{}, &store.ExistsError{Key: in.Key, CorrID: holder.CorrID}
	case !errors.Is(rerr, mongodriver.ErrNoDocuments):
		return store.Subscription{}, writeFailure("create subscription", werr, true, rerr)
	case Classify(werr) == store.Duplicate:
		// The conflicting document is not visible to a majority read yet.
		return store.Subscription{}, writeFailure("create subscription", werr, true, nil)
	}
	return store.Subscription{}, writeFailure("create subscription", werr, uncertain, nil)
}

func (x subscriptions) Get(ctx context.Context, corrID string) (store.Subscription, error) {
	return x.getBy(ctx, "get subscription "+corrID, bson.D{{Key: fieldID, Value: corrID}})
}

// GetByKey returns the subscription holding key. While the unique key index is missing,
// duplicates written behind the store's back are possible; GetByKey then refuses
// rather than return one of them, and changes nothing.
func (x subscriptions) GetByKey(ctx context.Context, key string) (store.Subscription, error) {
	op := "get subscription by key " + key
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.Subscription{}, err
	}
	defer cancel()
	var found []store.Subscription
	err = x.s.read(ctx, op, func(ctx context.Context) error {
		found = nil
		return findAll(ctx, cols.subs, bson.D{{Key: "key", Value: key}}, options.Find().SetLimit(2), &found)
	})
	switch {
	case err != nil:
		return store.Subscription{}, err
	case len(found) == 0:
		return store.Subscription{}, fmt.Errorf("%w: %s", store.ErrNotFound, op)
	case len(found) > 1:
		return store.Subscription{}, fmt.Errorf("%w: %s: the key is held by more than one record (%s, %s); "+
			"the unique key index is missing and duplicates are not resolved automatically",
			store.ErrUnavailable, op, found[0].CorrID, found[1].CorrID)
	}
	return found[0], nil
}

func (x subscriptions) getBy(ctx context.Context, op string, filter bson.D) (store.Subscription, error) {
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.Subscription{}, err
	}
	defer cancel()
	var out store.Subscription
	err = x.s.read(ctx, op, func(ctx context.Context) error { return findOne(ctx, cols.subs, filter, &out) })
	return out, err
}

func (x subscriptions) List(ctx context.Context, states ...store.State) ([]store.Subscription, error) {
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	filter := bson.D{}
	if len(states) > 0 {
		filter = bson.D{{Key: "state", Value: bson.D{{Key: "$in", Value: states}}}}
	}
	opts := options.Find().SetSort(bson.D{{Key: "createdAt", Value: 1}, {Key: fieldID, Value: 1}})
	out := []store.Subscription{}
	err = x.s.read(ctx, "list subscriptions", func(ctx context.Context) error {
		out = out[:0]
		return findAll(ctx, cols.subs, filter, opts, &out)
	})
	return out, err
}

func (x subscriptions) Update(ctx context.Context, next store.Subscription, transitionID string) (store.Subscription, error) {
	if transitionID == "" {
		return store.Subscription{}, fmt.Errorf("%w: update of %s without a transition ID", store.ErrInvalid, next.CorrID)
	}
	next = store.NormalizeSubscription(next)
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.Subscription{}, err
	}
	defer cancel()
	op := "update subscription " + next.CorrID

	// The immutable fields never change after Create, so checking them on a read is
	// race-free; the write itself is a compare-and-set on the revision.
	cur, err := x.getBy(ctx, op, bson.D{{Key: fieldID, Value: next.CorrID}})
	switch {
	case err != nil:
		return store.Subscription{}, err
	case cur.Rev == next.Rev+1 && cur.LastTransitionID == transitionID:
		return cur, nil // this transition landed earlier
	case cur.Rev != next.Rev:
		return store.Subscription{}, conflict(next.CorrID, cur.Rev, next.Rev)
	}
	if err := store.CheckImmutable(cur, next); err != nil {
		return store.Subscription{}, err
	}
	want := next
	want.Rev, want.LastTransitionID, want.SchemaVersion = cur.Rev+1, transitionID, cur.SchemaVersion
	if cur.LastNotificationAt.After(want.LastNotificationAt) {
		want.LastNotificationAt = cur.LastNotificationAt
	}
	update, uerr := subscriptionUpdate(want)
	if uerr != nil {
		return store.Subscription{}, fmt.Errorf("%s: %w", op, uerr)
	}

	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		res, e := cols.subs.UpdateOne(ctx, bson.D{{Key: fieldID, Value: next.CorrID}, {Key: fieldRev, Value: next.Rev}}, update)
		if e == nil && res.MatchedCount == 0 {
			return errNoMatch
		}
		return e
	})
	if werr == nil {
		return want, nil
	}
	var after store.Subscription
	rerr := x.s.readBack(ctx, op, func(ctx context.Context) error {
		return findOne(ctx, cols.subs, bson.D{{Key: fieldID, Value: next.CorrID}}, &after)
	})
	switch {
	case errors.Is(rerr, mongodriver.ErrNoDocuments):
		return store.Subscription{}, fmt.Errorf("%w: subscription %s", store.ErrNotFound, next.CorrID)
	case rerr != nil:
		return store.Subscription{}, writeFailure(op, werr, uncertain, rerr)
	case after.Rev == want.Rev && after.LastTransitionID == transitionID:
		return after, nil // applied by an attempt whose acknowledgement was lost
	case uncertain && errors.Is(werr, errNoMatch) && after.Rev == next.Rev:
		// An earlier attempt may have landed (the retry's filter no longer matched) without a
		// majority read seeing it yet: not a definite conflict.
		return store.Subscription{}, writeFailure(op, werr, true, nil)
	case after.Rev != next.Rev || errors.Is(werr, errNoMatch):
		return store.Subscription{}, conflict(next.CorrID, after.Rev, next.Rev)
	}
	return store.Subscription{}, writeFailure(op, werr, uncertain, nil)
}

func (x subscriptions) TouchNotification(ctx context.Context, corrID string, at time.Time) error {
	at = store.Normalize(at)
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	op := "touch subscription " + corrID
	// $max is idempotent and leaves the revision alone.
	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		res, e := cols.subs.UpdateOne(ctx, bson.D{{Key: fieldID, Value: corrID}},
			bson.D{{Key: "$max", Value: bson.D{{Key: fieldLastNotificationAt, Value: at}}}})
		if e == nil && res.MatchedCount == 0 {
			return errNoMatch
		}
		return e
	})
	switch {
	case werr == nil:
		return nil
	case errors.Is(werr, errNoMatch):
		return fmt.Errorf("%w: subscription %s", store.ErrNotFound, corrID)
	}
	return writeFailure(op, werr, uncertain, nil)
}

func (x subscriptions) Delete(ctx context.Context, corrID string, rev int64) error {
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	op := "delete subscription " + corrID
	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		res, e := cols.subs.DeleteOne(ctx, bson.D{{Key: fieldID, Value: corrID}, {Key: fieldRev, Value: rev}})
		if e == nil && res.DeletedCount == 0 {
			return errNoMatch
		}
		return e
	})
	if werr == nil {
		return nil
	}
	var after store.Subscription
	rerr := x.s.readBack(ctx, op, func(ctx context.Context) error {
		return findOne(ctx, cols.subs, bson.D{{Key: fieldID, Value: corrID}}, &after)
	})
	switch {
	case errors.Is(rerr, mongodriver.ErrNoDocuments):
		return nil // gone: deleted now, by an earlier attempt, or never there
	case rerr != nil:
		return writeFailure(op, werr, uncertain, rerr)
	case uncertain && errors.Is(werr, errNoMatch) && after.Rev == rev:
		// As in Update: an earlier attempt may have deleted it, not yet visible to a majority read.
		return writeFailure(op, werr, true, nil)
	case after.Rev != rev || errors.Is(werr, errNoMatch):
		return conflict(corrID, after.Rev, rev)
	}
	return writeFailure(op, werr, uncertain, nil)
}

func conflict(id string, stored, want int64) error {
	return fmt.Errorf("%w: %s is at revision %d, not %d", store.ErrConflict, id, stored, want)
}

func findOne(ctx context.Context, c *mongodriver.Collection, filter bson.D, out any) error {
	return c.FindOne(ctx, filter).Decode(out)
}

func findAll[T any](ctx context.Context, c *mongodriver.Collection, filter bson.D, opts *options.FindOptionsBuilder, out *[]T) error {
	cur, err := c.Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	return cur.All(ctx, out)
}

// fieldLastNotificationAt only grows: TouchNotification sets it with $max and leaves the
// revision alone, so Update must not write an older value over it.
const fieldLastNotificationAt = "lastNotificationAt"

// optionalSubscriptionFields are the omitempty fields of store.Subscription, which an update
// removes when the new state leaves them empty.
var optionalSubscriptionFields = func() []string {
	var out []string
	t := reflect.TypeOf(store.Subscription{})
	for i := 0; i < t.NumField(); i++ {
		name, opts, _ := strings.Cut(t.Field(i).Tag.Get("bson"), ",")
		if strings.Contains(","+opts+",", ",omitempty,") && name != fieldLastNotificationAt {
			out = append(out, name)
		}
	}
	return out
}()

// subscriptionUpdate is the update document that makes a record equal to want, as a
// replacement would, except that lastNotificationAt is only raised ($max): a
// TouchNotification between Update's read and its write is kept (store.Subscriptions).
func subscriptionUpdate(want store.Subscription) (bson.D, error) {
	raw, err := bson.Marshal(want)
	if err != nil {
		return nil, err
	}
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	present := map[string]bool{}
	var set bson.D
	for _, e := range doc {
		present[e.Key] = true
		if e.Key != fieldID && e.Key != fieldLastNotificationAt {
			set = append(set, e)
		}
	}
	update := bson.D{{Key: "$set", Value: set}}
	var unset bson.D
	for _, name := range optionalSubscriptionFields {
		if !present[name] {
			unset = append(unset, bson.E{Key: name, Value: ""})
		}
	}
	if len(unset) > 0 {
		update = append(update, bson.E{Key: "$unset", Value: unset})
	}
	if present[fieldLastNotificationAt] {
		update = append(update, bson.E{Key: "$max", Value: bson.D{{Key: fieldLastNotificationAt, Value: want.LastNotificationAt}}})
	}
	return update, nil
}
