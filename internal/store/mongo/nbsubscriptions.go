// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type nbSubscriptions struct{ s *Store }

func normalizeNB(s store.NBSubscription) store.NBSubscription {
	s.CreatedAt = store.Normalize(s.CreatedAt)
	s.UpdatedAt = store.Normalize(s.UpdatedAt)
	return s
}

func sameNB(a, b store.NBSubscription) bool {
	return a.ID == b.ID && a.NotificationURI == b.NotificationURI && bytes.Equal(a.Body, b.Body) &&
		a.CreatedAt.Equal(b.CreatedAt) && a.UpdatedAt.Equal(b.UpdatedAt)
}

func (x nbSubscriptions) Create(ctx context.Context, in store.NBSubscription) (store.NBSubscription, error) {
	if in.ID == "" {
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription without ID", store.ErrInvalid)
	}
	in = normalizeNB(in)
	in.Rev = 1
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.NBSubscription{}, err
	}
	defer cancel()
	op := "create northbound subscription " + in.ID
	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		_, e := cols.nb.InsertOne(ctx, in)
		return e
	})
	if werr == nil {
		return in, nil
	}
	if Classify(werr) != store.Duplicate && !uncertain && Classify(werr) != store.Transient {
		return store.NBSubscription{}, readFailure(op, werr)
	}
	var cur store.NBSubscription
	rerr := x.s.readBack(ctx, op, func(ctx context.Context) error {
		return findOne(ctx, cols.nb, bson.D{{Key: fieldID, Value: in.ID}}, &cur)
	})
	switch {
	case rerr == nil && cur.Rev == 1 && sameNB(cur, in):
		return cur, nil
	case rerr == nil:
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s", store.ErrExists, in.ID)
	case errors.Is(rerr, mongodriver.ErrNoDocuments):
		return store.NBSubscription{}, writeFailure(op, werr, uncertain || Classify(werr) == store.Duplicate, nil)
	}
	return store.NBSubscription{}, writeFailure(op, werr, true, rerr)
}

func (x nbSubscriptions) Get(ctx context.Context, id string) (store.NBSubscription, error) {
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.NBSubscription{}, err
	}
	defer cancel()
	var out store.NBSubscription
	err = x.s.read(ctx, "get northbound subscription "+id, func(ctx context.Context) error {
		return findOne(ctx, cols.nb, bson.D{{Key: fieldID, Value: id}}, &out)
	})
	return out, err
}

func (x nbSubscriptions) List(ctx context.Context) ([]store.NBSubscription, error) {
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "createdAt", Value: 1}, {Key: fieldID, Value: 1}})
	out := []store.NBSubscription{}
	err = x.s.read(ctx, "list northbound subscriptions", func(ctx context.Context) error {
		out = out[:0]
		return findAll(ctx, cols.nb, bson.D{}, opts, &out)
	})
	return out, err
}

// Update compares and sets the revision. Without a transition ID, a repeat after an
// unknown outcome reports ErrConflict and the caller reads again.
func (x nbSubscriptions) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	next = normalizeNB(next)
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.NBSubscription{}, err
	}
	defer cancel()
	op := "update northbound subscription " + next.ID
	var cur store.NBSubscription
	err = x.s.read(ctx, op, func(ctx context.Context) error {
		return findOne(ctx, cols.nb, bson.D{{Key: fieldID, Value: next.ID}}, &cur)
	})
	switch {
	case err != nil:
		return store.NBSubscription{}, err
	case cur.Rev != next.Rev:
		return store.NBSubscription{}, conflict(next.ID, cur.Rev, next.Rev)
	case !cur.CreatedAt.Equal(next.CreatedAt):
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s: createdAt cannot change", store.ErrInvalid, next.ID)
	}
	want := next
	want.Rev = cur.Rev + 1
	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		res, e := cols.nb.ReplaceOne(ctx, bson.D{{Key: fieldID, Value: next.ID}, {Key: fieldRev, Value: next.Rev}}, want)
		if e == nil && res.MatchedCount == 0 {
			return errNoMatch
		}
		return e
	})
	switch {
	case werr == nil:
		return want, nil
	case errors.Is(werr, errNoMatch):
		return store.NBSubscription{}, fmt.Errorf("%w: northbound subscription %s changed concurrently", store.ErrConflict, next.ID)
	}
	return store.NBSubscription{}, writeFailure(op, werr, uncertain, nil)
}

func (x nbSubscriptions) Delete(ctx context.Context, id string, rev int64) error {
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	op := "delete northbound subscription " + id
	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		res, e := cols.nb.DeleteOne(ctx, bson.D{{Key: fieldID, Value: id}, {Key: fieldRev, Value: rev}})
		if e == nil && res.DeletedCount == 0 {
			return errNoMatch
		}
		return e
	})
	if werr == nil {
		return nil
	}
	var after store.NBSubscription
	rerr := x.s.readBack(ctx, op, func(ctx context.Context) error {
		return findOne(ctx, cols.nb, bson.D{{Key: fieldID, Value: id}}, &after)
	})
	switch {
	case errors.Is(rerr, mongodriver.ErrNoDocuments):
		return nil
	case rerr != nil:
		return writeFailure(op, werr, uncertain, rerr)
	case after.Rev != rev || errors.Is(werr, errNoMatch):
		return conflict(id, after.Rev, rev)
	}
	return writeFailure(op, werr, uncertain, nil)
}
