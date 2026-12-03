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

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// metaID is the _id of the schema record.
const metaID = "schema"

type meta struct{ s *Store }

// Init upserts the schema record with $setOnInsert. created comes from the upsert result
// when the write was acknowledged, and otherwise from the epoch read back, which is
// random per call: it stays right when the acknowledgement of the upsert was lost and a
// repeat found the record already there.
//
// Errors follow the store contract: ErrUnavailable only when this call changed
// nothing (refused, or the record already existed), ErrUnknownOutcome when an attempt may
// have created the record and the read cannot tell. No error matches both.
func (x meta) Init(ctx context.Context, fresh store.Meta) (store.Meta, bool, error) {
	if fresh.Epoch == "" {
		return store.Meta{}, false, fmt.Errorf("%w: schema record without epoch", store.ErrInvalid)
	}
	fresh.CreatedAt = store.Normalize(fresh.CreatedAt)
	cols, ctx, cancel, err := x.s.begin(ctx)
	if err != nil {
		return store.Meta{}, false, err
	}
	defer cancel()
	op := "initialise schema record"
	var upserted bool
	werr, uncertain := x.s.runWrite(ctx, op, func(ctx context.Context) error {
		res, e := cols.met.UpdateOne(ctx, bson.D{{Key: fieldID, Value: metaID}},
			bson.D{{Key: "$setOnInsert", Value: fresh}}, options.UpdateOne().SetUpsert(true))
		if e == nil {
			upserted = res.UpsertedCount == 1
		}
		return e
	})
	switch {
	case werr == nil && upserted:
		// This attempt inserted the record.
		x.s.kickIndexes()
		return fresh, true, nil
	case werr != nil && Classify(werr) != store.Duplicate && !uncertain && Classify(werr) != store.Transient:
		return store.Meta{}, false, readFailure(op, werr) // refused: nothing written
	}
	// The record exists (the upsert matched it, or a concurrent upsert won the _id) or may
	// exist (an attempt's outcome is unknown): read it to learn whose it is.
	var stored store.Meta
	rerr := x.s.readBackRetry(ctx, op, func(ctx context.Context) error {
		return findOne(ctx, cols.met, bson.D{{Key: fieldID, Value: metaID}}, &stored)
	})
	switch {
	case rerr == nil:
	case uncertain:
		cause := werr
		if cause == nil {
			cause = errors.New("an earlier attempt may have created the schema record")
		}
		if errors.Is(rerr, mongodriver.ErrNoDocuments) {
			rerr = nil // not visible yet; the attempt may still land
		}
		return store.Meta{}, false, writeFailure(op, cause, true, rerr)
	case errors.Is(rerr, mongodriver.ErrNoDocuments):
		return store.Meta{}, false, fmt.Errorf("%w: %s: schema record not found after the upsert", store.ErrUnavailable, op)
	default:
		return store.Meta{}, false, readFailure(op, rerr) // this call changed nothing
	}
	created := stored.Epoch == fresh.Epoch
	if created {
		// A new schema record means a new or reset store: check the indexes now.
		x.s.kickIndexes()
	}
	return stored, created, nil
}
