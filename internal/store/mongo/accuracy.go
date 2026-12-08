// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

// Collection prediction_accuracy: one document per model key, model and horizon bucket
// (store.AccuracyGroup), replaced at each evaluation; a TTL index on updated drops the groups not
// evaluated within the history retention.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	collAccuracy         = "prediction_accuracy"
	fieldAccuracyUpdated = "updated"
	accuracyTTLName      = "updated_ttl"
)

type accuracyOutcomeDoc struct {
	Correct bool          `bson:"c"`
	AbsErr  float64       `bson:"e"`
	At      time.Time     `bson:"t,omitempty"`
	Pair    *accuracyPair `bson:"p,omitempty"`
}

// accuracyPair is store.AccuracyPair (absent in older documents).
type accuracyPair struct {
	DIS  float64 `bson:"dis"`
	DAE  float64 `bson:"dae"`
	Base bool    `bson:"bc"`
}

type accuracyDoc struct {
	ID       string               `bson:"_id"`
	Key      string               `bson:"key"`
	Model    string               `bson:"model"`
	Bucket   int64                `bson:"bucketSec"`
	Outcomes []accuracyOutcomeDoc `bson:"outcomes"`
	Updated  time.Time            `bson:"updated"`
}

type accuracy struct{ s *Store }

// Accuracy returns the prediction_accuracy collection.
func (s *Store) Accuracy() store.Accuracy { return accuracy{s} }

func (a accuracy) Put(ctx context.Context, g store.AccuracyGroup) error {
	if err := store.ValidateAccuracyGroup(g); err != nil {
		return err
	}
	d := accuracyDoc{
		ID: store.AccuracyID(g.Key, g.Model, g.Bucket), Key: g.Key, Model: g.Model,
		Bucket: int64(g.Bucket / time.Second), Updated: store.Normalize(g.Updated),
	}
	for _, o := range g.Outcomes {
		od := accuracyOutcomeDoc{Correct: o.Correct, AbsErr: o.AbsErr, At: o.At.UTC()}
		if o.Pair != nil {
			od.Pair = &accuracyPair{DIS: o.Pair.DIS, DAE: o.Pair.DAE, Base: o.Pair.BaseCorrect}
		}
		d.Outcomes = append(d.Outcomes, od)
	}
	err, _ := a.s.runWrite(ctx, "accuracy.put", func(ctx context.Context) error {
		cols, ctx, cancel, err := a.s.begin(ctx)
		if err != nil {
			return err
		}
		defer cancel()
		_, err = cols.acc.ReplaceOne(ctx, bson.D{{Key: "_id", Value: d.ID}}, d, options.Replace().SetUpsert(true))
		return err
	})
	if err != nil && !errors.Is(err, store.ErrUnavailable) {
		return fmt.Errorf("%w: %s write: %v", store.ErrUnavailable, collAccuracy, err)
	}
	return err
}

func (a accuracy) All(ctx context.Context) ([]store.AccuracyGroup, error) {
	cols, ctx, cancel, err := a.s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	cur, err := cols.acc.Find(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("%w: %s read: %v", store.ErrUnavailable, collAccuracy, err)
	}
	defer func() { _ = cur.Close(context.Background()) }()
	var out []store.AccuracyGroup
	for cur.Next(ctx) {
		var d accuracyDoc
		if err := cur.Decode(&d); err != nil {
			return nil, fmt.Errorf("%s: %w", collAccuracy, err)
		}
		g := store.AccuracyGroup{Key: d.Key, Model: d.Model, Bucket: time.Duration(d.Bucket) * time.Second, Updated: d.Updated.UTC()}
		for _, o := range d.Outcomes {
			out := store.AccuracyOutcome{Correct: o.Correct, AbsErr: o.AbsErr, At: o.At}
			if o.Pair != nil {
				out.Pair = &store.AccuracyPair{DIS: o.Pair.DIS, DAE: o.Pair.DAE, BaseCorrect: o.Pair.Base}
			}
			g.Outcomes = append(g.Outcomes, out)
		}
		if store.ValidateAccuracyGroup(g) == nil {
			out = append(out, g)
		}
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("%w: %s read: %v", store.ErrUnavailable, collAccuracy, err)
	}
	return out, nil
}
