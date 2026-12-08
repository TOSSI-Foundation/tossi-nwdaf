// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

// Collection prediction_pending: one document per prediction not judged yet
// (store.PendingPrediction), deleted once judged; a TTL index on made drops the ones never judged
// (no history for their period) after the history retention.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	collPending      = "prediction_pending"
	fieldPendingMade = "made"
	pendingTTLName   = "made_ttl"
)

type pendingDoc struct {
	ID          string            `bson:"_id"`
	Key         string            `bson:"key"`
	Series      string            `bson:"series"`
	Value       string            `bson:"value"`
	Model       string            `bson:"model"`
	Subject     map[string]string `bson:"subject"`
	Made        time.Time         `bson:"made"`
	ValidStart  time.Time         `bson:"validStart"`
	ValidEnd    time.Time         `bson:"validEnd"`
	Mean        float64           `bson:"mean"`
	AvgLo       float64           `bson:"avgLo"`
	AvgHi       float64           `bson:"avgHi"`
	HasInterval bool              `bson:"hasInterval"`
	// Added in the release candidate; documents written before have none: false, nil, 0.
	Shadow     bool            `bson:"shadow,omitempty"`
	Base       *pendingBaseDoc `bson:"base,omitempty"`
	Resolution float64         `bson:"resolution,omitempty"`
}

type pendingBaseDoc struct {
	Model       string  `bson:"model"`
	Mean        float64 `bson:"mean"`
	AvgLo       float64 `bson:"avgLo"`
	AvgHi       float64 `bson:"avgHi"`
	HasInterval bool    `bson:"hasInterval"`
}

type pending struct{ s *Store }

// PendingPredictions returns the prediction_pending collection.
func (s *Store) PendingPredictions() store.PendingPredictions { return pending{s} }

func (p pending) Put(ctx context.Context, ps []store.PendingPrediction) error {
	if len(ps) == 0 {
		return nil
	}
	models := make([]mongo.WriteModel, 0, len(ps))
	for _, x := range ps {
		if err := store.ValidatePendingPrediction(x); err != nil {
			return err
		}
		d := pendingDoc{
			ID: x.ID(), Key: x.Key, Series: x.Series, Value: x.Value, Model: x.Model, Subject: x.Subject,
			Made: store.Normalize(x.Made), ValidStart: store.Normalize(x.ValidStart), ValidEnd: store.Normalize(x.ValidEnd),
			Mean: x.Mean, AvgLo: x.AvgLo, AvgHi: x.AvgHi, HasInterval: x.HasInterval,
			Shadow: x.Shadow, Resolution: x.Resolution,
		}
		if b := x.Base; b != nil {
			d.Base = &pendingBaseDoc{Model: b.Model, Mean: b.Mean, AvgLo: b.AvgLo, AvgHi: b.AvgHi, HasInterval: b.HasInterval}
		}
		models = append(models, mongo.NewReplaceOneModel().SetFilter(bson.D{{Key: fieldID, Value: d.ID}}).SetReplacement(d).SetUpsert(true))
	}
	err, _ := p.s.runWrite(ctx, "pending.put", func(ctx context.Context) error {
		cols, ctx, cancel, err := p.s.begin(ctx)
		if err != nil {
			return err
		}
		defer cancel()
		_, err = cols.pend.BulkWrite(ctx, models)
		return err
	})
	if err != nil && !errors.Is(err, store.ErrUnavailable) {
		return fmt.Errorf("%w: %s write: %v", store.ErrUnavailable, collPending, err)
	}
	return err
}

func (p pending) Delete(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	err, _ := p.s.runWrite(ctx, "pending.delete", func(ctx context.Context) error {
		cols, ctx, cancel, err := p.s.begin(ctx)
		if err != nil {
			return err
		}
		defer cancel()
		_, err = cols.pend.DeleteMany(ctx, bson.D{{Key: fieldID, Value: bson.D{{Key: "$in", Value: ids}}}})
		return err
	})
	if err != nil && !errors.Is(err, store.ErrUnavailable) {
		return fmt.Errorf("%w: %s delete: %v", store.ErrUnavailable, collPending, err)
	}
	return err
}

func (p pending) All(ctx context.Context) ([]store.PendingPrediction, error) {
	cols, ctx, cancel, err := p.s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	cur, err := cols.pend.Find(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("%w: %s read: %v", store.ErrUnavailable, collPending, err)
	}
	defer func() { _ = cur.Close(context.Background()) }()
	var out []store.PendingPrediction
	for cur.Next(ctx) {
		var d pendingDoc
		if err := cur.Decode(&d); err != nil {
			return nil, fmt.Errorf("%s: %w", collPending, err)
		}
		x := store.PendingPrediction{
			Key: d.Key, Series: d.Series, Value: d.Value, Model: d.Model, Subject: d.Subject,
			Made: d.Made.UTC(), ValidStart: d.ValidStart.UTC(), ValidEnd: d.ValidEnd.UTC(),
			Mean: d.Mean, AvgLo: d.AvgLo, AvgHi: d.AvgHi, HasInterval: d.HasInterval,
			Shadow: d.Shadow, Resolution: d.Resolution,
		}
		if b := d.Base; b != nil {
			x.Base = &store.PendingBase{Model: b.Model, Mean: b.Mean, AvgLo: b.AvgLo, AvgHi: b.AvgHi, HasInterval: b.HasInterval}
		}
		if store.ValidatePendingPrediction(x) == nil {
			out = append(out, x)
		}
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("%w: %s read: %v", store.ErrUnavailable, collPending, err)
	}
	return out, nil
}
