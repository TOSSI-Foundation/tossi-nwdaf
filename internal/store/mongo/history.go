// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

// Collection agg_series: the historical aggregates (store.History). A point's _id is its series,
// subject key and start, so a repeated Put replaces it. A TTL index on start deletes points after
// Options.HistoryRetention; mongoapi.IndexSpec cannot express a TTL, so that index is managed
// here with the driver, and an existing one with another expiry is adjusted with collMod.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	collHistory       = "agg_series"
	fieldHistoryKey   = "key"
	fieldHistoryStart = "start"
	historyTTLName    = "start_ttl"

	// DefaultHistoryRetention is the retention of history points (35 days).
	DefaultHistoryRetention = 35 * 24 * time.Hour
)

type historyDoc struct {
	ID       string             `bson:"_id"`
	Series   string             `bson:"series"`
	Key      string             `bson:"key"`
	Subject  map[string]string  `bson:"subject"`
	Start    time.Time          `bson:"start"`
	Interval int64              `bson:"intervalSec"`
	Values   map[string]float64 `bson:"values"`
}

func historyID(series, key string, start time.Time) string {
	return series + "|" + key + "|" + strconv.FormatInt(start.UnixMilli(), 10)
}

func toHistoryDoc(p store.HistoryPoint) historyDoc {
	start := store.Normalize(p.Start)
	key := p.Key()
	return historyDoc{
		ID: historyID(p.Series, key, start), Series: p.Series, Key: key, Subject: p.Subject,
		Start: start, Interval: int64(p.Interval / time.Second), Values: p.Values,
	}
}

func (d historyDoc) point() store.HistoryPoint {
	return store.HistoryPoint{
		Series: d.Series, Subject: d.Subject, Start: d.Start.UTC(),
		Interval: time.Duration(d.Interval) * time.Second, Values: d.Values,
	}
}

type history struct{ s *Store }

// History returns the agg_series collection.
func (s *Store) History() store.History { return history{s} }

func (h history) Put(ctx context.Context, points []store.HistoryPoint) error {
	if len(points) == 0 {
		return nil
	}
	models := make([]mongodriver.WriteModel, 0, len(points))
	for _, p := range points {
		if err := store.ValidateHistoryPoint(p); err != nil {
			return err
		}
		d := toHistoryDoc(p)
		models = append(models, mongodriver.NewReplaceOneModel().SetFilter(bson.D{{Key: "_id", Value: d.ID}}).
			SetReplacement(d).SetUpsert(true))
	}
	// Idempotent, so an unknown outcome is simply retried.
	err, _ := h.s.runWrite(ctx, "history.put", func(ctx context.Context) error {
		cols, ctx, cancel, err := h.s.begin(ctx)
		if err != nil {
			return err
		}
		defer cancel()
		_, err = cols.hist.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
		return err
	})
	if err != nil && !errors.Is(err, store.ErrUnavailable) {
		return fmt.Errorf("%w: agg_series write: %v", store.ErrUnavailable, err)
	}
	return err
}

func (h history) Range(ctx context.Context, q store.HistoryQuery) ([]store.HistoryPoint, error) {
	filter := bson.D{{Key: "series", Value: q.Series}}
	for k, v := range q.Subject {
		filter = append(filter, bson.E{Key: "subject." + k, Value: v})
	}
	window := bson.D{}
	if !q.From.IsZero() {
		window = append(window, bson.E{Key: "$gte", Value: store.Normalize(q.From)})
	}
	if !q.To.IsZero() {
		window = append(window, bson.E{Key: "$lt", Value: store.Normalize(q.To)})
	}
	if len(window) > 0 {
		filter = append(filter, bson.E{Key: fieldHistoryStart, Value: window})
	}
	opts := options.Find().SetSort(bson.D{{Key: fieldHistoryKey, Value: 1}, {Key: fieldHistoryStart, Value: 1}})
	if q.Limit > 0 {
		opts.SetLimit(int64(q.Limit))
	}
	cols, ctx, cancel, err := h.s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	cur, err := cols.hist.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("%w: agg_series read: %v", store.ErrUnavailable, err)
	}
	defer func() { _ = cur.Close(context.Background()) }()
	var out []store.HistoryPoint
	for cur.Next(ctx) {
		var d historyDoc
		if err := cur.Decode(&d); err != nil {
			return nil, fmt.Errorf("agg_series: %w", err)
		}
		out = append(out, d.point())
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("%w: agg_series read: %v", store.ErrUnavailable, err)
	}
	return out, nil
}

// historyRetention is the TTL of agg_series.
func (s *Store) historyRetention() time.Duration {
	if s.opts.HistoryRetention > 0 {
		return s.opts.HistoryRetention
	}
	return DefaultHistoryRetention
}

// ensureHistoryTTL creates the TTL index of agg_series, or sets its expiry when it differs.
func (s *Store) ensureHistoryTTL(ctx context.Context, client *mongoapi.MongoClient) error {
	return s.ensureTTL(ctx, client, collHistory, fieldHistoryStart, historyTTLName)
}

// ensureTTL creates the TTL index name on field of collection, expiring after the history
// retention, or sets its expiry when it differs.
func (s *Store) ensureTTL(ctx context.Context, client *mongoapi.MongoClient, collection, field, name string) error {
	collHistory, fieldHistoryStart, historyTTLName := collection, field, name
	seconds := int64(s.historyRetention() / time.Second)
	db := client.Client.Database(s.opts.Database)
	coll := db.Collection(collHistory)
	opCtx, cancel := context.WithTimeout(ctx, s.opts.OperationTimeout)
	defer cancel()
	cur, err := coll.Indexes().List(opCtx)
	if err != nil {
		return fmt.Errorf("list indexes of %s: %w", collHistory, err)
	}
	var existing []bson.M
	if err = cur.All(opCtx, &existing); err != nil {
		return fmt.Errorf("list indexes of %s: %w", collHistory, err)
	}
	for _, ix := range existing {
		if ix["name"] != historyTTLName {
			continue
		}
		if current, ok := asInt64(ix["expireAfterSeconds"]); ok && current == seconds {
			return nil
		}
		err = db.RunCommand(opCtx, bson.D{
			{Key: "collMod", Value: collHistory},
			{Key: "index", Value: bson.D{{Key: "name", Value: historyTTLName}, {Key: "expireAfterSeconds", Value: seconds}}},
		}).Err()
		if err != nil {
			return fmt.Errorf("set expiry of %s.%s: %w", collHistory, historyTTLName, err)
		}
		return nil
	}
	_, err = coll.Indexes().CreateOne(opCtx, mongodriver.IndexModel{
		Keys:    bson.D{{Key: fieldHistoryStart, Value: 1}},
		Options: options.Index().SetName(historyTTLName).SetExpireAfterSeconds(int32(seconds)),
	})
	if err != nil {
		return fmt.Errorf("create %s.%s: %w", collHistory, historyTTLName, err)
	}
	return nil
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	}
	return 0, false
}

// MaxHistoryRetention: expireAfterSeconds is a 32-bit integer.
const MaxHistoryRetention = 2147483647 * time.Second
