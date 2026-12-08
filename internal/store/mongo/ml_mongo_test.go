// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// ttlOf returns the expireAfterSeconds of index name in collection, or -1.
func ttlOf(t *testing.T, s *Store, collection, name string) int64 {
	t.Helper()
	cur, err := raw(t).Database(s.opts.Database).Collection(collection).Indexes().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var ixs []bson.M
	if err := cur.All(context.Background(), &ixs); err != nil {
		t.Fatal(err)
	}
	for _, ix := range ixs {
		if ix["name"] == name {
			if v, ok := asInt64(ix["expireAfterSeconds"]); ok {
				return v
			}
		}
	}
	return -1
}

// TestHistoryAndAccuracyCollections: agg_series and prediction_accuracy round-trip, refuse UE
// identities, and carry TTL indexes of the history retention, adjusted in place when the
// retention changes.
func TestHistoryAndAccuracyCollections(t *testing.T) {
	s := open(t, func(o *Options) { o.HistoryRetention = 48 * time.Hour })
	ctx := context.Background()
	t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	p := store.HistoryPoint{
		Series: store.SeriesTAUEs, Subject: map[string]string{store.SubjectTAI: "001-01-000001"},
		Start: t0, Interval: time.Minute, Values: map[string]float64{"ues_mean": 3},
	}
	if err := s.History().Put(ctx, []store.HistoryPoint{p, p}); err != nil {
		t.Fatal(err)
	}
	got, err := s.History().Range(ctx, store.HistoryQuery{Series: store.SeriesTAUEs, From: t0, To: t0.Add(time.Minute)})
	if err != nil || len(got) != 1 || got[0].Values["ues_mean"] != 3 {
		t.Fatalf("history %+v %v", got, err)
	}
	bad := p
	bad.Subject = map[string]string{store.SubjectTAI: testids.SUPI(1)}
	if err = s.History().Put(ctx, []store.HistoryPoint{bad}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("UE identity stored: %v", err)
	}
	g := store.AccuracyGroup{
		Key: "NF_LOAD/AMF/load_mean", Model: "NF_LOAD/AMF/load_mean/hw/20261116T0000Z", Bucket: time.Hour,
		Outcomes: []store.AccuracyOutcome{{Correct: true, AbsErr: 1.5}, {Correct: false, AbsErr: 9}}, Updated: t0,
	}
	if err = s.Accuracy().Put(ctx, g); err != nil {
		t.Fatal(err)
	}
	g.Outcomes = append(g.Outcomes, store.AccuracyOutcome{Correct: true})
	if err = s.Accuracy().Put(ctx, g); err != nil { // replaced, not added
		t.Fatal(err)
	}
	all, err := s.Accuracy().All(ctx)
	if err != nil || len(all) != 1 || len(all[0].Outcomes) != 3 || all[0].Bucket != time.Hour || all[0].Model != g.Model {
		t.Fatalf("accuracy %+v %v", all, err)
	}
	if err = s.Accuracy().Put(ctx, store.AccuracyGroup{Key: "NF_LOAD/" + testids.SUPI(1) + "/x", Model: "m", Bucket: time.Hour}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("UE identity in an accuracy key stored: %v", err)
	}
	if v := ttlOf(t, s, collHistory, historyTTLName); v != 48*3600 {
		t.Errorf("agg_series TTL %d", v)
	}
	if v := ttlOf(t, s, collAccuracy, accuracyTTLName); v != 48*3600 {
		t.Errorf("prediction_accuracy TTL %d", v)
	}
	// The same database opened with another retention: both TTLs follow.
	s2 := openOn(t, testRS.uri(), func(o *Options) { o.Database = s.opts.Database; o.HistoryRetention = 72 * time.Hour })
	if v := ttlOf(t, s2, collHistory, historyTTLName); v != 72*3600 {
		t.Errorf("agg_series TTL after change %d", v)
	}
	if v := ttlOf(t, s2, collAccuracy, accuracyTTLName); v != 72*3600 {
		t.Errorf("prediction_accuracy TTL after change %d", v)
	}
}

// TestHistoryTTLDeletes: MongoDB's TTL monitor (every 60 s) really deletes history points older
// than the retention, and keeps the recent ones.
func TestHistoryTTLDeletes(t *testing.T) {
	s := open(t, func(o *Options) { o.HistoryRetention = time.Hour })
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Minute)
	pt := func(at time.Time) store.HistoryPoint {
		return store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: "1-010203"},
			Start: at, Interval: time.Minute, Values: map[string]float64{"sessions_mean": 1},
		}
	}
	if err := s.History().Put(ctx, []store.HistoryPoint{pt(now.Add(-2 * time.Hour)), pt(now.Add(-10 * time.Minute))}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		got, err := s.History().Range(ctx, store.HistoryQuery{Series: store.SeriesSliceSessions, From: now.Add(-3 * time.Hour), To: now})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 1 && got[0].Start.Equal(now.Add(-10*time.Minute)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 3 min: %d points (the 2 h old one not deleted)", len(got))
		}
		time.Sleep(5 * time.Second)
	}
}
