// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

// D-ALL-7 = P1 (owner decision, 2026-10-30): the store keeps no raw notifications. On a fresh
// database it does not create the legacy collection sb_notifications; a legacy collection that
// exists is left exactly as found (its documents and its indexes), for the owner's review.

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const legacyNotifications = "sb_notifications"

// TestNoRawNotificationCollection: a fresh database gets no sb_notifications.
func TestNoRawNotificationCollection(t *testing.T) {
	s := open(t, nil)
	names, err := raw(t).Database(s.opts.Database).ListCollectionNames(context.Background(), bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(names, legacyNotifications) {
		t.Errorf("the store created %s: %v", legacyNotifications, names)
	}
}

// TestLegacyNotificationsUntouched: a database with legacy raw notifications (a document and a
// 7-day TTL index, as the live store has) keeps both after the store has opened and checked its
// indexes.
func TestLegacyNotificationsUntouched(t *testing.T) {
	db := fmt.Sprintf("nwdaf_test_legacy_%d", dbSeq.Add(1))
	coll := raw(t).Database(db).Collection(legacyNotifications)
	if _, err := coll.InsertOne(ctx10(t), bson.D{{Key: "_id", Value: "n1"}, {Key: "receivedAt", Value: time.Now()}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.Indexes().CreateOne(ctx10(t), mongoIndex("receivedAt", 604800)); err != nil {
		t.Fatal(err)
	}
	before := indexSpecs(t, db)

	s := openOn(t, testRS.uri(), func(o *Options) { o.Database = db })
	client := s.cols.Load().client
	if err := s.ensureIndexes(ctx10(t), client); err != nil {
		t.Fatalf("ensureIndexes: %v", err)
	}
	if n, err := coll.CountDocuments(ctx10(t), bson.D{}); err != nil || n != 1 {
		t.Errorf("legacy documents: %d (%v), want 1", n, err)
	}
	if after := indexSpecs(t, db); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("legacy indexes changed:\nbefore %v\nafter  %v", before, after)
	}
}

func indexSpecs(t *testing.T, db string) []string {
	t.Helper()
	cur, err := raw(t).Database(db).Collection(legacyNotifications).Indexes().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var all []bson.M
	if err := cur.All(context.Background(), &all); err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, ix := range all {
		out = append(out, fmt.Sprintf("%v %v %v", ix["name"], ix["key"], ix["expireAfterSeconds"]))
	}
	slices.Sort(out)
	return out
}

func mongoIndex(field string, seconds int32) mongodriver.IndexModel {
	return mongodriver.IndexModel{Keys: bson.D{{Key: field, Value: 1}}, Options: options.Index().SetExpireAfterSeconds(seconds)}
}
