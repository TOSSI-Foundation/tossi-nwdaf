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
	"strings"
	"sync"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// The unique subscription key is the one rule the store leaves to a secondary index,
// key_unique on sb_subscriptions. A set that comes back empty has no such index until it
// is created again, and a Create in that window could store a second subscription with
// the same key, after which the index cannot be built at all.
// So Create confirms the index itself, before and after its write, and waits while the
// manager recreates it. The manager alone creates indexes; Create only asks.

const (
	uniqueKeyIndex   = "key_unique"
	codeNSNotFound   = 26 // NamespaceNotFound: listIndexes on a collection that does not exist
	maxReportedKeys  = 20
	errDuplicateKeys = "the store deletes and merges nothing; remove the duplicates by hand"
)

// indexGate is open while the unique key index is confirmed.
type indexGate struct {
	mu    sync.Mutex
	open  bool
	ready chan struct{} // closed while open
	err   error         // why it is closed
}

func newIndexGate() *indexGate { return &indexGate{ready: make(chan struct{})} }

func (g *indexGate) confirm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = nil
	if !g.open {
		g.open = true
		close(g.ready)
	}
}

// invalidate closes the gate and records why.
func (g *indexGate) invalidate(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
	if g.open {
		g.open = false
		g.ready = make(chan struct{})
	}
}

// failed records why a closed gate is still closed; an open gate stays open, because
// Create checks the index itself.
func (g *indexGate) failed(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.open {
		g.err = err
	}
}

func (g *indexGate) state() (ready <-chan struct{}, open bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ready, g.open
}

// reason is why the gate is closed, or nil.
func (g *indexGate) reason() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}

// kickIndexes asks the manager for an index check now.
func (s *Store) kickIndexes() {
	select {
	case s.indexKick <- struct{}{}:
	default:
	}
}

// confirmUniqueKey returns nil once key_unique is present on sb_subscriptions. While it
// is not, it closes the gate, asks the manager to recreate the index and waits, until ctx
// ends or the client is retired; the error then matches store.ErrUnavailable.
func (s *Store) confirmUniqueKey(ctx context.Context, cols *collections) error {
	for {
		ready, open := s.unique.state()
		if open {
			ready, building, err := hasUniqueKey(ctx, cols.subs)
			switch {
			case err != nil:
				return readFailure("check the unique key index", err)
			case ready:
				return nil
			case building:
				s.unique.invalidate(errUniqueKeyBuilding)
			default:
				s.unique.invalidate(errors.New("unique key index missing (store reset?)"))
				logger.DbLog.Warnw("MongoDB unique key index missing: Create waits until it is recreated")
			}
		}
		s.kickIndexes()
		if why := s.unique.reason(); mongodriver.IsDuplicateKeyError(why) {
			// Only a manual fix opens the gate: refuse at once instead of waiting.
			return fmt.Errorf("%w: unique key index blocked by duplicate keys: %v", store.ErrUnavailable, why)
		}
		select {
		case <-ready:
		case <-cols.ctx.Done():
			return fmt.Errorf("%w: MongoDB client replaced", store.ErrUnavailable)
		case <-ctx.Done():
			why := s.unique.reason()
			if why == nil {
				why = ctx.Err()
			}
			return fmt.Errorf("%w: unique key index not confirmed: %v", store.ErrUnavailable, why)
		}
	}
}

// errUniqueKeyBuilding: key_unique is listed, but its build has not finished. An index
// in that state does not yet enforce the key, and its build fails if duplicates exist.
var errUniqueKeyBuilding = errors.New("unique key index key_unique is not ready: its build is still in progress")

// hasUniqueKey reports whether sb_subscriptions has key_unique as a finished unique index.
// listIndexes also lists index builds in progress (seen on MongoDB 8.0), which may still fail
// on duplicates, so builds are told apart with includeIndexBuildInfo (MongoDB 6.0 and
// later); building reports such a build.
func hasUniqueKey(ctx context.Context, coll *mongodriver.Collection) (ready, building bool, err error) {
	cur, err := coll.Database().RunCommandCursor(ctx, bson.D{
		{Key: "listIndexes", Value: coll.Name()}, {Key: "includeIndexBuildInfo", Value: true},
	})
	var se mongodriver.ServerError
	switch {
	case errors.As(err, &se) && se.HasErrorCode(codeNSNotFound):
		return false, false, nil
	case err != nil:
		return false, false, err
	}
	var entries []struct {
		Spec struct {
			Name   string `bson:"name"`
			Unique bool   `bson:"unique"`
		} `bson:"spec"`
		IndexBuildInfo bson.Raw `bson:"indexBuildInfo"`
	}
	if err := cur.All(ctx, &entries); err != nil {
		return false, false, err
	}
	for _, e := range entries {
		if e.Spec.Name == uniqueKeyIndex && e.Spec.Unique {
			if len(e.IndexBuildInfo) > 0 {
				return false, true, nil
			}
			return true, false, nil
		}
	}
	return false, false, nil
}

// uniqueKeyReady checks after ensureIndexes that key_unique is finished: util/mongoapi's
// EnsureIndex accepts an index it finds listed, which may be a build in progress.
func (s *Store) uniqueKeyReady(ctx context.Context, client *mongoapi.MongoClient) error {
	opCtx, cancel := context.WithTimeout(ctx, s.opts.OperationTimeout)
	defer cancel()
	ready, building, err := hasUniqueKey(opCtx, client.Client.Database(s.opts.Database).Collection(collSubscriptions))
	switch {
	case err != nil:
		return fmt.Errorf("check the unique key index: %w", err)
	case building:
		return errUniqueKeyBuilding
	case !ready:
		return errors.New("unique key index key_unique is missing after it was ensured")
	}
	return nil
}

// UniqueKeyConfirmed reports whether the unique key index is confirmed, and why not. While
// it is not, Create is refused; every other call works.
func (s *Store) UniqueKeyConfirmed() (bool, error) {
	if _, open := s.unique.state(); open {
		return true, nil
	}
	return false, s.unique.reason()
}

// checkIndexes ensures the indexes on the current client. checkOK confirms the unique key;
// duplicate keys or an unfinished build close the gate.
func (s *Store) checkIndexes(ctx context.Context, cols *collections) checkResult {
	s.indexChecks.Add(1)
	err := s.ensureIndexes(ctx, cols.client)
	if err == nil {
		err = s.uniqueKeyReady(ctx, cols.client)
	}
	if err == nil {
		s.unique.confirm()
		s.setLast(nil)
		s.contact(true) // the check ran on a usable primary
		return checkOK
	}
	err = s.explainIndexError(ctx, cols.client, err)
	s.setLast(err)
	switch {
	case mongodriver.IsDuplicateKeyError(err):
		s.unique.invalidate(err)
		logger.DbLog.Errorw("MongoDB unique key index cannot be built: Create is refused", "error", err)
		return checkDuplicates
	case errors.Is(err, errUniqueKeyBuilding):
		s.unique.invalidate(err)
		logger.DbLog.Warnw("MongoDB index check failed", "error", err)
	default:
		// Another index failed. The gate guards key_unique alone: when it is
		// in place the gate opens, as it stays open on a store that was never replaced;
		// the failure is still reported and the check retried.
		if s.uniqueKeyInPlace(ctx, cols) {
			s.unique.confirm()
		} else {
			s.unique.failed(err)
		}
		logger.DbLog.Warnw("MongoDB index check failed", "error", err)
	}
	return checkFailed
}

// uniqueKeyInPlace reports whether key_unique is built on sb_subscriptions, bounded by
// OperationTimeout; any doubt counts as not in place.
func (s *Store) uniqueKeyInPlace(ctx context.Context, cols *collections) bool {
	opCtx, cancel := context.WithTimeout(ctx, s.opts.OperationTimeout)
	defer cancel()
	ready, _, err := hasUniqueKey(opCtx, cols.subs)
	return err == nil && ready
}

// explainIndexError adds the conflicting subscription keys to an index error caused by
// duplicates. It changes no data. The listing is bounded by OperationTimeout and by
// maxReportedKeys, so a stalled server cannot hold up the manager.
func (s *Store) explainIndexError(ctx context.Context, client *mongoapi.MongoClient, err error) error {
	if !mongodriver.IsDuplicateKeyError(err) {
		return err
	}
	dctx, cancel := context.WithTimeout(ctx, s.opts.OperationTimeout)
	defer cancel()
	list := duplicateKeys
	if s.duplicateKeysHook != nil {
		list = s.duplicateKeysHook
	}
	var coll *mongodriver.Collection
	if client != nil {
		coll = client.Client.Database(s.opts.Database).Collection(collSubscriptions)
	}
	keys, kerr := list(dctx, coll)
	if kerr != nil {
		return fmt.Errorf("%w (listing the duplicate subscription keys failed: %v)", err, kerr)
	}
	return fmt.Errorf("%w; duplicate subscription keys: %s; %s", err, strings.Join(keys, ", "), errDuplicateKeys)
}

// duplicateKeys lists up to maxReportedKeys subscription keys held by more than one
// record, each with its corrIds.
func duplicateKeys(ctx context.Context, coll *mongodriver.Collection) ([]string, error) {
	cur, err := coll.Aggregate(ctx, mongodriver.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: fieldID, Value: "$key"},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "corrIds", Value: bson.D{{Key: "$push", Value: "$_id"}}},
		}}},
		{{Key: "$match", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$gt", Value: 1}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: fieldID, Value: 1}}}},
		{{Key: "$limit", Value: maxReportedKeys}},
	})
	if err != nil {
		return nil, err
	}
	var groups []struct {
		Key     string   `bson:"_id"`
		CorrIDs []string `bson:"corrIds"`
	}
	if err := cur.All(ctx, &groups); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(groups))
	for _, g := range groups {
		keys = append(keys, fmt.Sprintf("%s (corrIds %s)", g.Key, strings.Join(g.CorrIDs, ", ")))
	}
	return keys, nil
}
