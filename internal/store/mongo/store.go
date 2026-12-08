// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Collections of database nwdaf. A legacy sb_notifications collection (raw notifications,
// stored by earlier versions) is never read, written or re-indexed.
const (
	collSubscriptions   = "sb_subscriptions"
	collNBSubscriptions = "nb_subscriptions"
	collMeta            = "meta"
)

// Document fields used in filters.
const (
	fieldID  = "_id"
	fieldRev = "rev"
)

// Defaults for Options; the factory sets the same values from nwdafcfg.yaml.
const (
	DefaultOperationTimeout       = 10 * time.Second
	DefaultServerSelectionTimeout = 5 * time.Second
	DefaultShutdownTimeout        = 2 * time.Second
	DefaultIndexCheckInterval     = 30 * time.Second
	DefaultConnectRetryMin        = time.Second
	DefaultConnectRetryMax        = 30 * time.Second
	DefaultProbeInterval          = 2 * time.Second
	DefaultRecoverAfter           = 30 * time.Second
)

// probeTimeout bounds one primary probe.
const probeTimeout = 2 * time.Second

// Options configures Open.
type Options struct {
	URL      string
	Database string
	// OperationTimeout bounds a call whose context has no deadline. Callers on request
	// paths pass a context with the shorter request deadline.
	OperationTimeout       time.Duration
	ServerSelectionTimeout time.Duration
	// IndexCheckInterval is how often the indexes are ensured again after start-up, so
	// that a store reset (a MongoDB without persistence) gets its indexes back. Create
	// does not rely on it: it confirms the unique key index itself (unique.go).
	IndexCheckInterval time.Duration

	// HistoryRetention is the TTL of the history collection (default DefaultHistoryRetention).
	HistoryRetention time.Duration
	// ConnectRetryMin and ConnectRetryMax bound the back-off of a connection attempt.
	ConnectRetryMin, ConnectRetryMax time.Duration
	// ProbeInterval is how often the manager pings the primary. RecoverAfter is how long
	// it goes without a successful ping before it replaces the client (a client that has
	// seen a higher election term never accepts the primary of a set that came back
	// empty).
	ProbeInterval, RecoverAfter time.Duration
	// Retry repeats single operations; its zero value uses the store package defaults.
	Retry store.Retry
	Clock clock.Clock
	// Observer receives the metrics (observe.go); nil records none.
	Observer Observer
}

func (o *Options) applyDefaults() error {
	switch {
	case o.URL == "":
		return errors.New("mongo store: URL is required")
	case o.Database == "":
		return errors.New("mongo store: Database is required")
	}
	if o.OperationTimeout <= 0 {
		o.OperationTimeout = DefaultOperationTimeout
	}
	if o.ServerSelectionTimeout <= 0 {
		o.ServerSelectionTimeout = DefaultServerSelectionTimeout
	}
	if o.IndexCheckInterval <= 0 {
		o.IndexCheckInterval = DefaultIndexCheckInterval
	}
	if o.HistoryRetention > MaxHistoryRetention {
		return errors.New("mongo store: HistoryRetention above the MongoDB TTL limit")
	}
	if o.ConnectRetryMin <= 0 {
		o.ConnectRetryMin = DefaultConnectRetryMin
	}
	if o.ConnectRetryMax < o.ConnectRetryMin {
		o.ConnectRetryMax = max(DefaultConnectRetryMax, o.ConnectRetryMin)
	}
	if o.ProbeInterval <= 0 {
		o.ProbeInterval = DefaultProbeInterval
	}
	if o.RecoverAfter <= 0 {
		o.RecoverAfter = DefaultRecoverAfter
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Retry.Clock == nil {
		o.Retry.Clock = o.Clock
	}
	return nil
}

// collections holds the typed collections of one client. Calls hold it from begin to
// their cancel; retire cancels the calls still running, waits for them and only then
// disconnects the client, so that no call uses a closed client.
type collections struct {
	client        *mongoapi.MongoClient
	subs, nb, met *mongodriver.Collection // majority write and read concern
	hist          *mongodriver.Collection // history aggregates (history.go)
	acc           *mongodriver.Collection // prediction accuracy (accuracy.go)
	pend          *mongodriver.Collection // pending predictions (pending.go)
	mst           *mongodriver.Collection // model lifecycle states (modelstate.go)

	ctx    context.Context // ends when the client is retired; every call's context follows it
	cancel context.CancelFunc

	mu      sync.Mutex
	users   int
	retired bool
	drained chan struct{} // closed once retired and no call holds the client
}

// acquire registers a call; it fails once the client is retired.
func (c *collections) acquire() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.retired {
		return false
	}
	c.users++
	return true
}

func (c *collections) release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.users--
	if c.retired && c.users == 0 {
		close(c.drained)
	}
}

// Store is the MongoDB store.Store. Open returns at once; a background manager connects
// and ensures the indexes, and until both succeed every call fails with
// store.ErrUnavailable. The manager is the only goroutine that creates or replaces the
// client.
type Store struct {
	opts   Options
	uri    string
	cols   atomic.Pointer[collections] // nil until ready, and while the client is replaced
	closed atomic.Bool
	lastMu sync.Mutex
	last   error // last start-up, index or recovery error, for Status

	// unique tracks whether the unique key index is confirmed (unique.go); indexKick
	// asks the manager for an immediate index check.
	unique    *indexGate
	indexKick chan struct{}

	cancel context.CancelFunc
	done   chan struct{}

	// Counters for tests: clients connected and not yet disconnected, the most at any
	// time, how often the client was replaced, and how many index checks ran.
	openClients, maxOpenClients, replacements, indexChecks atomic.Int64

	lastContact atomic.Int64 // Unix ns of the last round trip to a usable primary; 0: never
	initialised atomic.Bool  // published once with every index in place

	// Test hooks (nil in production). beforeWrite may fail a write attempt before it is
	// sent, to imitate a server that refuses it (not applied); afterWrite runs after a
	// write the server acknowledged and may replace the result with an error, to imitate
	// an acknowledgement lost on the way back; beforeRead runs before each read-back.
	beforeWrite func(op string) error
	afterWrite  func(op string) error
	beforeRead  func(op string) error
	// duplicateKeysHook replaces the listing of duplicate keys, to imitate a server that
	// does not answer.
	duplicateKeysHook func(ctx context.Context, coll *mongodriver.Collection) ([]string, error)
	// indexFault, when set, makes ensureIndexes fail after the listed indexes (key_unique
	// among them) are in place, to imitate a persistent failure of another index.
	indexFault atomic.Pointer[error]
}

var _ store.Store = (*Store)(nil)

// Open validates opts and starts the connection manager. It does not contact MongoDB.
func Open(opts Options) (*Store, error) {
	if err := opts.applyDefaults(); err != nil {
		return nil, err
	}
	uri, err := withClientOptions(opts.URL, opts.ServerSelectionTimeout)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Store{
		opts: opts, uri: uri, cancel: cancel, done: make(chan struct{}),
		unique: newIndexGate(), indexKick: make(chan struct{}, 1),
	}
	go s.manage(ctx)
	return s, nil
}

// Initialised reports whether the store has once been connected with every index in
// place. Readiness requires it; a later client replacement does not reset it.
func (s *Store) Initialised() bool { return s.initialised.Load() }

// Ready reports whether the store is connected and its indexes are in place.
func (s *Store) Ready() bool { return !s.closed.Load() && s.cols.Load() != nil }

// Status returns Ready and the last start-up, index or recovery error.
func (s *Store) Status() (ready bool, lastErr error) {
	s.lastMu.Lock()
	defer s.lastMu.Unlock()
	return s.Ready(), s.last
}

func (s *Store) setLast(err error) {
	s.lastMu.Lock()
	s.last = err
	s.lastMu.Unlock()
}

// manage connects, publishes the collections, watches the primary, and replaces the
// client after RecoverAfter without a usable primary, until ctx ends.
//
// A new store is published only once every index, key_unique included, is in place. A
// running store whose client is replaced is published again as soon as it is connected,
// even if key_unique cannot be confirmed (missing, still building, or blocked by duplicate
// keys): only Create depends on it, and Create waits behind the unique-key gate
// (unique.go). Status and UniqueKeyConfirmed report the degraded state.
func (s *Store) manage(ctx context.Context) {
	defer close(s.done)
	cols := s.connect(ctx)
	if cols == nil {
		return
	}
	result := checkOK
	for {
		s.publish(cols, result)
		replace := s.watch(ctx, cols, result)
		s.retire(cols)
		if !replace {
			return
		}
		s.replacements.Add(1)
		s.unique.invalidate(errors.New("unique key index not yet confirmed on the replacement client"))
		client := s.dial(ctx)
		if client == nil {
			return
		}
		cols = s.collectionsFor(client)
		result = s.checkIndexes(ctx, cols)
	}
}

// publish makes cols available to calls.
func (s *Store) publish(cols *collections, result checkResult) {
	if result == checkOK {
		s.setLast(nil)
		s.unique.confirm()
		s.initialised.Store(true)
		logger.DbLog.Infof("MongoDB store ready: database %s", s.opts.Database)
	} else {
		logger.DbLog.Warnf("MongoDB store ready with the unique key index unconfirmed (Create is refused until it is): %v",
			s.unique.reason())
	}
	s.cols.Store(cols)
}

// dial creates a client with back-off; nil once ctx has ended.
func (s *Store) dial(ctx context.Context) *mongoapi.MongoClient {
	wait := s.opts.ConnectRetryMin
	for {
		// NewMongoClient pings the primary for at most 2 s; it takes no context.
		c, err := mongoapi.NewMongoClient(s.uri, s.opts.Database)
		if err == nil {
			s.clientOpened()
			s.contact(true) // the client's ping reached the primary
			if ctx.Err() != nil {
				s.disconnect(c)
				return nil
			}
			return c
		}
		s.setLast(err)
		s.contact(false)
		logger.DbLog.Warnf("MongoDB not reachable, retrying in %s: %v", wait, err)
		if !s.sleep(ctx, wait) {
			return nil
		}
		wait = min(2*wait, s.opts.ConnectRetryMax)
	}
}

// connect is the first connection of a new store: it creates a client and ensures every
// index, key_unique finished included, each with back-off, and returns the collections;
// nil once ctx has ended.
func (s *Store) connect(ctx context.Context) *collections {
	client := s.dial(ctx)
	if client == nil {
		return nil
	}
	wait := s.opts.ConnectRetryMin
	for {
		err := s.ensureIndexes(ctx, client)
		if err == nil {
			err = s.uniqueKeyReady(ctx, client)
		}
		if err == nil {
			break
		}
		err = s.explainIndexError(ctx, client, err)
		s.setLast(err)
		logger.DbLog.Warnf("MongoDB indexes not ensured, retrying in %s: %v", wait, err)
		if !s.sleep(ctx, wait) {
			s.disconnect(client)
			return nil
		}
		wait = min(2*wait, s.opts.ConnectRetryMax)
	}
	return s.collectionsFor(client)
}

// watch runs the schedule (schedule.go) for one published client: it probes the primary,
// runs the index checks that are due, and returns true when the client is to be replaced,
// false when ctx ends. Index-check requests (indexKick) only mark a check as wanted; they
// never move the next probe or shorten a back-off.
func (s *Store) watch(ctx context.Context, cols *collections, first checkResult) (replace bool) {
	clk := s.opts.Clock
	sc := newSchedule(s.opts, clk.Now(), first)
	for {
		select {
		case <-ctx.Done():
			return false
		case <-s.indexKick:
			sc.request()
			continue
		case <-clk.After(sc.next().Sub(clk.Now())):
		}
		if sc.probeDue(clk.Now()) {
			ok := s.probe(ctx, cols)
			s.contact(ok)
			if replace, down := sc.probed(clk.Now(), ok); replace {
				err := fmt.Errorf("mongo store: no usable primary for %s; replacing the client", down.Round(time.Second))
				s.setLast(err)
				logger.DbLog.Warn(err)
				return true
			}
		}
		if ctx.Err() == nil && sc.checkDue(clk.Now()) {
			sc.checked(clk.Now(), s.checkIndexes(ctx, cols))
		}
	}
}

// probe pings the primary.
func (s *Store) probe(ctx context.Context, cols *collections) bool {
	pctx, cancel := context.WithTimeout(ctx, min(probeTimeout, s.opts.ProbeInterval))
	defer cancel()
	return cols.client.Client.Ping(pctx, readpref.Primary()) == nil
}

// retire unpublishes cols, cancels the calls still using it, waits for them and
// disconnects the client. The calls end with their usual error mapping; no write is
// repeated here.
func (s *Store) retire(c *collections) {
	s.cols.CompareAndSwap(c, nil)
	c.mu.Lock()
	c.retired = true
	busy := c.users > 0
	if !busy {
		close(c.drained)
	}
	c.mu.Unlock()
	c.cancel()
	<-c.drained
	s.disconnect(c.client)
	if busy {
		logger.DbLog.Debug("MongoDB client retired after its calls ended")
	}
}

// sleep waits d with ±20 % jitter, or until ctx ends; it reports whether ctx is still alive.
func (s *Store) sleep(ctx context.Context, d time.Duration) bool {
	d = time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
	select {
	case <-ctx.Done():
		return false
	case <-s.opts.Clock.After(d):
		return true
	}
}

func (s *Store) collectionsFor(client *mongoapi.MongoClient) *collections {
	db := client.Client.Database(s.opts.Database)
	majority := options.Collection().SetWriteConcern(writeconcern.Majority()).SetReadConcern(readconcern.Majority())
	ctx, cancel := context.WithCancel(context.Background())
	return &collections{
		client:  client,
		subs:    db.Collection(collSubscriptions, majority),
		nb:      db.Collection(collNBSubscriptions, majority),
		met:     db.Collection(collMeta, majority),
		hist:    db.Collection(collHistory, majority),
		acc:     db.Collection(collAccuracy, majority),
		pend:    db.Collection(collPending, majority),
		mst:     db.Collection(collModelStates, majority),
		ctx:     ctx,
		cancel:  cancel,
		drained: make(chan struct{}),
	}
}

func (s *Store) clientOpened() {
	n := s.openClients.Add(1)
	for {
		m := s.maxOpenClients.Load()
		if n <= m || s.maxOpenClients.CompareAndSwap(m, n) {
			return
		}
	}
}

func (s *Store) disconnect(client *mongoapi.MongoClient) {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultShutdownTimeout)
	defer cancel()
	if err := client.Client.Disconnect(ctx); err != nil {
		logger.DbLog.Warnf("MongoDB disconnect: %v", err)
	}
	s.openClients.Add(-1)
}

// Close stops the manager and disconnects. Later calls fail with store.ErrUnavailable.
// It waits at most until ctx ends, or DefaultShutdownTimeout without a deadline. While the
// manager is inside a connection attempt, which util/mongoapi.NewMongoClient bounds by a
// 2 s ping that takes no context, Close can return the deadline error first; the manager
// then disconnects any client it still obtains and exits on its own.
func (s *Store) Close(ctx context.Context) error {
	if s.closed.Swap(true) {
		return nil
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultShutdownTimeout)
		defer cancel()
	}
	s.cancel()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("mongo store: close: %w", ctx.Err())
	}
}

func (s *Store) Subscriptions() store.Subscriptions { return observedSubscriptions{subscriptions{s}} }

func (s *Store) NBSubscriptions() store.NBSubscriptions {
	return observedNBSubscriptions{nbSubscriptions{s}}
}
func (s *Store) Meta() store.MetaStore { return observedMeta{meta{s}} }

// begin returns the collections and a context for one call, bounded by OperationTimeout
// when ctx has no deadline of its own and cancelled if the client is retired; or
// store.ErrUnavailable. The returned cancel releases the client and must be called.
func (s *Store) begin(ctx context.Context) (*collections, context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	cols := s.cols.Load()
	if s.closed.Load() || cols == nil || !cols.acquire() {
		return nil, nil, nil, fmt.Errorf("%w: MongoDB store not ready", store.ErrUnavailable)
	}
	var cancel context.CancelFunc
	if _, ok := ctx.Deadline(); ok {
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = context.WithTimeout(ctx, s.opts.OperationTimeout)
	}
	stop := context.AfterFunc(cols.ctx, cancel)
	return cols, ctx, func() {
		stop()
		cancel()
		cols.release()
	}, nil
}
