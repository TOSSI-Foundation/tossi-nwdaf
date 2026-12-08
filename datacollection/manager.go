// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package datacollection keeps one Event Exposure subscription at every AMF and SMF in the
// producer inventory:
//   - Namf_EventExposure (TS 29.518) at each AMF and Nsmf_EventExposure (TS 29.508) at each
//     SMF, any UE, with the events of dataCollection.amf / dataCollection.smf;
//   - the subscription states: PENDING, ACTIVE, RENEWING, RECREATING, RETRY_WAIT (back-off with
//     jitter), UNSUPPORTED (501/405, or 404 on the collection; retried after
//     retry.unsupportedRetry), REJECTED (other errors; retried after retry.unsupportedRetry,
//     or at once when the producer changes); both are also retried at once when another
//     producer at the same address leaves (its process may have given the refusal),
//     GONE (the producer left the inventory; no DELETE, record kept 24 h);
//   - renewal before expiry: AMF PATCH /options/expiry, SMF PUT; a 404 recreates;
//   - immediate reports in the AMF's 201 and every notification processed in memory: checked,
//     decoded and counted, never stored (privacy rule: no raw UE-level payload at rest);
//   - deletion of the subscriptions at shutdown (unsubscribeOnShutdown).
//
// The in-memory state is authoritative while the NWDAF runs; the store is a recovery aid
// (internal/store):
//   - a subscription's PENDING record is stored before its POST;
//     while that fails, nothing is sent and the subscription backs off (RETRY_WAIT);
//   - a state change that cannot be written is kept in memory and written on a later pass,
//     never with an old revision: an update of unknown outcome is settled by reading the
//     record back, a revision conflict by taking the stored revision;
//   - a subscription key held by a record this run did not load (its recovery read failed)
//     is recovered first, then adopted or replaced (*store.ExistsError).
//
// Restart recovery, for the records a previous run left:
//   - an SMF subscription that was ACTIVE (or RENEWING) is read back (GET) and kept when the
//     SMF still holds it as this NWDAF would request it now; otherwise it is deleted at the
//     SMF (best effort) and created anew;
//   - an AMF subscription (Namf_EventExposure has no GET) and every other record: deleted at
//     the producer when it has a resource URI (best effort), then created anew;
//   - a GONE record stays, for the rest of its 24 hours;
//   - until the records have been read, notifications for a correlation ID that only the
//     store knows are accepted, so that a producer does not end a subscription that is about
//     to be kept; a failed read is repeated on every pass.
//
// What is specific to the AMF or the SMF (requests, renewal, read-back, notification bodies) is in
// their producer kinds (kind.go, kind_amf.go, kind_smf.go); the state machine and the store
// handling here are the same for every kind.
//
// NRF status subscriptions are not handled here (package nfstatus).
package datacollection

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/google/uuid"
)

// Producer is the part of consumer.EventExposure the manager uses.
type Producer interface {
	AmfSubscribe(ctx context.Context, apiRoot string, req gen.AmfCreateEventSubscription) (*consumer.AmfCreated, error)
	AmfRenew(ctx context.Context, uri string, expiry time.Time) (consumer.Renewed, error)
	AmfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error)
	SmfSubscribe(ctx context.Context, apiRoot string, req gen.NsmfEventExposure) (*consumer.SmfCreated, error)
	SmfRenew(ctx context.Context, uri string, req gen.NsmfEventExposure) (consumer.Renewed, error)
	SmfGet(ctx context.Context, uri string) (consumer.SmfFetched, error)
	SmfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error)
	UpfSubscribe(ctx context.Context, apiRoot string, req gen.CreateEventSubscription) (*consumer.UpfCreated, error)
	UpfRenew(ctx context.Context, uri string, expiry time.Time) (consumer.Renewed, error)
	UpfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error)
}

// Recorder receives the Event Exposure metrics and the tolerated deviations.
// metrics.Metrics implements it.
type Recorder interface {
	interop.Recorder
	SetEESubscriptions(kind, state string, n int)
	ObserveEESubscribe(kind, result string)
	ObserveEENotification(kind, result string)
	ObserveEEReport(kind, event string)
}

// AMFConfig is dataCollection.amf.
type AMFConfig struct {
	Enabled         bool
	Events          []gen.AmfEvent
	AnyUE           bool
	Trigger         gen.AmfEventTrigger
	RequestedExpiry time.Duration
}

// SMFConfig is dataCollection.smf.
type SMFConfig struct {
	Enabled         bool
	Events          []gen.SmfEvent
	AnyUE           bool
	ImmediateReport bool
	RequestedExpiry time.Duration
}

// UPFConfig is dataCollection.upf: USER_DATA_USAGE_MEASURES per session, any UE, every Period.
type UPFConfig struct {
	Enabled         bool
	Period          time.Duration
	RequestedExpiry time.Duration
}

// Options configures a Manager.
type Options struct {
	Store        store.Store
	Inventory    *nfctx.Inventory
	EE           Producer
	NfInstanceID string // the NWDAF's NF instance ID (nfId of the requests)
	// CallbackRoot is "{scheme}://{host}:{port}/nnwdaf-callback/v1".
	CallbackRoot string
	AMF          AMFConfig
	SMF          SMFConfig
	UPF          UPFConfig
	// RetryInitial and RetryMax bound the back-off after a retryable failure; RetryUnsupported
	// spaces the attempts at a producer that does not implement the service (retry.*).
	RetryInitial, RetryMax, RetryUnsupported time.Duration
	// RenewBeforeFraction: a subscription is renewed when this fraction of its lifetime
	// (at least a minute) is left (renewBeforeFraction).
	RenewBeforeFraction   float64
	UnsubscribeOnShutdown bool
	OperationTimeout      time.Duration // per producer request and per store call
	Clock                 clock.Clock
	Jitter                func(time.Duration) time.Duration // default: uniform in [d/2, d]
	NewID                 func() string                     // correlation IDs; default UUIDv4
	Recorder              Recorder
	// Heartbeat, when set, is told that the loop runs and when it will report again (the
	// liveness watchdog): before each sleep, and between the entries of a pass.
	Heartbeat func(within time.Duration)
	// AwaitDiscovery: a subscription whose producer is not in the inventory becomes GONE on a
	// pass only once its NF type has had a discovery result (Inventory.Discovered), so that one
	// recovered from the store is not given up because the first discovery has not answered.
	// Inventory changes (Gone) apply at once either way.
	AwaitDiscovery bool
	// Tap, when set, is given every accepted notification and set of immediate reports, with the
	// body as received, before the body is dropped. It is for the Event Exposure test harnesses
	// (ee-interop), which check the producers' bodies against the 3GPP schemas; the runtime
	// never sets it, and nothing it is given is stored by the NWDAF (privacy rule: aggregates only).
	Tap func(kind store.Kind, corrID, source string, raw []byte)
	// UesInArea, when set, receives the number of UEs per slice (or per tracking area, TASink) of
	// each accepted AMF UES_IN_AREA_REPORT, and is told when an AMF leaves.
	UesInArea UesInAreaSink
	// UserPlane, when set, receives the usage of each session report in accepted UPF
	// USER_DATA_USAGE_MEASURES notifications (slice and counts, never the UE), and is told when a
	// UPF leaves.
	UserPlane UserPlaneSink
	// UeCells, when set, receives the TAI and cell of each accepted AMF LOCATION_REPORT with the
	// UE's SUPI (ueprivate.Windows, which replaces it at once by a per-window pseudonym).
	// Nothing else receives the SUPI.
	UeCells UeCellSink
	// UeSessions, when set, receives the SUPI, DNN and timestamp of each accepted SMF PDU_SES_EST
	// (ueprivate.Frequency, which replaces the SUPI at once by a per-window pseudonym: the limited
	// TOO_FREQUENT_SERVICE_ACCESS). Nothing else receives the SUPI.
	UeSessions UeSessionSink
	// SMFCollection, when set, is told the completeness of SMF event collection (the release
	// check of the limited TOO_FREQUENT_SERVICE_ACCESS): complete when at least one SMF is
	// followed and every SMF subscription is ACTIVE or RENEWING, at each change; and, when an SMF
	// instance appears or leaves (an SMF restart takes a new instance ID), an incomplete interval
	// reaching SMFChangeLookback back, because the NWDAF learns of the change only later.
	SMFCollection SMFCollectionSink
	// SMFChangeLookback is that interval (default 5 min: NRF heartbeat expiry plus discovery). It
	// is used for AMFCollection too.
	SMFChangeLookback time.Duration
	// AMFCollection, when set, is told the completeness of AMF event collection in the same way
	// (the coverage of ABNORMAL_BEHAVIOUR ping-pong windows, ueprivate.Windows): complete when at
	// least one AMF is followed and every AMF subscription is ACTIVE or RENEWING; an AMF instance
	// appearing or leaving marks the SMFChangeLookback before it incomplete. It depends on the
	// subscriptions only, never on the UEs reported.
	AMFCollection CollectionSink
}

// CollectionSink receives the state of the collection of one NF type.
type CollectionSink interface {
	CollectionState(complete bool, at time.Time)
	MarkIncomplete(from, to time.Time, reason string)
}

// SMFCollectionSink receives the SMF collection state (ueprivate.Frequency).
type SMFCollectionSink = CollectionSink

// defaultSMFChangeLookback: see Options.SMFChangeLookback.
const defaultSMFChangeLookback = 5 * time.Minute

// UeSessionSink receives the successful PDU session establishments of UEs (analytics/ueprivate).
type UeSessionSink interface {
	ObserveEstablishment(e SessionEstablishment)
}

// SessionEstablishment is one PDU_SES_EST with its identity: the subscription it came on
// (notification correlation ID), the SMF's NF instance ID, and the event's SUPI, DNN, PDU session ID
// and timestamp as reported ("" or nil when absent).
type SessionEstablishment struct {
	Subscription, Producer, SUPI, DNN string
	PDUSessionID                      *int
	At                                time.Time
}

// UeCellSink receives the 3GPP location of a UE (analytics/ueprivate through service).
type UeCellSink interface {
	ObserveCell(supi string, tai gen.Tai, cell string)
}

// UesInAreaSink receives the numbers of UEs per slice the AMFs report (uecount.Counter).
type UesInAreaSink interface {
	ObserveUesInArea(producer string, slice gen.Snssai, n int, at time.Time)
	Forget(producer string)
}

// TASink is implemented by a UesInAreaSink that also takes the numbers of UEs per tracking area
// (UES_IN_AREA_REPORT for a tracking area list of one TAI).
type TASink interface {
	ObserveUesInTA(producer string, tai gen.Tai, n int, at time.Time)
}

// Usage is the user-plane usage of one PDU session over one UPF reporting period, without the
// UE: the period [Start, At], the session's S-NSSAI (nil when the UPF reported none) and its
// volumes and packets per direction.
type Usage struct {
	Slice                                  *gen.Snssai
	Start, At                              time.Time
	ULBytes, DLBytes, ULPackets, DLPackets uint64
	// Peak is set when the report carries throughputStatisticsMeasurement: the session's peak
	// bit rates (bit/s) in the period.
	Peak                 bool
	ULPeakBps, DLPeakBps float64
}

// UserPlaneSink receives the session usage the UPFs report (upusage.Aggregator).
type UserPlaneSink interface {
	ObserveUsage(producer string, u Usage)
	Forget(producer string)
}

// Defaults for Options.
const (
	DefaultRetryInitial     = 10 * time.Second
	DefaultRetryMax         = 10 * time.Minute
	DefaultRetryUnsupported = 30 * time.Minute
	DefaultOperationTimeout = 10 * time.Second
	// minRenewBefore: renew at least this long before expiry.
	minRenewBefore = time.Minute
	// goneRetention: a GONE record is kept this long for audit.
	goneRetention = 24 * time.Hour
	// maxWait bounds the loop's sleep, so the inventory is compared with the
	// subscriptions at least this often.
	maxWait = time.Minute
	// changesQueue bounds the inventory changes waiting for the loop; when it is full a
	// change is dropped and the next pass compares the whole inventory.
	changesQueue = 256
)

var states = []store.State{
	store.StatePending, store.StateActive, store.StateRenewing, store.StateRecreating,
	store.StateRetryWait, store.StateUnsupported, store.StateRejected, store.StateGone,
}

type entry struct {
	sub         store.Subscription
	persisted   bool      // the record exists in the store
	activatedAt time.Time // when the current expiry was obtained
	nextRenewAt time.Time // set after a failed renewal
	renewFails  int
	// created is the Create to repeat, unchanged, until the record is stored: a repeat of
	// one whose outcome was unknown must carry the same content (store.SameCreate).
	created *store.Subscription
	// dirty: sub has changes the store does not have yet.
	dirty bool
	// revUnknown: the stored revision may differ from sub.Rev (an update of unknown outcome,
	// or a conflict); it is read back before the next write.
	revUnknown bool
	// unserved and servedKnown: the subscribed events the producer will not report, as learnt
	// at create or read-back (SMF collection completeness needs PDU_SES_EST served).
	unserved    []string
	servedKnown bool
}

// Manager runs the southbound Event Exposure subscriptions.
type Manager struct {
	opts Options
	// kinds are the producer kinds, in the order of eekind.All; byKind finds one by store kind.
	// Both are fixed at construction.
	kinds    []producerKind
	byKind   map[store.Kind]producerKind
	changes  chan nfctx.Change
	resync   chan struct{}
	snapshot chan chan []store.Subscription
	done     chan struct{}

	// recovered is set once the records of a previous run have been read (recoverStored).
	recovered atomic.Bool
	// staleRecords are records whose deletion from the store failed, by correlation ID, with
	// their revision; the deletion is repeated on later passes. Loop only.
	staleRecords map[string]int64

	mu     sync.Mutex
	byKey  map[string]*entry
	byCorr map[string]*entry
	// recent recognises a producer's resend of a notification (in memory only).
	recent *recent
	// gone: the correlation IDs of GONE entries. Their notifications are answered 404 (as for a
	// GONE record before recovery, storedSubscription), so that a producer that still holds such
	// a subscription ends it. Kept here because the loop changes an entry's state without m.mu.
	gone map[string]bool
}

// New returns a Manager for the AMF and SMF kinds of opts; Run starts it. The built-in kinds must
// be exactly the catalogue (matchCatalogue): otherwise New panics, so that an NWDAF whose catalogue
// names a producer kind it cannot collect from does not start.
func New(opts Options) *Manager {
	kinds := builtinKinds(opts)
	if err := matchCatalogue(kinds, eekind.All); err != nil {
		panic("datacollection: the built-in producer kinds do not match internal/eekind: " + err.Error())
	}
	return newManager(opts, kinds)
}

// matchCatalogue checks that kinds are the catalogue all: exactly one kind per entry, with the
// entry's metadata, and in the entry order (the order eekind.All documents as the order the data
// collection handles the kinds in: passes, gauges). It names every difference: an entry with no
// kind, a kind not in the catalogue, a kind registered twice, a kind whose metadata differs from
// its entry, or, when there is no other difference, the order.
func matchCatalogue(kinds []producerKind, all []eekind.Info) error {
	entries := make(map[store.Kind]eekind.Info, len(all))
	for _, e := range all {
		entries[e.Kind] = e
	}
	var problems []string
	seen := map[store.Kind]bool{}
	for _, k := range kinds {
		info := k.info()
		e, ok := entries[info.Kind]
		switch {
		case seen[info.Kind]:
			problems = append(problems, fmt.Sprintf("%s is registered twice", info.Kind))
		case !ok:
			problems = append(problems, fmt.Sprintf("%s is not in the catalogue", info.Kind))
		case info != e:
			problems = append(problems, fmt.Sprintf("%s has metadata %+v, not the catalogue's %+v", info.Kind, info, e))
		}
		seen[info.Kind] = true
	}
	for _, e := range all {
		if !seen[e.Kind] {
			problems = append(problems, fmt.Sprintf("%s has no implementation", e.Kind))
		}
	}
	if len(problems) == 0 && !slices.EqualFunc(kinds, all, func(k producerKind, e eekind.Info) bool { return k.info() == e }) {
		problems = append(problems, "the kinds are not in the catalogue's order")
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// builtinKinds are the AMF and SMF kinds, built from Options.AMF, Options.SMF and Options.EE, in
// the order of eekind.All.
func builtinKinds(opts Options) []producerKind {
	return []producerKind{
		&amfKind{meta: catalogued(store.KindAMFEventExposure), cfg: opts.AMF, ee: opts.EE, nfID: opts.NfInstanceID},
		&smfKind{meta: catalogued(store.KindSMFEventExposure), cfg: opts.SMF, ee: opts.EE, nfID: opts.NfInstanceID},
		&upfKind{meta: catalogued(store.KindUPFEventExposure), cfg: opts.UPF, ee: opts.EE, nfID: opts.NfInstanceID},
	}
}

// catalogued returns the eekind entry of a built-in kind; its absence is a programming error.
func catalogued(kind store.Kind) eekind.Info {
	for _, k := range eekind.All {
		if k.Kind == kind {
			return k
		}
	}
	panic("datacollection: " + string(kind) + " is not in internal/eekind")
}

// newManager returns a Manager for the given kinds. Kinds whose metadata does not pass
// eekind.Check (an attribute missing or invalid; a kind, NF type, service or callback segment
// used twice) are a programming error: it panics. It does not require the kinds to be the
// catalogue (New does), so that a test can run the manager with a kind of its own.
func newManager(opts Options, kinds []producerKind) *Manager {
	infos := make([]eekind.Info, 0, len(kinds))
	byKind := make(map[store.Kind]producerKind, len(kinds))
	for _, k := range kinds {
		infos = append(infos, k.info())
		byKind[k.info().Kind] = k
	}
	if err := eekind.Check(infos); err != nil {
		panic("datacollection: producer kinds: " + err.Error())
	}
	if opts.RetryInitial <= 0 {
		opts.RetryInitial = DefaultRetryInitial
	}
	if opts.RetryMax <= 0 {
		opts.RetryMax = DefaultRetryMax
	}
	if opts.RetryUnsupported <= 0 {
		opts.RetryUnsupported = DefaultRetryUnsupported
	}
	if opts.OperationTimeout <= 0 {
		opts.OperationTimeout = DefaultOperationTimeout
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.Jitter == nil {
		opts.Jitter = func(d time.Duration) time.Duration { return d/2 + rand.N(d/2+1) }
	}
	if opts.NewID == nil {
		opts.NewID = uuid.NewString
	}
	return &Manager{
		opts: opts, kinds: kinds, byKind: byKind,
		changes: make(chan nfctx.Change, changesQueue), resync: make(chan struct{}, 1),
		snapshot: make(chan chan []store.Subscription), done: make(chan struct{}),
		byKey: map[string]*entry{}, byCorr: map[string]*entry{}, gone: map[string]bool{}, staleRecords: map[string]int64{},
		recent: newRecent(),
	}
}

// SetCallbackRoot replaces the callback root before Run starts (the runtime knows its SBI
// port only once the listener is bound when the configured port is 0).
func (m *Manager) SetCallbackRoot(root string) { m.opts.CallbackRoot = root }

// Done is closed when Run has returned.
func (m *Manager) Done() <-chan struct{} { return m.done }

// kindOf returns the kind whose producers have NF type nfType.
func (m *Manager) kindOf(nfType string) (producerKind, bool) {
	for _, k := range m.kinds {
		if string(k.info().NfType) == nfType {
			return k, true
		}
	}
	return nil, false
}

// peer is the label of a kind's producers in metrics, errors and logs: its NF type.
func (m *Manager) peer(kind store.Kind) string { return string(m.byKind[kind].info().NfType) }

// Run follows the inventory until ctx ends. It is started after the first readiness and
// dataCollection.startDelay.
func (m *Manager) Run(ctx context.Context) {
	defer close(m.done)
	m.opts.Inventory.OnChange(func(c nfctx.Change) {
		select {
		case m.changes <- c:
		default: // the next pass compares the whole inventory
			select {
			case m.resync <- struct{}{}:
			default:
			}
		}
	})
	m.beat(maxWait)
	m.recoverStored(ctx)
	m.reconcile(ctx)
	m.processDue(ctx)
	// timer is the armed wait; nil when it has to be computed again. A snapshot is a read and
	// keeps the armed timer: re-arming on every read would leave the old timer behind and move
	// the deadline (a steady stream of reads would postpone the store pass).
	var timer <-chan time.Time
	for {
		if timer == nil {
			wait := m.wait()
			m.beat(wait)
			timer = m.opts.Clock.After(wait)
		}
		select {
		case <-ctx.Done():
			return
		case reply := <-m.snapshot:
			reply <- m.copySubscriptions()
			continue
		case c := <-m.changes:
			m.apply(ctx, c)
			m.processDue(ctx)
			timer = nil
			continue
		case <-m.resync:
			m.reconcile(ctx)
		case <-timer:
			m.storePass(ctx)
			m.reconcile(ctx)
		}
		m.processDue(ctx)
		timer = nil
	}
}

// beat reports to the liveness watchdog that the loop runs (Options.Heartbeat). A pass beats
// before each entry, so its length does not count: each step is bounded by OperationTimeout.
func (m *Manager) beat(within time.Duration) {
	if m.opts.Heartbeat != nil {
		m.opts.Heartbeat(within)
	}
}

// storePass repeats what the store did not take earlier: the read of a previous run's
// records, state changes, and deletions of records.
func (m *Manager) storePass(ctx context.Context) {
	if !m.recovered.Load() {
		m.recoverStored(ctx)
	}
	for _, e := range m.entries() {
		m.beat(maxWait)
		if e.dirty {
			m.flush(ctx, e)
		}
	}
	m.mu.Lock()
	stale := maps.Clone(m.staleRecords)
	m.mu.Unlock()
	for corrID, rev := range stale {
		m.deleteRecord(ctx, corrID, rev)
	}
}

// wait is the time until the next due action, at most maxWait.
func (m *Manager) wait() time.Duration {
	now := m.opts.Clock.Now()
	next := now.Add(maxWait)
	m.mu.Lock()
	for _, e := range m.byKey {
		if t, ok := m.dueAt(e); ok && t.Before(next) {
			next = t
		}
	}
	m.mu.Unlock()
	if d := next.Sub(now); d > 0 {
		return d
	}
	return 0
}

// dueAt is when the entry needs attention, if it does.
func (m *Manager) dueAt(e *entry) (time.Time, bool) {
	switch e.sub.State {
	case store.StatePending, store.StateRetryWait, store.StateUnsupported, store.StateRejected:
		return e.sub.NextAttemptAt, true
	case store.StateActive:
		if e.sub.Expiry.IsZero() {
			return time.Time{}, false
		}
		return m.renewAt(e), true
	case store.StateGone:
		return e.sub.UpdatedAt.Add(goneRetention), true
	}
	return time.Time{}, false
}

// renewAt: RenewBeforeFraction of the lifetime (at least a minute, at most half of it) before
// expiry, or the retry time after a failed renewal.
func (m *Manager) renewAt(e *entry) time.Time {
	if !e.nextRenewAt.IsZero() {
		return e.nextRenewAt
	}
	// At least minRenewBefore, but never more than half the lifetime: a producer that grants a
	// minute or less would otherwise be renewed again at once, in a loop.
	lifetime := e.sub.Expiry.Sub(e.activatedAt)
	before := time.Duration(float64(lifetime) * m.opts.RenewBeforeFraction)
	before = min(max(before, minRenewBefore), lifetime/2)
	return e.sub.Expiry.Add(-before)
}

// reconcile compares the inventory with the subscriptions: one per producer of an enabled
// kind; producers that left are GONE; a changed API root recreates the subscription.
func (m *Manager) reconcile(ctx context.Context) {
	present := map[string]bool{}
	for _, k := range m.kinds {
		if !k.enabled() {
			continue
		}
		kind := k.info().Kind
		for _, p := range m.opts.Inventory.Producers(string(k.info().NfType)) {
			m.beat(maxWait)
			key := store.SubscriptionKey(kind, p.NfInstanceID, "")
			present[key] = true
			m.ensure(ctx, kind, p, false)
		}
	}
	for _, e := range m.entries() {
		if !present[e.sub.Key] && e.sub.State != store.StateGone &&
			(!m.opts.AwaitDiscovery || m.opts.Inventory.Discovered(e.sub.ProducerNfType)) {
			m.markGone(ctx, e)
		}
	}
}

// apply handles one inventory change.
func (m *Manager) apply(ctx context.Context, c nfctx.Change) {
	k, ok := m.kindOf(c.Producer.NfType)
	if !ok || !k.enabled() {
		return
	}
	kind := k.info().Kind
	switch c.Kind {
	case nfctx.Added:
		m.ensure(ctx, kind, c.Producer, false)
	case nfctx.Changed:
		// NF_PROFILE_CHANGED or a new API root: recreate.
		m.ensure(ctx, kind, c.Producer, true)
	case nfctx.Gone:
		if e := m.lookupKey(store.SubscriptionKey(kind, c.Producer.NfInstanceID, "")); e != nil {
			m.markGone(ctx, e)
		}
	}
}

// ensure makes sure the producer has a subscription; recreate forces a new one.
func (m *Manager) ensure(ctx context.Context, kind store.Kind, p nfctx.Producer, recreate bool) {
	key := store.SubscriptionKey(kind, p.NfInstanceID, "")
	e := m.lookupKey(key)
	switch {
	case e == nil:
	case e.sub.State == store.StateGone:
		m.discard(ctx, e) // the producer is back
	case recreate || e.sub.ProducerAPIRoot != p.APIRoot:
		m.recreate(ctx, e)
	default:
		return
	}
	m.create(ctx, kind, p)
}

func (m *Manager) create(ctx context.Context, kind store.Kind, p nfctx.Producer) {
	now := m.opts.Clock.Now()
	sub := store.Subscription{
		CorrID:               m.opts.NewID(),
		Key:                  store.SubscriptionKey(kind, p.NfInstanceID, ""),
		Kind:                 kind,
		ProducerNfType:       p.NfType,
		ProducerNfInstanceID: p.NfInstanceID,
		ProducerAPIRoot:      p.APIRoot,
		State:                store.StatePending,
		NextAttemptAt:        now,
		CreatedAt:            now,
		UpdatedAt:            now,
		SchemaVersion:        store.SchemaVersion,
	}
	e := &entry{sub: sub, dirty: true}
	m.add(e)
	m.flush(ctx, e)
	m.updateGauge()
}

// add makes e the entry of its key and correlation ID.
func (m *Manager) add(e *entry) {
	m.mu.Lock()
	m.byKey[e.sub.Key] = e
	m.byCorr[e.sub.CorrID] = e
	m.mu.Unlock()
	if e.sub.Kind == store.KindSMFEventExposure {
		m.smfInstanceChange()
	}
	if e.sub.Kind == store.KindAMFEventExposure {
		m.amfInstanceChange()
	}
}

// smfInstanceChange marks the recent past incomplete for SMF collection: an SMF instance appeared
// or left, and the NWDAF sees that only after the fact.
func (m *Manager) smfInstanceChange() {
	if m.opts.SMFCollection == nil {
		return
	}
	lookback := m.opts.SMFChangeLookback
	if lookback <= 0 {
		lookback = defaultSMFChangeLookback
	}
	now := m.opts.Clock.Now()
	m.opts.SMFCollection.MarkIncomplete(now.Add(-lookback), now.Add(time.Second), "smf-restart")
}

// amfInstanceChange marks the recent past incomplete for AMF collection: an AMF instance appeared
// or left, and the NWDAF sees that only after the fact.
func (m *Manager) amfInstanceChange() {
	if m.opts.AMFCollection == nil {
		return
	}
	lookback := m.opts.SMFChangeLookback
	if lookback <= 0 {
		lookback = defaultSMFChangeLookback
	}
	now := m.opts.Clock.Now()
	m.opts.AMFCollection.MarkIncomplete(now.Add(-lookback), now.Add(time.Second), "amf-change")
}

// reportAMFCollection tells AMFCollection the current completeness of AMF collection.
func (m *Manager) reportAMFCollection() {
	if m.opts.AMFCollection == nil {
		return
	}
	n, active := 0, 0
	m.mu.Lock()
	for _, e := range m.byKey {
		if e.sub.Kind != store.KindAMFEventExposure || e.sub.State == store.StateGone {
			continue
		}
		n++
		if e.sub.State == store.StateActive || e.sub.State == store.StateRenewing {
			active++
		}
	}
	m.mu.Unlock()
	m.opts.AMFCollection.CollectionState(n > 0 && active == n, m.opts.Clock.Now())
}

// reportSMFCollection tells SMFCollection the current completeness of SMF collection.
func (m *Manager) reportSMFCollection() {
	if m.opts.SMFCollection == nil {
		return
	}
	n, active := 0, 0
	m.mu.Lock()
	for _, e := range m.byKey {
		if e.sub.Kind != store.KindSMFEventExposure || e.sub.State == store.StateGone {
			continue
		}
		n++
		// Active, and known to report PDU_SES_EST (the PduSessionStatus feature negotiated).
		if (e.sub.State == store.StateActive || e.sub.State == store.StateRenewing) &&
			e.servedKnown && !slices.Contains(e.unserved, string(gen.SmfEventPDUSESEST)) {
			active++
		}
	}
	m.mu.Unlock()
	m.opts.SMFCollection.CollectionState(n > 0 && active == n, m.opts.Clock.Now())
}

// processDue acts on every entry whose time has come.
func (m *Manager) processDue(ctx context.Context) {
	now := m.opts.Clock.Now()
	for _, e := range m.entries() {
		m.beat(maxWait)
		at, due := m.dueAt(e)
		if !due || at.After(now) {
			continue
		}
		switch e.sub.State {
		case store.StatePending, store.StateRetryWait, store.StateUnsupported, store.StateRejected:
			m.subscribe(ctx, e)
		case store.StateActive:
			if !now.Before(e.sub.Expiry) {
				// Renewal did not succeed before expiry: the producer no longer has it.
				logger.EeLog.Warnf("%s subscription %s expired before it could be renewed; subscribing again", e.sub.Kind, e.sub.CorrID)
				// The producer may still hold it (a renewal it applied but answered wrongly, or
				// clocks apart): deleted first, best effort, so the new one is not a second.
				err := m.unsubscribeAt(ctx, e)
				m.resetPending(ctx, e, "expired")
				if err != nil {
					// Still held, perhaps: the new one gets a new correlation ID, so that the old one's
					// notifications are answered 404 and end it.
					m.rotateCorrID(ctx, e)
					if e = m.lookupKey(e.sub.Key); e == nil {
						continue
					}
				}
				m.subscribe(ctx, e)
			} else {
				m.renew(ctx, e)
			}
		case store.StateGone:
			m.discard(ctx, e)
		}
	}
}

// callbackURI is the notification URI of a subscription: the callback root, the kind's callback
// segment and the correlation ID.
func (m *Manager) callbackURI(kind store.Kind, corrID string) string {
	return strings.TrimRight(m.opts.CallbackRoot, "/") + "/" + m.byKind[kind].info().Callback + "/" + corrID
}

// subscribe sends the subscription request and applies the outcome.
func (m *Manager) subscribe(ctx context.Context, e *entry) {
	if !e.persisted {
		// The PENDING record is stored before the POST, or the POST is not sent.
		if !m.flush(ctx, e) {
			if m.lookupKey(e.sub.Key) == e {
				m.storeBackoff(e)
			}
			return
		}
	}
	if holder := m.addressHeld(ctx, e); holder != nil {
		m.deferTo(e, holder)
		return
	}
	octx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	now := m.opts.Clock.Now()
	var (
		uri, id string
		expiry  time.Time
		devs    []interop.Deviation
	)
	body, c, err := m.byKind[e.sub.Kind].subscribe(octx, e.sub, m.callbackURI(e.sub.Kind, e.sub.CorrID), now)
	if body != nil {
		e.sub.RequestBody = body
	}
	if err == nil {
		uri, id, expiry, devs = c.uri, c.id, c.expiry, c.deviations
		e.unserved, e.servedKnown = c.unserved, c.servedKnown
		if c.immediate != nil {
			m.acceptImmediate(e, c.immediate)
		}
	}
	peer := m.peer(e.sub.Kind)
	if err != nil {
		devs = deviationsOf(err)
	}
	interop.Record(m.opts.Recorder, peer, devs)
	e.sub.UpdatedAt = now
	if err == nil && !expiry.IsZero() && !expiry.After(now) {
		// A subscription that is over as it is granted would be renewed or replaced at once,
		// again and again: treated as a failure, with back-off.
		err = &consumer.UnusableCreatedError{URI: uri, Err: fmt.Errorf("%s granted an expiry in the past (%s)", peer,
			expiry.Format(time.RFC3339))}
	}
	var unusable *consumer.UnusableCreatedError
	orphanHeld := false
	if errors.As(err, &unusable) && unusable.URI != "" {
		// The producer holds the subscription although it cannot be used: delete it, or each
		// retry would leave one more behind. If that fails, the retry takes a new correlation ID
		// (rotateCorrID), as when the outcome is unknown.
		orphan := &entry{sub: e.sub}
		orphan.sub.ResourceURI = unusable.URI
		orphanHeld = m.unsubscribeAt(ctx, orphan) != nil
	}
	if err == nil {
		e.sub.State, e.sub.ResourceURI, e.sub.ProducerSubscriptionID = store.StateActive, uri, id
		e.sub.Expiry, e.sub.FailureCount, e.sub.LastError, e.sub.NextAttemptAt = expiry, 0, "", time.Time{}
		e.activatedAt, e.nextRenewAt, e.renewFails = now, time.Time{}, 0
		m.observeAttempt(e.sub.Kind, "success")
		logger.EeLog.Infof("%s subscription %s at %s %s is ACTIVE: %s (expiry %v)",
			e.sub.Kind, e.sub.CorrID, peer, e.sub.ProducerNfInstanceID, uri, expiry)
		m.persist(ctx, e)
		return
	}
	e.sub.LastError = err.Error()
	switch outcome(err) {
	case interop.Retryable:
		e.sub.FailureCount++
		e.sub.State, e.sub.NextAttemptAt = store.StateRetryWait, now.Add(m.opts.Jitter(m.backoff(e.sub.FailureCount)))
		m.observeAttempt(e.sub.Kind, "retryable")
		logger.EeLog.Warnf("%s subscription at %s %s failed, retrying at %s: %v",
			e.sub.Kind, peer, e.sub.ProducerNfInstanceID, e.sub.NextAttemptAt.Format(time.RFC3339), err)
		if outcomeUnknown(err) || orphanHeld {
			m.rotateCorrID(ctx, e)
			return
		}
	case interop.Unsupported:
		e.sub.FailureCount++
		e.sub.State, e.sub.NextAttemptAt = store.StateUnsupported, now.Add(m.opts.RetryUnsupported)
		m.observeAttempt(e.sub.Kind, "unsupported")
		// One line per attempt, every retry.unsupportedRetry: no log flood.
		logger.EeLog.Infof("%s %s does not support the subscription (%v); next attempt in %s",
			peer, e.sub.ProducerNfInstanceID, err, m.opts.RetryUnsupported)
	default:
		e.sub.FailureCount++
		// A producer that refused the subscription is tried again after retry.unsupportedRetry,
		// with one log line per attempt.
		e.sub.State, e.sub.NextAttemptAt = store.StateRejected, now.Add(m.opts.RetryUnsupported)
		m.observeAttempt(e.sub.Kind, "rejected")
		logger.EeLog.Warnf("%s subscription rejected by %s %s; next attempt in %s, or when the producer changes: %v",
			e.sub.Kind, peer, e.sub.ProducerNfInstanceID, m.opts.RetryUnsupported, err)
	}
	m.persist(ctx, e)
}

// addressHeld returns another entry of the same kind whose subscription is at the same API root,
// if there is one: a producer address gets one subscription. The TossiCore
// SMF registers its Service address and takes a new NF instance ID at every start
// (smf/context/context.go), so until the NRF expires the old profile, discovery lists two SMFs
// at one address, and a POST for each would give that SMF two subscriptions. A holder of a kind
// that can be read back (reader; the SMF) is read back first (GET): one the producer no longer
// holds (404) leaves the address free, and its entry backs off like any lost subscription.
// Without an answer, or for a kind that cannot be read back, the address counts as held.
func (m *Manager) addressHeld(ctx context.Context, e *entry) *entry {
	for _, o := range m.entries() {
		if o == e || o.sub.Kind != e.sub.Kind || o.sub.ProducerAPIRoot != e.sub.ProducerAPIRoot ||
			(o.sub.State != store.StateActive && o.sub.State != store.StateRenewing) {
			continue
		}
		if r, ok := m.byKind[o.sub.Kind].(reader); ok && o.sub.ResourceURI != "" {
			peer := m.peer(o.sub.Kind)
			octx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
			got, err := r.read(octx, o.sub.ResourceURI)
			cancel()
			interop.Record(m.opts.Recorder, peer, append(got.deviations, deviationsOf(err)...))
			if isNotFound(err) {
				logger.EeLog.Infof("%s subscription %s of %s is gone at %s; the address is free for %s",
					peer, o.sub.CorrID, o.sub.ProducerNfInstanceID, o.sub.ProducerAPIRoot, e.sub.ProducerNfInstanceID)
				m.resetPending(ctx, o, "the "+peer+" no longer holds it ("+err.Error()+")")
				m.deferTo(o, e)
				continue
			}
		}
		return o
	}
	return nil
}

// deferTo backs e off because holder's subscription serves the same producer address.
func (m *Manager) deferTo(e, holder *entry) {
	now := m.opts.Clock.Now()
	e.sub.FailureCount++
	e.sub.State, e.sub.UpdatedAt = store.StateRetryWait, now
	e.sub.NextAttemptAt = now.Add(m.opts.Jitter(m.backoff(e.sub.FailureCount)))
	e.sub.LastError = fmt.Sprintf("%s %s at the same address holds the subscription (%s)",
		holder.sub.ProducerNfType, holder.sub.ProducerNfInstanceID, holder.sub.CorrID)
	logger.EeLog.Infof("%s subscription for %s %s deferred to %s; next attempt at %s", e.sub.Kind, e.sub.ProducerNfType,
		e.sub.ProducerNfInstanceID, holder.sub.ProducerNfInstanceID, e.sub.NextAttemptAt.Format(time.RFC3339))
	e.dirty = true
	m.updateGauge()
}

// outcomeUnknown says whether a failed create may still have created the subscription at the
// producer without the NWDAF learning where: the request went out and no usable answer came
// back. A connection that could not be made sent nothing; an unusable 201 whose URI is known
// was deleted (subscribe).
func outcomeUnknown(err error) bool {
	var se *client.StatusError
	if errors.As(err, &se) {
		return false
	}
	var unusable *consumer.UnusableCreatedError
	if errors.As(err, &unusable) {
		return unusable.URI == ""
	}
	var op *net.OpError
	return !errors.As(err, &op) || op.Op != "dial"
}

// rotateCorrID replaces the entry by one with a new correlation ID, keeping its state and
// back-off. A subscription the producer may hold under the old ID then notifies an ID this
// NWDAF no longer knows, gets 404 SUBSCRIPTION_NOT_FOUND, and is ended by the producer
// (TS 29.518 §5.3.2.4.1); instead of its duplicates being stored until it expires.
func (m *Manager) rotateCorrID(ctx context.Context, e *entry) {
	old := e.sub
	m.discard(ctx, e)
	m.create(ctx, old.Kind, nfctx.Producer{NfInstanceID: old.ProducerNfInstanceID, NfType: old.ProducerNfType, APIRoot: old.ProducerAPIRoot})
	next := m.lookupKey(old.Key)
	if next == nil {
		return
	}
	next.sub.State, next.sub.NextAttemptAt = old.State, old.NextAttemptAt
	next.sub.FailureCount, next.sub.LastError = old.FailureCount, old.LastError
	logger.EeLog.Warnf("%s subscription %s may exist at %s without a known URI; retrying as %s",
		old.Kind, old.CorrID, old.ProducerNfInstanceID, next.sub.CorrID)
	m.persist(ctx, next)
}

// outcome classifies a request error: an HTTP status by interop.Classify (a 404 on the
// collection counts as unsupported), anything else (no response) as retryable.
func outcome(err error) interop.Outcome {
	var se *client.StatusError
	if !errors.As(err, &se) {
		return interop.Retryable
	}
	if se.Status == http.StatusNotFound {
		return interop.Unsupported
	}
	return interop.Classify(se.Status)
}

func isNotFound(err error) bool {
	var se *client.StatusError
	return errors.As(err, &se) && se.Status == http.StatusNotFound
}

func deviationsOf(err error) []interop.Deviation {
	var de *consumer.DeviationError
	if errors.As(err, &de) {
		return de.Deviations
	}
	return nil
}

// backoff is RetryInitial doubled per failure, at most RetryMax.
func (m *Manager) backoff(failures int) time.Duration {
	d := m.opts.RetryInitial
	for i := 1; i < failures && d < m.opts.RetryMax; i++ {
		d *= 2
	}
	return min(d, m.opts.RetryMax)
}

// renew extends an ACTIVE subscription (state RENEWING).
func (m *Manager) renew(ctx context.Context, e *entry) {
	now := m.opts.Clock.Now()
	e.sub.State, e.sub.UpdatedAt = store.StateRenewing, now
	m.persist(ctx, e)
	octx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	renewed, err := m.byKind[e.sub.Kind].renew(octx, e.sub, m.callbackURI(e.sub.Kind, e.sub.CorrID), m.opts.Clock.Now())
	devs, expiry := renewed.Deviations, renewed.Expiry
	if err != nil {
		devs = append(devs, deviationsOf(err)...)
	}
	peer := m.peer(e.sub.Kind)
	interop.Record(m.opts.Recorder, peer, devs)
	if renewed.URI != "" {
		// TS 29.500 §6.5.3.3 steps 5 and 6: the subscription moved for good.
		logger.EeLog.Infof("%s subscription %s moved from %s to %s", e.sub.Kind, e.sub.CorrID, e.sub.ResourceURI, renewed.URI)
		e.sub.ResourceURI = renewed.URI
	}
	switch {
	case err == nil && !expiry.IsZero() && !expiry.After(now):
		err = fmt.Errorf("%s granted an expiry in the past (%s)", peer, expiry.Format(time.RFC3339))
	case err == nil && !e.sub.Expiry.IsZero() && !expiry.After(e.sub.Expiry):
		// The answer does not extend the subscription (the TossiCore AMF v3.3.2 answers the
		// expiry it was created with): renewing at once again would loop. Retried with back-off
		// like a failed renewal; at expiry the subscription is replaced.
		err = fmt.Errorf("%s answered the renewal with expiry %s, not later than %s", peer,
			expiry.Format(time.RFC3339), e.sub.Expiry.Format(time.RFC3339))
	}
	switch {
	case err == nil:
		e.sub.State, e.sub.Expiry, e.sub.LastError = store.StateActive, expiry, ""
		e.activatedAt, e.nextRenewAt, e.renewFails = now, time.Time{}, 0
		logger.EeLog.Infof("%s subscription %s renewed until %v", e.sub.Kind, e.sub.CorrID, expiry)
	case isNotFound(err):
		logger.EeLog.Warnf("%s subscription %s is gone at the producer; subscribing again", e.sub.Kind, e.sub.CorrID)
		m.resetPending(ctx, e, err.Error())
		m.subscribe(ctx, e)
		return
	default:
		e.renewFails++
		e.sub.State, e.sub.LastError = store.StateActive, err.Error()
		e.nextRenewAt = now.Add(m.opts.Jitter(m.backoff(e.renewFails)))
		if e.nextRenewAt.After(e.sub.Expiry) {
			e.nextRenewAt = e.sub.Expiry
		}
		logger.EeLog.Warnf("renewing %s subscription %s failed, next attempt at %s: %v",
			e.sub.Kind, e.sub.CorrID, e.nextRenewAt.Format(time.RFC3339), err)
	}
	m.persist(ctx, e)
}

// resetPending returns the entry to PENDING for a new producer-side subscription, keeping
// its correlation ID.
func (m *Manager) resetPending(ctx context.Context, e *entry, reason string) {
	now := m.opts.Clock.Now()
	e.sub.State, e.sub.ResourceURI, e.sub.ProducerSubscriptionID = store.StatePending, "", ""
	e.sub.Expiry, e.sub.NextAttemptAt, e.sub.UpdatedAt, e.sub.LastError = time.Time{}, now, now, reason
	e.nextRenewAt, e.renewFails = time.Time{}, 0
	m.persist(ctx, e)
}

// recreate deletes the producer-side subscription (best effort) and the record, before a
// new one is created with a new correlation ID (state RECREATING).
func (m *Manager) recreate(ctx context.Context, e *entry) {
	e.sub.State, e.sub.UpdatedAt = store.StateRecreating, m.opts.Clock.Now()
	m.persist(ctx, e)
	m.unsubscribeAt(ctx, e) //nolint:errcheck // best effort; unsubscribeAt logs and records the failure
	m.discard(ctx, e)
}

// markGone records that the producer left. No DELETE is sent, since the producer is gone, unless
// another producer in the inventory has the same address (addressHeld): then the address
// still answers and may hold the subscription, which is deleted, and the entries waiting for the
// address try again at once.
func (m *Manager) markGone(ctx context.Context, e *entry) {
	logger.EeLog.Infof("%s %s left the inventory; subscription %s is GONE", e.sub.ProducerNfType, e.sub.ProducerNfInstanceID, e.sub.CorrID)
	if m.addressServed(e) {
		if e.sub.ResourceURI != "" {
			m.unsubscribeAt(ctx, e) //nolint:errcheck // best effort; unsubscribeAt logs and records the failure
			e.sub.ResourceURI, e.sub.ProducerSubscriptionID = "", ""
		}
		// The others at the address try again at once: those deferred to e, and those refused
		// (UNSUPPORTED, REJECTED), whose refusal may have come from e's process still answering
		// there (a stock SMF during an upgrade), so they do not wait retry.unsupportedRetry.
		now := m.opts.Clock.Now()
		for _, o := range m.entries() {
			if o != e && o.sub.Kind == e.sub.Kind && o.sub.ProducerAPIRoot == e.sub.ProducerAPIRoot &&
				(o.sub.State == store.StateRetryWait || o.sub.State == store.StateUnsupported || o.sub.State == store.StateRejected) {
				o.sub.NextAttemptAt = now
			}
		}
	}
	e.sub.State, e.sub.UpdatedAt, e.sub.NextAttemptAt = store.StateGone, m.opts.Clock.Now(), time.Time{}
	m.mu.Lock()
	m.gone[e.sub.CorrID] = true
	m.mu.Unlock()
	if m.opts.UesInArea != nil && e.sub.Kind == store.KindAMFEventExposure {
		m.opts.UesInArea.Forget(e.sub.ProducerNfInstanceID)
	}
	if m.opts.UserPlane != nil && e.sub.Kind == store.KindUPFEventExposure {
		m.opts.UserPlane.Forget(e.sub.ProducerNfInstanceID)
	}
	if e.sub.Kind == store.KindSMFEventExposure {
		m.smfInstanceChange()
	}
	if e.sub.Kind == store.KindAMFEventExposure {
		m.amfInstanceChange()
	}
	m.persist(ctx, e)
}

// addressServed says whether another producer in the inventory has e's address.
func (m *Manager) addressServed(e *entry) bool {
	for _, p := range m.opts.Inventory.Producers(e.sub.ProducerNfType) {
		if p.NfInstanceID != e.sub.ProducerNfInstanceID && p.APIRoot == e.sub.ProducerAPIRoot {
			return true
		}
	}
	return false
}

// discard removes an entry and its record.
func (m *Manager) discard(ctx context.Context, e *entry) {
	if e.persisted {
		m.deleteRecord(ctx, e.sub.CorrID, e.sub.Rev)
	}
	m.mu.Lock()
	if m.byKey[e.sub.Key] == e {
		delete(m.byKey, e.sub.Key)
	}
	if m.byCorr[e.sub.CorrID] == e {
		delete(m.byCorr, e.sub.CorrID)
		delete(m.gone, e.sub.CorrID)
	}
	m.mu.Unlock()
	m.updateGauge()
}

// unsubscribeAt deletes the producer-side subscription, if there is one (best effort).
func (m *Manager) unsubscribeAt(ctx context.Context, e *entry) error {
	if e.sub.ResourceURI == "" {
		return nil
	}
	octx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	devs, err := m.byKind[e.sub.Kind].unsubscribe(octx, e.sub.ResourceURI)
	interop.Record(m.opts.Recorder, m.peer(e.sub.Kind), append(devs, deviationsOf(err)...))
	if err != nil {
		logger.EeLog.Warnf("unsubscribe %s %s: %v", e.sub.Kind, e.sub.ResourceURI, err)
	}
	return err
}

// persist writes the entry's state. The in-memory state stays authoritative: what the store
// does not take now is written on a later pass (storePass).
func (m *Manager) persist(ctx context.Context, e *entry) {
	defer m.updateGauge()
	e.dirty = true
	m.flush(ctx, e)
}

// flush writes a dirty entry: its record first if it has none, then its state. It says
// whether the store now has the entry's state.
func (m *Manager) flush(ctx context.Context, e *entry) bool {
	if !e.dirty {
		return true
	}
	if !e.persisted {
		if !m.storeCreate(ctx, e) {
			return false
		}
		if !e.dirty {
			return true
		}
	}
	if e.revUnknown && !m.reload(ctx, e) {
		return false
	}
	sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	stored, err := m.opts.Store.Subscriptions().Update(sctx, e.sub, uuid.NewString())
	if err == nil {
		e.sub.Rev, e.sub.LastTransitionID, e.dirty = stored.Rev, stored.LastTransitionID, false
		return true
	}
	logger.EeLog.Warnf("store: update %s subscription %s to %s: %v (written later)", e.sub.Kind, e.sub.CorrID, e.sub.State, err)
	switch {
	case errors.Is(err, store.ErrUnknownOutcome), errors.Is(err, store.ErrConflict):
		e.revUnknown = true
	case errors.Is(err, store.ErrNotFound):
		e.persisted = false // removed from the store: stored again from the entry
	}
	return false
}

// reload takes the stored revision, after an update of unknown outcome or a conflict: the
// in-memory state is then written over the stored one (this NWDAF is the records' only
// writer: its Deployment uses the Recreate strategy).
func (m *Manager) reload(ctx context.Context, e *entry) bool {
	sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	cur, err := m.opts.Store.Subscriptions().Get(sctx, e.sub.CorrID)
	switch {
	case errors.Is(err, store.ErrNotFound):
		e.persisted, e.revUnknown = false, false
		return false
	case err != nil:
		logger.EeLog.Warnf("store: read %s subscription %s back: %v", e.sub.Kind, e.sub.CorrID, err)
		return false
	}
	e.sub.Rev, e.sub.LastTransitionID, e.revUnknown = cur.Rev, cur.LastTransitionID, false
	return true
}

// storeCreate stores the entry's record and says whether it did. A Create is
// repeated unchanged until it lands, so that a repeat after an unknown outcome is
// recognised. A key held by another record is that record's to give up first (adoptHeld).
func (m *Manager) storeCreate(ctx context.Context, e *entry) bool {
	if e.created == nil {
		c := e.sub
		c.Rev, c.LastTransitionID = 0, ""
		e.created = &c
	}
	create := func() (store.Subscription, error) {
		sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
		defer cancel()
		return m.opts.Store.Subscriptions().Create(sctx, *e.created)
	}
	stored, err := create()
	var held *store.ExistsError
	if errors.As(err, &held) && held.CorrID != e.sub.CorrID {
		if !m.adoptHeld(ctx, e, held.CorrID) {
			return false
		}
		stored, err = create()
	}
	if err != nil {
		logger.EeLog.Warnf("store: create %s subscription %s for %s %s: %v (nothing is sent to the producer before it is stored)",
			e.sub.Kind, e.sub.CorrID, e.sub.ProducerNfType, e.sub.ProducerNfInstanceID, err)
		return false
	}
	sent := store.NormalizeSubscription(*e.created)
	e.persisted, e.created, e.revUnknown = true, nil, false
	e.sub.Rev, e.sub.LastTransitionID = stored.Rev, stored.LastTransitionID
	e.dirty = !store.SameCreate(store.NormalizeSubscription(e.sub), sent)
	return true
}

// adoptHeld recovers the record that holds e's key, one this run has not loaded because
// reading the previous run's records failed (*store.ExistsError: the caller adopts it). It says
// whether e's record can now be stored; when the held subscription is kept, it replaces e.
func (m *Manager) adoptHeld(ctx context.Context, e *entry, corrID string) bool {
	sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	held, err := m.opts.Store.Subscriptions().Get(sctx, corrID)
	cancel()
	switch {
	case errors.Is(err, store.ErrNotFound):
		return true
	case err != nil:
		logger.EeLog.Warnf("store: read %s subscription %s, which holds %s: %v", e.sub.Kind, corrID, e.sub.Key, err)
		return false
	}
	return !m.recoverRecord(ctx, held)
}

// storeBackoff schedules the next attempt of a subscription whose record the store did not
// take (the POST is not sent and the state machine backs off).
func (m *Manager) storeBackoff(e *entry) {
	now := m.opts.Clock.Now()
	e.sub.FailureCount++
	e.sub.State, e.sub.UpdatedAt = store.StateRetryWait, now
	e.sub.NextAttemptAt = now.Add(m.opts.Jitter(m.backoff(e.sub.FailureCount)))
	e.sub.LastError = "the subscription record could not be stored"
	e.dirty = true
	m.updateGauge()
}

// deleteRecord removes a record from the store; a deletion that fails is repeated on later
// passes (storePass).
func (m *Manager) deleteRecord(ctx context.Context, corrID string, rev int64) {
	sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	subs := m.opts.Store.Subscriptions()
	err := subs.Delete(sctx, corrID, rev)
	if errors.Is(err, store.ErrConflict) {
		// An update of unknown outcome landed: the record is still this entry's.
		var cur store.Subscription
		if cur, err = subs.Get(sctx, corrID); err == nil {
			err = subs.Delete(sctx, corrID, cur.Rev)
		} else if errors.Is(err, store.ErrNotFound) {
			err = nil
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		logger.EeLog.Warnf("store: delete subscription %s: %v (repeated later)", corrID, err)
		m.staleRecords[corrID] = rev
		return
	}
	delete(m.staleRecords, corrID)
}

// recoverStored applies restart recovery to the records a previous run left (see the
// package comment). A failed read is repeated on later passes.
func (m *Manager) recoverStored(ctx context.Context) {
	sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	subs, err := m.opts.Store.Subscriptions().List(sctx)
	cancel()
	if err != nil {
		logger.EeLog.Warnf("store: list stored subscriptions: %v (repeated on the next pass)", err)
		return
	}
	for _, s := range subs {
		if m.byKind[s.Kind] == nil {
			continue
		}
		m.beat(maxWait)
		m.mu.Lock()
		own := m.byCorr[s.CorrID] != nil
		m.mu.Unlock()
		if !own {
			m.recoverRecord(ctx, s)
		}
	}
	m.recovered.Store(true)
}

// recoverRecord applies restart recovery to one record of a previous run and says whether it was
// kept. A record is kept only while no entry of this run holds anything at the producer for
// its key.
func (m *Manager) recoverRecord(ctx context.Context, s store.Subscription) bool {
	m.mu.Lock()
	_, discarded := m.staleRecords[s.CorrID]
	m.mu.Unlock()
	if discarded {
		// This run's own record, discarded already (its producer side too): only the store
		// deletion is left.
		m.deleteRecord(ctx, s.CorrID, s.Rev)
		return false
	}
	e := &entry{sub: s, persisted: true}
	current := m.lookupKey(s.Key)
	free := current == nil || (!current.persisted && current.sub.ResourceURI == "")
	switch {
	case s.State == store.StateGone && free:
		// Kept for audit until 24 h after it became GONE; no DELETE, the producer left.
		logger.EeLog.Infof("%s subscription %s of a previous run is GONE; record kept until %s", s.Kind, s.CorrID,
			s.UpdatedAt.Add(goneRetention).Format(time.RFC3339))
		m.replace(current, e)
		m.updateGauge()
		return true
	case s.State == store.StateGone:
		m.discard(ctx, e)
		return false
	case free && !m.addressTaken(e) && m.keepRead(ctx, e):
		m.replace(current, e)
		return true
	}
	if err := m.unsubscribeAt(ctx, e); err == nil && s.ResourceURI != "" {
		logger.EeLog.Infof("deleted %s subscription %s left by a previous run", s.Kind, s.ResourceURI)
	}
	m.discard(ctx, e)
	return false
}

// addressTaken says whether an entry of another key holds a subscription at e's API root: a
// producer address gets one subscription, also when a record is recovered after this run
// subscribed for the SMF's new NF instance ID.
func (m *Manager) addressTaken(e *entry) bool {
	for _, o := range m.entries() {
		if o.sub.Key != e.sub.Key && o.sub.Kind == e.sub.Kind && o.sub.ProducerAPIRoot == e.sub.ProducerAPIRoot &&
			(o.sub.State == store.StateActive || o.sub.State == store.StateRenewing) {
			return true
		}
	}
	return false
}

// replace puts e in the place of current, an entry that holds nothing in the store or at the
// producer.
func (m *Manager) replace(current, e *entry) {
	m.mu.Lock()
	if current != nil {
		delete(m.byKey, current.sub.Key)
		delete(m.byCorr, current.sub.CorrID)
		delete(m.gone, current.sub.CorrID)
	}
	m.byKey[e.sub.Key] = e
	m.byCorr[e.sub.CorrID] = e
	if e.sub.State == store.StateGone {
		m.gone[e.sub.CorrID] = true
	}
	m.mu.Unlock()
}

// keepRead reads a subscription of a previous run back (GET, kept on 200), for a kind that can be
// read back (reader; the SMF), and makes e ACTIVE if the producer still holds it as this NWDAF
// would request it now. Anything else, a 404, a 501 (TossiCore SMF v4.3.3) or no answer, means it
// is not kept.
func (m *Manager) keepRead(ctx context.Context, e *entry) bool {
	s := e.sub
	k := m.byKind[s.Kind]
	r, ok := k.(reader)
	if !ok || !k.enabled() || s.ResourceURI == "" ||
		(s.State != store.StateActive && s.State != store.StateRenewing) {
		return false
	}
	peer := m.peer(s.Kind)
	octx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	got, err := r.read(octx, s.ResourceURI)
	cancel()
	interop.Record(m.opts.Recorder, peer, append(got.deviations, deviationsOf(err)...))
	if got.uri != "" {
		e.sub.ResourceURI = got.uri // TS 29.500 §6.5.3.3: later requests, the DELETE too, go there
	}
	now := m.opts.Clock.Now()
	expiry := s.Expiry
	if got.expiry != nil {
		expiry = *got.expiry
	}
	reason := ""
	switch {
	case err != nil:
		reason = err.Error()
	case !expiry.IsZero() && !expiry.After(now):
		reason = "it has expired (" + expiry.Format(time.RFC3339) + ")"
	default:
		reason = r.mismatch(got, s.CorrID, m.callbackURI(s.Kind, s.CorrID))
	}
	if reason != "" {
		logger.EeLog.Infof("%s subscription %s of a previous run (%s) not kept: %s", peer, s.CorrID, e.sub.ResourceURI, reason)
		return false
	}
	activated := s.UpdatedAt
	if activated.IsZero() || activated.After(now) || (!expiry.IsZero() && !activated.Before(expiry)) {
		activated = now
	}
	e.sub.State, e.sub.Expiry, e.sub.LastError = store.StateActive, expiry, ""
	e.sub.NextAttemptAt, e.sub.UpdatedAt = time.Time{}, now
	e.activatedAt = activated
	e.unserved, e.servedKnown = nil, false
	if sr, ok := r.(servedReader); ok {
		e.unserved, e.servedKnown = sr.unservedOf(got)
	}
	logger.EeLog.Infof("%s subscription %s of a previous run kept: %s (expiry %v)", peer, s.CorrID, e.sub.ResourceURI, expiry)
	m.persist(ctx, e)
	return true
}

// Unsubscribe deletes every producer-side subscription when
// unsubscribeOnShutdown is set, bounded by ctx, and removes the records. It is called once
// Run has returned.
func (m *Manager) Unsubscribe(ctx context.Context) error {
	if !m.opts.UnsubscribeOnShutdown {
		return nil
	}
	// In parallel: the deadline is shared, and a producer that does not answer must not use it
	// up for the others.
	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
	)
	for _, e := range m.entries() {
		if e.sub.State == store.StateGone {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.unsubscribeAt(ctx, e); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
				return
			}
			m.discard(ctx, e)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (m *Manager) lookupKey(key string) *entry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.byKey[key]
}

// entries returns the entries sorted by key, so passes act in a stable order.
func (m *Manager) entries() []*entry {
	m.mu.Lock()
	out := make([]*entry, 0, len(m.byKey))
	for _, e := range m.byKey {
		out = append(out, e)
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].sub.Key < out[j].sub.Key })
	return out
}

func (m *Manager) observeAttempt(kind store.Kind, result string) {
	if m.opts.Recorder != nil {
		m.opts.Recorder.ObserveEESubscribe(string(kind), result)
	}
}

// updateGauge sets nwdaf_ee_subscriptions for every kind and state.
func (m *Manager) updateGauge() {
	m.reportSMFCollection() // every state change ends here (persist)
	m.reportAMFCollection()
	if m.opts.Recorder == nil {
		return
	}
	counts := map[store.Kind]map[store.State]int{}
	m.mu.Lock()
	for _, e := range m.byKey {
		if counts[e.sub.Kind] == nil {
			counts[e.sub.Kind] = map[store.State]int{}
		}
		counts[e.sub.Kind][e.sub.State]++
	}
	m.mu.Unlock()
	for _, k := range m.kinds {
		kind := k.info().Kind
		for _, s := range states {
			m.opts.Recorder.SetEESubscriptions(string(kind), string(s), counts[kind][s])
		}
	}
}

// Subscriptions returns a copy of the current subscriptions, sorted by key, for tests and
// diagnostics. While Run runs, the copy is taken by its loop (which alone changes them).
func (m *Manager) Subscriptions() []store.Subscription {
	reply := make(chan []store.Subscription, 1)
	select {
	case m.snapshot <- reply:
		return <-reply
	case <-m.done:
		return m.copySubscriptions()
	}
}

func (m *Manager) copySubscriptions() []store.Subscription {
	var out []store.Subscription
	for _, e := range m.entries() {
		out = append(out, e.sub)
	}
	return out
}

// subscribedEvents returns the event types requested for a kind.
func (m *Manager) subscribedEvents(kind store.Kind) []string { return m.byKind[kind].events() }
