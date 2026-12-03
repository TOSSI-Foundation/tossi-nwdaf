// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package nfstatus keeps the inventory of producer NF instances current:
//   - discovery reconciliation every reconcileInterval (TS 29.510 §5.3.2.2), which also
//     catches producers that expire silently (the TossiCore NRF sends no notification then);
//   - NFStatusNotify handling (TS 29.510 §5.2.2.6), with NFProfileRetrieval when the
//     notification carries no profile (the TossiCore NRF never sends one);
//   - only when Options.StatusSubscriptions is set (nrf.statusSubscriptions, default
//     false): one NRF status subscription per producer NF type (NFStatusSubscribe,
//     TS 29.510 §5.2.2.5), retried until it succeeds and renewed before its validityTime,
//     and deleted at shutdown.
//
// With status subscriptions disabled the manager never sends NFStatusSubscribe or
// NFStatusUnsubscribe. The TossiCore NRF v3.1.2 never expires a status subscription and
// fails the NFRegister of every matching NF while the subscription's callback is
// unreachable, so a subscription left behind by an NWDAF that died blocks AMF and SMF
// registration.
package nfstatus

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// NRF is the part of the NRF client the manager uses.
type NRF interface {
	Discover(ctx context.Context, targetType gen.NFType, service gen.ServiceName, requesterID string) (*consumer.DiscoveryResult, error)
	SubscribeStatus(ctx context.Context, sub gen.SubscriptionData) (*consumer.StatusSubscription, error)
	UnsubscribeStatus(ctx context.Context, uri string) error
	NotificationProfile(ctx context.Context, notif gen.NotificationData) (*gen.NFProfile, []interop.Deviation, error)
}

// Options configures a Manager.
type Options struct {
	NRF       NRF
	Inventory *nfctx.Inventory
	// NfTypes are the producer NF types to follow (nrf.statusSubscriptionNfTypes).
	NfTypes []gen.NFType
	// LoadNfTypes are further NF types followed by discovery alone, for their status and
	// load (dataCollection.nrfLoad.nfTypes): no status subscription, no Event Exposure.
	LoadNfTypes []gen.NFType
	// StatusSubscriptions enables the NRF status subscriptions (nrf.statusSubscriptions).
	// When false, producers are followed by discovery alone.
	StatusSubscriptions bool
	// NotifyURI is the NWDAF's NFStatusNotify callback.
	NotifyURI    string
	NfInstanceID string // the NWDAF's own NF instance ID (requester)
	// ReconcileInterval is the discovery period (nrf.reconcileInterval, default 60 s).
	ReconcileInterval time.Duration
	// RetryInterval spaces failed subscription attempts.
	RetryInterval time.Duration
	// SubscriptionValidity is the validityTime requested (an NRF may shorten or ignore it).
	SubscriptionValidity time.Duration
	// Static producers (dataCollection.staticProducers) are always in the inventory.
	Static []nfctx.Producer
	// OperationTimeout bounds each NRF request.
	OperationTimeout time.Duration
	Clock            clock.Clock
	// Deviations counts the tolerated departures from 3GPP in NRF responses and
	// notifications.
	Deviations interop.Recorder
	// Heartbeat, when set, is told before each wait how long the loop will wait (the
	// liveness watchdog).
	Heartbeat func(within time.Duration)
	// LoadObserver, when set, gets every REGISTERED producer profile read from NFDiscover or
	// NFStatusNotify, for the load the producer reports.
	LoadObserver func(gen.NrfDiscNFProfile)
	// DiscoveryObserver, when set, gets the result of every successful discovery of a
	// followed NF type, for the NF status history of NF_LOAD.
	DiscoveryObserver func(nfType string, profiles []gen.NrfDiscNFProfile)
}

// Defaults for Options.
const (
	DefaultReconcileInterval    = 60 * time.Second
	DefaultRetryInterval        = 10 * time.Second
	DefaultSubscriptionValidity = 24 * time.Hour
	DefaultOperationTimeout     = 10 * time.Second
	// queueSize bounds notifications waiting to be handled. The callback never waits:
	// when the queue is full the notification is dropped and the next reconciliation
	// repairs the inventory.
	queueSize = 256
)

// Manager runs the loop of package nfstatus.
type Manager struct {
	opts  Options
	queue chan gen.NotificationData

	mu   sync.Mutex
	subs map[gen.NFType]*consumer.StatusSubscription
	// stale holds replaced subscriptions whose NFStatusUnsubscribe failed. They are deleted
	// again until the NRF confirms, never left to expire: the TossiCore NRF ignores
	// validityTime.
	stale []*consumer.StatusSubscription
	done  chan struct{}
}

// New returns a Manager; Run starts it.
func New(opts Options) *Manager {
	if opts.ReconcileInterval <= 0 {
		opts.ReconcileInterval = DefaultReconcileInterval
	}
	if opts.RetryInterval <= 0 {
		opts.RetryInterval = DefaultRetryInterval
	}
	if opts.SubscriptionValidity <= 0 {
		opts.SubscriptionValidity = DefaultSubscriptionValidity
	}
	if opts.OperationTimeout <= 0 {
		opts.OperationTimeout = DefaultOperationTimeout
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &Manager{
		opts: opts, queue: make(chan gen.NotificationData, queueSize),
		subs: map[gen.NFType]*consumer.StatusSubscription{}, done: make(chan struct{}),
	}
}

// Notify queues an NFStatusNotify for the loop and returns at once; false means the queue
// was full and the notification was dropped (reconciliation repairs the inventory). The
// callback must not wait: in TossiCore a failed notification fails the registering NF's
// NFRegister (the NRF's producer/nf_management.go).
func (m *Manager) Notify(n gen.NotificationData) bool {
	select {
	case m.queue <- n:
		return true
	default:
		logger.NrfLog.Warnw("NF status notification dropped: the queue is full (the next reconciliation repairs the inventory)", "event", n.Event, "nf_instance_uri", n.NfInstanceUri)
		return false
	}
}

// Run subscribes, discovers, and then handles notifications and reconciles until ctx
// ends. It is started after the first readiness and dataCollection.startDelay.
func (m *Manager) Run(ctx context.Context) {
	defer close(m.done)
	for _, p := range m.opts.Static {
		p.Source = nfctx.SourceStatic
		m.opts.Inventory.Upsert(p, false)
	}
	clk := m.opts.Clock
	if !m.opts.StatusSubscriptions {
		logger.NrfLog.Infow("NRF status subscriptions off (nrf.statusSubscriptions false): this NRF never expires them "+
			"and fails NFRegister when a notification fails, so NFs are followed by discovery",
			"nf_types", m.opts.NfTypes, "discovery_every", m.opts.ReconcileInterval)
	}
	m.ensureSubscriptions(ctx)
	m.reconcile(ctx)
	nextReconcile := clk.Now().Add(m.opts.ReconcileInterval)
	for {
		wait := nextReconcile.Sub(clk.Now())
		if m.subscriptionWorkPending() && wait > m.opts.RetryInterval {
			wait = m.opts.RetryInterval
		}
		if m.opts.Heartbeat != nil {
			m.opts.Heartbeat(wait)
		}
		select {
		case <-ctx.Done():
			return
		case n := <-m.queue:
			m.handle(ctx, n)
			continue
		case <-clk.After(wait):
		}
		m.ensureSubscriptions(ctx)
		if !clk.Now().Before(nextReconcile) {
			m.reconcile(ctx)
			nextReconcile = clk.Now().Add(m.opts.ReconcileInterval)
		}
	}
}

// SetNotifyURI replaces the callback URI before Run starts (the runtime knows the SBI
// port only once its listener is bound when the configured port is 0).
func (m *Manager) SetNotifyURI(uri string) { m.opts.NotifyURI = uri }

// Done is closed when Run has returned.
func (m *Manager) Done() <-chan struct{} { return m.done }

func (m *Manager) opCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, m.opts.OperationTimeout)
}

// renewMargin is how long before its validityTime a subscription is renewed: two
// reconcile intervals, because the next check comes one interval after the end of the
// current reconciliation, which can itself take time; a failed renewal gets another try.
func (m *Manager) renewMargin() time.Duration { return 2 * m.opts.ReconcileInterval }

// subscriptionWorkPending reports a status subscription to create, or a replaced one to
// delete; both are retried after RetryInterval. Always false when subscriptions are
// disabled.
func (m *Manager) subscriptionWorkPending() bool {
	if !m.opts.StatusSubscriptions {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.subs) < len(m.opts.NfTypes) || len(m.stale) > 0
}

// ensureSubscriptions creates the missing status subscriptions and renews those whose
// validityTime is closer than renewMargin (a new subscription replaces the old one,
// which is then deleted). It does nothing when status subscriptions are disabled.
func (m *Manager) ensureSubscriptions(ctx context.Context) {
	if !m.opts.StatusSubscriptions {
		return
	}
	m.deleteStale(ctx)
	now := m.opts.Clock.Now()
	for _, t := range m.opts.NfTypes {
		m.mu.Lock()
		cur := m.subs[t]
		m.mu.Unlock()
		if cur != nil && (cur.ValidityTime.IsZero() || cur.ValidityTime.Sub(now) > m.renewMargin()) {
			continue
		}
		req, err := consumer.StatusSubscriptionRequest(t, m.opts.NotifyURI, m.opts.NfInstanceID, now.Add(m.opts.SubscriptionValidity))
		if err != nil {
			logger.NrfLog.Errorw("NRF status subscription failed", "nf_type", t, "error", err)
			continue
		}
		octx, cancel := m.opCtx(ctx)
		sub, err := m.opts.NRF.SubscribeStatus(octx, req)
		cancel()
		if err != nil {
			logger.NrfLog.Warnw("NRF status subscription failed, retrying", "nf_type", t, "retry_in", m.opts.RetryInterval, "error", err)
			continue
		}
		for _, d := range sub.Deviations {
			logger.NrfLog.Debugw("NFStatusSubscribe response deviation", "d", d)
		}
		interop.Record(m.opts.Deviations, consumer.PeerNRF, sub.Deviations)
		m.mu.Lock()
		m.subs[t] = sub
		m.mu.Unlock()
		logger.NrfLog.Infow("Subscribed to NRF status", "nf_type", t, "uri", sub.URI)
		if cur != nil {
			m.replaced(ctx, t, cur)
		}
	}
}

// replaced deletes a subscription that a renewal replaced. If the NRF does not confirm,
// the subscription is kept for deleteStale and Unsubscribe: a local validityTime says
// nothing about what the NRF still holds.
func (m *Manager) replaced(ctx context.Context, t gen.NFType, sub *consumer.StatusSubscription) {
	octx, cancel := m.opCtx(ctx)
	defer cancel()
	if err := m.opts.NRF.UnsubscribeStatus(octx, sub.URI); err != nil {
		logger.NrfLog.Warnw("Unsubscribing the replaced NRF status subscription failed, retrying", "nf_type", t, "uri", sub.URI, "retry_in", m.opts.RetryInterval, "error", err)
		m.mu.Lock()
		m.stale = append(m.stale, sub)
		m.mu.Unlock()
	}
}

// deleteStale retries the deletion of replaced subscriptions.
func (m *Manager) deleteStale(ctx context.Context) {
	m.mu.Lock()
	stale := m.stale
	m.stale = nil
	m.mu.Unlock()
	var keep []*consumer.StatusSubscription
	for _, sub := range stale {
		octx, cancel := m.opCtx(ctx)
		err := m.opts.NRF.UnsubscribeStatus(octx, sub.URI)
		cancel()
		if err != nil {
			logger.NrfLog.Warnw("Unsubscribing the replaced NRF status subscription failed again", "uri", sub.URI, "error", err)
			keep = append(keep, sub)
			continue
		}
		logger.NrfLog.Infow("Replaced NRF status subscription deleted", "uri", sub.URI)
	}
	m.mu.Lock()
	m.stale = append(keep, m.stale...)
	m.mu.Unlock()
}

// reconcile runs discovery for every followed NF type and applies the result.
func (m *Manager) reconcile(ctx context.Context) {
	for _, t := range m.opts.NfTypes {
		service, ok := consumer.EventExposureService[t]
		if !ok {
			continue
		}
		m.reconcileType(ctx, t, service, service)
	}
	// The NF types followed for status and load only are discovered without a service
	// filter; their API root, from one service every TossiCore release of the NF registers,
	// only maps their pods to the instance (resource metrics). A type without such a service
	// (the UPF, which offers no SBI service) is discovered and observed all the same, and
	// stays out of the inventory.
	for _, t := range m.opts.LoadNfTypes {
		m.reconcileType(ctx, t, "", consumer.LoadOnlyService[t])
	}
}

// reconcileType discovers the instances of t, filtered on the service filter when it is not
// empty, and reconciles the inventory of t with those that offer the service rootService.
func (m *Manager) reconcileType(ctx context.Context, t gen.NFType, filter, rootService gen.ServiceName) {
	octx, cancel := m.opCtx(ctx)
	res, err := m.opts.NRF.Discover(octx, t, filter, m.opts.NfInstanceID)
	cancel()
	if err != nil {
		// A failed discovery says nothing about the producers: no miss is counted.
		logger.NrfLog.Warnw("NF discovery failed", "nf_type", t, "error", err)
		return
	}
	if m.opts.DiscoveryObserver != nil {
		m.opts.DiscoveryObserver(string(t), res.Profiles)
	}
	known := map[string]string{}
	for _, p := range m.opts.Inventory.Producers(string(t)) {
		known[p.NfInstanceID] = p.APIRoot
	}
	present := make([]nfctx.Producer, 0, len(res.Profiles))
	for _, p := range res.Profiles {
		if p.NfStatus != gen.NFStatusREGISTERED || p.NfInstanceId == m.opts.NfInstanceID {
			continue
		}
		if m.opts.LoadObserver != nil {
			m.opts.LoadObserver(p)
		}
		if rootService == "" {
			continue // observed only: no service gives it an API root
		}
		root, devs, err := consumer.ServiceEndpoint(p, rootService)
		if err != nil {
			logger.NrfLog.Debugw("Discovered skipped", "t", t, "nf_instance", p.NfInstanceId, "error", err)
			continue
		}
		if known[p.NfInstanceId] != root {
			// Counted when the producer or its API root is new: an unchanged discovery
			// result adds nothing.
			interop.Record(m.opts.Deviations, string(t), devs)
		}
		present = append(present, nfctx.Producer{
			NfInstanceID: p.NfInstanceId, NfType: string(t), APIRoot: root, Source: nfctx.SourceDiscovery,
		})
	}
	m.opts.Inventory.Reconcile(string(t), present)
}

// handle applies one NFStatusNotify.
func (m *Manager) handle(ctx context.Context, n gen.NotificationData) {
	id, err := interop.NfInstanceID(n.NfInstanceUri)
	if err != nil {
		logger.NrfLog.Warnw("NF status notification ignored", "why", err)
		return
	}
	if n.Event == gen.NFDEREGISTERED {
		m.opts.Inventory.Remove(id)
		return
	}
	octx, cancel := m.opCtx(ctx)
	profile, devs, err := m.opts.NRF.NotificationProfile(octx, n)
	cancel()
	for _, d := range devs {
		logger.NrfLog.Debugw("NFStatusNotify deviation", "d", d)
	}
	interop.Record(m.opts.Deviations, consumer.PeerNRF, devs)
	switch {
	case errors.Is(err, consumer.ErrNotFound):
		m.opts.Inventory.Remove(id) // gone again before its profile could be read
		return
	case err != nil:
		logger.NrfLog.Warnw("NF status notification not applied (the next reconciliation repairs the inventory)", "event", n.Event, "nf_instance", id, "error", err)
		return
	case profile == nil:
		return
	}
	t := profile.NfType
	if !m.follows(t) {
		return
	}
	dp, err := consumer.DiscoveryProfile(profile)
	if err != nil {
		logger.NrfLog.Warnw("NF status notification not applied", "event", n.Event, "nf_instance", id, "error", err)
		return
	}
	if m.opts.LoadObserver != nil && dp.NfStatus == gen.NFStatusREGISTERED && dp.NfInstanceId == id {
		m.opts.LoadObserver(dp)
	}
	root, rootDevs, err := consumer.ServiceEndpoint(dp, consumer.EventExposureService[t])
	if err != nil || profile.NfStatus != gen.NFStatusREGISTERED {
		// No longer a usable producer (service withdrawn, or not REGISTERED).
		m.opts.Inventory.Remove(id)
		return
	}
	interop.Record(m.opts.Deviations, string(t), rootDevs)
	m.opts.Inventory.Upsert(nfctx.Producer{
		NfInstanceID: id, NfType: string(t), APIRoot: root, Source: nfctx.SourceNotification,
	}, n.Event == gen.NFPROFILECHANGED)
}

func (m *Manager) follows(t gen.NFType) bool {
	for _, f := range m.opts.NfTypes {
		if f == t {
			return true
		}
	}
	return false
}

// Unsubscribe deletes every status subscription, including replaced ones not yet deleted,
// bounded by ctx. It is called once Run has stopped. With status
// subscriptions disabled there is none, and it sends nothing.
func (m *Manager) Unsubscribe(ctx context.Context) error {
	m.mu.Lock()
	subs, stale := m.subs, m.stale
	m.subs, m.stale = map[gen.NFType]*consumer.StatusSubscription{}, nil
	m.mu.Unlock()
	var errs []error
	for t, sub := range subs {
		if err := m.opts.NRF.UnsubscribeStatus(ctx, sub.URI); err != nil {
			errs = append(errs, fmt.Errorf("NRF status unsubscription of %s: %w", t, err))
		}
	}
	for _, sub := range stale {
		if err := m.opts.NRF.UnsubscribeStatus(ctx, sub.URI); err != nil {
			errs = append(errs, fmt.Errorf("NRF status unsubscription of the replaced subscription %s: %w", sub.URI, err))
		}
	}
	return errors.Join(errs...)
}

// Subscriptions returns the current status subscriptions, for tests and diagnostics.
func (m *Manager) Subscriptions() map[gen.NFType]consumer.StatusSubscription {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[gen.NFType]consumer.StatusSubscription, len(m.subs))
	for t, s := range m.subs {
		out[t] = *s
	}
	return out
}
