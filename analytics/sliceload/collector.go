// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package sliceload provides SLICE_LOAD_LEVEL statistics: the number of active PDU
// sessions per configured S-NSSAI, from one slice-filtered Nsmf_EventExposure subscription
// per (SMF instance, S-NSSAI), relative to the operator-configured capacity of the slice.
//
// The collector is memory-only and aggregate-only: per subscription it keeps the number of
// PDU_SES_EST minus PDU_SES_REL received, nothing per UE or per session. The SMF's immediate
// report (ImmeRep) gives the sessions already established at every (re)subscription, so the
// counts are rebuilt after a restart without any stored state. SUPIs in the notifications are
// neither read, stored, hashed nor logged.
package sliceload

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/google/uuid"
)

// CollectorName is the "collector" label of the provenance of the slice statistics.
const CollectorName = "smf/nsmf-event-exposure(snssai)"

// Retention is how long the per-slice samples are kept.
const Retention = time.Hour

// Slice is a configured S-NSSAI and its capacity in PDU sessions.
type Slice struct {
	Snssai   gen.Snssai
	Capacity int
}

// Key is the canonical form of an S-NSSAI: "sst" or "sst-sd" (TS 29.571), sd in lower case.
func Key(s gen.Snssai) string {
	if s.Sd == nil || *s.Sd == "" {
		return fmt.Sprint(s.Sst)
	}
	return fmt.Sprintf("%d-%s", s.Sst, strings.ToLower(*s.Sd))
}

// SMF is the part of consumer.EventExposure the collector uses.
type SMF interface {
	SmfSubscribe(ctx context.Context, apiRoot string, req gen.NsmfEventExposure) (*consumer.SmfCreated, error)
	SmfRenew(ctx context.Context, uri string, req gen.NsmfEventExposure) (consumer.Renewed, error)
	SmfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error)
}

// Producers lists the followed producers (nfctx.Inventory implements it).
type Producers interface {
	Producers(nfType string) []nfctx.Producer
}

// Recorder counts the collector's outcomes (metrics.Metrics implements it); no label
// carries a UE identity.
type Recorder interface {
	SetSliceSubscriptions(active int)
	ObserveSliceEvent(event, result string)
}

// Options configures the collector.
type Options struct {
	Slices       []Slice
	Producers    Producers
	SMF          SMF
	NfInstanceID string
	// CallbackRoot is .../nnwdaf-callback/v1; notifications go to CallbackRoot +
	// "/smf-slice-events/{corrId}" (callback.SMFSliceEventsPath).
	CallbackRoot    string
	RequestedExpiry time.Duration
	SampleInterval  time.Duration
	// Settle is how long after the 201 a subscription's count is not used yet, so that the
	// immediate report sent after the response has arrived (default SampleInterval).
	Settle         time.Duration
	RetryInitial   time.Duration // default 5 s
	RetryMax       time.Duration // default 5 min
	RequestTimeout time.Duration // default 10 s
	Clock          clock.Clock
	NewID          func() string
	Recorder       Recorder
	Heartbeat      func(within time.Duration)
}

type trackerState int

const (
	creating trackerState = iota // POST sent; notifications may already arrive
	active                       // 201 received
	waiting                      // failed or ended; recreated at next
)

// tracker is one SMF subscription for one slice. Every field is guarded by Collector.mu.
type tracker struct {
	slice   int
	apiRoot string
	// nfIDs are the SMF instance IDs listed at apiRoot at the last pass. An ID new at the address
	// means the SMF there restarted (the TossiCore SMF takes a new ID at every start) and has lost
	// the subscription.
	nfIDs map[string]bool
	// shared is set when the subscription was created while more than one instance ID was listed
	// at apiRoot (a restarted SMF's old profile still in the NRF): the old instance, if it still
	// answered, may hold it. When one of those IDs leaves, the subscription is made again.
	shared  bool
	corrID  string
	uri     string
	state   trackerState
	since   time.Time // 201 received
	expiry  time.Time
	next    time.Time // renewal (active) or retry (waiting)
	backoff time.Duration
	// sessions is the number of PDU_SES_EST minus PDU_SES_REL received; inconsistent is set
	// when a release arrived with sessions at 0 (one that was never reported established).
	sessions     int
	inconsistent bool
}

// Sample is the number of active PDU sessions of a slice at one time, over every SMF
// instance followed. Inconsistent marks a count that met a release it had not seen
// established.
type Sample struct {
	At           time.Time
	Sessions     int
	SMFs         int
	Inconsistent bool
}

// Collector holds the slice subscriptions and samples.
type Collector struct {
	o        Options
	mu       sync.Mutex
	trackers map[string]*tracker // by "slice|apiRoot"
	byCorr   map[string]*tracker
	samples  [][]Sample // per slice
	done     chan struct{}
}

// New returns a collector; Run starts it.
func New(o Options) *Collector {
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.NewID == nil {
		o.NewID = uuid.NewString
	}
	if o.Settle <= 0 {
		o.Settle = o.SampleInterval
	}
	if o.RetryInitial <= 0 {
		o.RetryInitial = 5 * time.Second
	}
	if o.RetryMax <= 0 {
		o.RetryMax = 5 * time.Minute
	}
	if o.RequestTimeout <= 0 {
		o.RequestTimeout = 10 * time.Second
	}
	return &Collector{
		o: o, trackers: map[string]*tracker{}, byCorr: map[string]*tracker{},
		samples: make([][]Sample, len(o.Slices)), done: make(chan struct{}),
	}
}

// SetCallbackRoot changes the callback root (the port is known only at bind time in tests).
func (c *Collector) SetCallbackRoot(root string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.o.CallbackRoot = root
}

// Slices returns the configured slices.
func (c *Collector) Slices() []Slice { return c.o.Slices }

// Samples returns a copy of the samples of slice i, oldest first.
func (c *Collector) Samples(i int) []Sample {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Sample(nil), c.samples[i]...)
}

// Done is closed when Run returns.
func (c *Collector) Done() <-chan struct{} { return c.done }

// Run reconciles the subscriptions with the SMF instances followed and samples the counts
// every SampleInterval until ctx ends; then it deletes its subscriptions (best effort).
func (c *Collector) Run(ctx context.Context) {
	defer close(c.done)
	for {
		now := c.o.Clock.Now()
		c.pass(ctx, now)
		if c.o.Heartbeat != nil {
			c.o.Heartbeat(c.o.SampleInterval + 3*c.o.RequestTimeout)
		}
		timer := c.o.Clock.After(c.o.SampleInterval)
		if c.o.Clock.Now().Sub(now) >= time.Millisecond && ctx.Err() == nil {
			continue // the pass took time, or a manual clock moved: sample again now
		}
		select {
		case <-ctx.Done():
			c.shutdown()
			return
		case <-timer:
		}
	}
}

// pass reconciles, renews or retries, then samples.
func (c *Collector) pass(ctx context.Context, now time.Time) {
	smfs := c.o.Producers.Producers(string(gen.NFTypeSMF))
	type wanted struct {
		p     nfctx.Producer
		slice int
		ids   map[string]bool // every instance ID at the API root: two while the NRF lists a restarted SMF's old profile
	}
	want := map[string]wanted{}
	for _, p := range smfs {
		if p.APIRoot == "" {
			continue
		}
		for i := range c.o.Slices {
			key := trackerKey(i, p.APIRoot)
			w, ok := want[key]
			if !ok {
				w = wanted{p: p, slice: i, ids: map[string]bool{}}
			}
			w.ids[p.NfInstanceID] = true
			want[key] = w
		}
	}

	var create, renew, drop []*tracker
	var stale []string
	c.mu.Lock()
	for key, t := range c.trackers {
		if _, ok := want[key]; !ok {
			drop = append(drop, t)
			c.forgetLocked(t)
		}
	}
	for key, w := range want {
		t, ok := c.trackers[key]
		if !ok {
			t = &tracker{slice: w.slice, apiRoot: w.p.APIRoot, nfIDs: w.ids, state: waiting, next: now}
			c.trackers[key] = t
		}
		restarted, left := newID(t.nfIDs, w.ids), newID(w.ids, t.nfIDs)
		t.nfIDs = w.ids
		switch {
		case restarted != "" && t.state == active:
			// The SMF at this address restarted: its subscription is gone, and no event would come
			// until a renewal got 404. Start again; the immediate report rebuilds the count.
			c.restartLocked(t, now, "was lost: SMF instance "+restarted+" is new at this address")
			create = append(create, t)
		case left != "" && t.state == active && t.shared:
			// Created while the instance that has now left was also listed here: it may hold the
			// subscription. End it where it is (if the remaining SMF has it) and start again.
			stale = append(stale, t.uri)
			c.restartLocked(t, now, "may have been at SMF instance "+left+", which left this address")
			create = append(create, t)
		case t.state == waiting && !now.Before(t.next):
			create = append(create, t)
		case t.state == active && !t.expiry.IsZero() && !now.Before(t.expiry):
			// Expired without a renewal: the SMF has ended it; start again.
			c.restartLocked(t, now, "expired")
			create = append(create, t)
		case t.state == active && !now.Before(t.next):
			renew = append(renew, t)
		}
	}
	c.mu.Unlock()

	for _, t := range drop {
		c.unsubscribe(t, "SMF instance no longer followed")
	}
	for _, uri := range stale {
		c.unsubscribeURI(uri)
	}
	for _, t := range create {
		c.create(ctx, t)
	}
	for _, t := range renew {
		if c.renew(ctx, t) {
			c.create(ctx, t) // the SMF no longer has it: subscribe again at once
		}
	}
	c.sample(c.o.Clock.Now())
}

func trackerKey(slice int, apiRoot string) string { return fmt.Sprintf("%d|%s", slice, apiRoot) }

// newID returns an instance ID of now that was not in before (the smallest, for a stable log
// line), or "". With the arguments swapped, it returns an ID that has left.
func newID(before, now map[string]bool) string {
	var ids []string
	for id := range now {
		if !before[id] {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sort.Strings(ids)
	return ids[0]
}

func (c *Collector) request(t *tracker, corrID string) gen.NsmfEventExposure {
	s := c.o.Slices[t.slice].Snssai
	return consumer.SmfSubscriptionRequest(consumer.SmfSubscriptionParams{
		Events: []gen.SmfEvent{gen.SmfEventPDUSESEST, gen.SmfEventPDUSESREL},
		AnyUE:  true, ImmediateReport: true, Expiry: c.o.Clock.Now().Add(c.o.RequestedExpiry),
		NotifyURI: strings.TrimRight(c.o.CallbackRoot, "/") + "/smf-slice-events/" + corrID,
		NotifID:   corrID, NfID: c.o.NfInstanceID, Snssai: &s,
	})
}

// create subscribes; the correlation ID is registered before the POST, because the SMF
// may send the immediate report before the NWDAF has read the 201.
func (c *Collector) create(ctx context.Context, t *tracker) {
	corrID := c.o.NewID()
	c.mu.Lock()
	t.corrID, t.state, t.sessions, t.inconsistent = corrID, creating, 0, false
	c.byCorr[corrID] = t
	req := c.request(t, corrID)
	slice, root := Key(c.o.Slices[t.slice].Snssai), t.apiRoot
	c.mu.Unlock()

	rctx, cancel := context.WithTimeout(ctx, c.o.RequestTimeout)
	created, err := c.o.SMF.SmfSubscribe(rctx, root, req)
	cancel()
	now := c.o.Clock.Now()
	if err == nil && hasUnserved(created) {
		c.unsubscribeURI(created.URI)
		err = errors.New("the SMF did not negotiate PduSessionStatus: PDU_SES_EST is not reported")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byCorr[corrID] != t {
		// Dropped meanwhile (the SMF left the inventory): end what was created.
		if err == nil {
			go c.unsubscribeURI(created.URI)
		}
		return
	}
	if err != nil {
		c.failLocked(t, now, err)
		logger.ConsumerLog.Warnw("Slice load: SMF subscription failed, retrying", "smf", root, "slice", slice, "retry_in", t.backoff, "error", err)
		return
	}
	t.uri, t.state, t.since, t.backoff = created.URI, active, now, 0
	t.shared = len(t.nfIDs) > 1
	t.expiry = created.Expiry
	if t.expiry.IsZero() && req.Expiry != nil {
		t.expiry = *req.Expiry // the 201 states none: the requested one
	}
	t.next = renewAt(now, t.expiry)
	c.gaugeLocked()
	logger.ConsumerLog.Infow("Slice load: subscribed at the SMF", "smf", root, "slice", slice, "until", t.expiry.Format(time.RFC3339))
}

func hasUnserved(created *consumer.SmfCreated) bool {
	for _, ev := range created.Unserved {
		if ev == gen.SmfEventPDUSESEST || ev == gen.SmfEventPDUSESREL {
			return true
		}
	}
	return false
}

// renewAt renews at two thirds of the remaining lifetime, at least 10 s before expiry.
func renewAt(now, expiry time.Time) time.Time {
	left := expiry.Sub(now)
	at := now.Add(2 * left / 3)
	if latest := expiry.Add(-10 * time.Second); at.After(latest) {
		at = latest
	}
	if at.Before(now) {
		at = now
	}
	return at
}

// renew replaces the subscription with a later expiry (PUT). The SMF with Event Exposure
// support keeps the set of sessions it reported to a replaced subscription, so a renewal
// reports nothing again. A 404 means the SMF no longer has it: the count restarts with a
// new one, and renew reports true.
func (c *Collector) renew(ctx context.Context, t *tracker) (restart bool) {
	c.mu.Lock()
	if t.state != active {
		c.mu.Unlock()
		return false
	}
	uri, corrID, req := t.uri, t.corrID, c.request(t, t.corrID)
	c.mu.Unlock()

	rctx, cancel := context.WithTimeout(ctx, c.o.RequestTimeout)
	res, err := c.o.SMF.SmfRenew(rctx, uri, req)
	cancel()
	now := c.o.Clock.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.corrID != corrID || t.state != active {
		return false
	}
	var se *client.StatusError
	switch {
	case err == nil:
		if res.URI != "" {
			t.uri = res.URI
		}
		if !res.Expiry.IsZero() {
			t.expiry = res.Expiry
		}
		t.next = renewAt(now, t.expiry)
	case errors.As(err, &se) && se.Status == http.StatusNotFound:
		c.restartLocked(t, now, "not found at renewal")
		return true
	default:
		// Try again before it expires; at expiry it is recreated.
		t.next = now.Add(min(c.o.RetryInitial, t.expiry.Sub(now)/2))
		logger.ConsumerLog.Warnw("Slice load: renewal at the SMF failed", "smf", t.apiRoot, "error", err)
	}
	return false
}

// restartLocked forgets a subscription the SMF has ended; it is recreated at once.
func (c *Collector) restartLocked(t *tracker, now time.Time, why string) {
	logger.ConsumerLog.Infow("Slice load: SMF subscription ended, subscribing again", "smf", t.apiRoot, "slice", Key(c.o.Slices[t.slice].Snssai), "why", why)
	delete(c.byCorr, t.corrID)
	t.corrID, t.uri, t.state, t.next, t.backoff = "", "", waiting, now, 0
	t.sessions, t.inconsistent = 0, false
	c.gaugeLocked()
}

func (c *Collector) failLocked(t *tracker, now time.Time, _ error) {
	delete(c.byCorr, t.corrID)
	t.corrID, t.uri, t.state = "", "", waiting
	t.sessions, t.inconsistent = 0, false
	if t.backoff == 0 {
		t.backoff = c.o.RetryInitial
	} else {
		t.backoff = min(2*t.backoff, c.o.RetryMax)
	}
	t.next = now.Add(t.backoff)
	c.gaugeLocked()
}

// forgetLocked removes a tracker from the maps.
func (c *Collector) forgetLocked(t *tracker) {
	delete(c.trackers, trackerKey(t.slice, t.apiRoot))
	delete(c.byCorr, t.corrID)
	c.gaugeLocked()
}

func (c *Collector) unsubscribe(t *tracker, why string) {
	c.mu.Lock()
	uri := t.uri
	c.mu.Unlock()
	if uri == "" {
		return
	}
	logger.ConsumerLog.Infow("Slice load: unsubscribing at the SMF", "smf", t.apiRoot, "why", why)
	c.unsubscribeURI(uri)
}

func (c *Collector) unsubscribeURI(uri string) {
	if uri == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.o.RequestTimeout)
	defer cancel()
	if _, err := c.o.SMF.SmfUnsubscribe(ctx, uri); err != nil {
		logger.ConsumerLog.Warnw("Slice load: unsubscribe failed, the SMF ends the subscription at its expiry", "uri", uri, "error", err)
	}
}

// shutdown deletes every subscription.
func (c *Collector) shutdown() {
	c.mu.Lock()
	var uris []string
	for _, t := range c.trackers {
		if t.uri != "" {
			uris = append(uris, t.uri)
		}
		delete(c.byCorr, t.corrID)
	}
	c.trackers = map[string]*tracker{}
	c.gaugeLocked()
	c.mu.Unlock()
	sort.Strings(uris)
	for _, u := range uris {
		c.unsubscribeURI(u)
	}
}

func (c *Collector) gaugeLocked() {
	if c.o.Recorder == nil {
		return
	}
	n := 0
	for _, t := range c.trackers {
		if t.state == active {
			n++
		}
	}
	c.o.Recorder.SetSliceSubscriptions(n)
}

// Notification counts the PDU_SES_EST and PDU_SES_REL of one Nsmf_EventExposure notification
// (TS 29.508 §4.2.2). An unknown correlation ID is answered 404 SUBSCRIPTION_NOT_FOUND, which
// makes the SMF end the subscription (an orphan of an earlier run). Nothing of the
// notification but the event types is read.
func (c *Collector) Notification(_ context.Context, corrID string, n gen.NsmfEventExposureNotification) *gen.ProblemDetails {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.byCorr[corrID]
	if !ok {
		c.observe("", "unknown_subscription")
		return problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "no slice load subscription with this correlation ID")
	}
	for _, ev := range n.EventNotifs {
		switch ev.Event {
		case gen.SmfEventPDUSESEST:
			t.sessions++
			c.observe(string(ev.Event), "counted")
		case gen.SmfEventPDUSESREL:
			if t.sessions == 0 {
				t.inconsistent = true
				c.observe(string(ev.Event), "unmatched")
				continue
			}
			t.sessions--
			c.observe(string(ev.Event), "counted")
		default:
			c.observe(string(ev.Event), "ignored")
		}
	}
	return nil
}

func (c *Collector) observe(event, result string) {
	if c.o.Recorder != nil {
		c.o.Recorder.ObserveSliceEvent(event, result)
	}
}

// sample records, per slice, the sessions over every followed SMF instance, when every one
// of them has a settled subscription for the slice; otherwise nothing (the count is
// unknown, not zero). No SMF followed: unknown as well.
func (c *Collector) sample(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	type sum struct {
		sessions, smfs int
		ready          bool
		inconsistent   bool
	}
	sums := make([]sum, len(c.o.Slices))
	for i := range sums {
		sums[i].ready = true
	}
	for _, t := range c.trackers {
		s := &sums[t.slice]
		s.smfs++
		if t.state != active || now.Sub(t.since) < c.o.Settle {
			s.ready = false
			continue
		}
		s.sessions += t.sessions
		s.inconsistent = s.inconsistent || t.inconsistent
	}
	for i, s := range sums {
		ss := c.samples[i]
		for len(ss) > 0 && now.Sub(ss[0].At) > Retention {
			ss = ss[1:]
		}
		if s.ready && s.smfs > 0 {
			ss = append(ss, Sample{At: now, Sessions: s.sessions, SMFs: s.smfs, Inconsistent: s.inconsistent})
		}
		c.samples[i] = ss
	}
}
