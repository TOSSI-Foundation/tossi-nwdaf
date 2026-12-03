// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package subscriptions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/google/uuid"
)

// Reporting, as served (TS 29.520 §4.2.2):
//   - PERIODIC: every period, the statistics of the period that just ended
//     ([now − period, now]); nothing is sent for a period without data.
//   - THRESHOLD (the default): every EvaluationInterval, the statistics of the last
//     ThresholdWindow; an entry is notified when it reaches a threshold it had not reached at
//     the previous evaluation (edge), and re-armed when it falls below. After a restart
//     nothing is armed, so an entry still above a threshold is notified once more.
//   - evtReq.immRep: the current statistics in the 201 (eventNotifications).
//   - evtReq.maxReportNbr / ONE_TIME: the subscription ends after that many notifications;
//     evtReq.monDur: it ends at that time. A consumer that answers 404, or fails
//     MaxConsecutiveFailures notifications in a row, is dropped.
// A notification is built and sent for one version of a subscription: an update or a delete
// while it is in flight discards its outcome, and a subscription has one notification in
// flight at a time.

// Notifier sends one Nnwdaf_EventsSubscription_Notify (the body is an array).
type Notifier interface {
	Notify(ctx context.Context, uri string, body []gen.NnwdafEventsSubscriptionNotification) (status int, err error)
}

// Recorder counts subscriptions and notifications (metrics.Metrics implements it).
type Recorder interface {
	SetAnalyticsSubscriptions(n int)
	ObserveAnalyticsNotification(event, result string)
}

// Options configures a Manager.
type Options struct {
	Store                  store.NBSubscriptions
	Engines                *analytics.Set
	Notifier               Notifier
	Clock                  clock.Clock
	NewID                  func() string
	EvaluationInterval     time.Duration // threshold evaluation period
	ThresholdWindow        time.Duration // statistics window of a threshold evaluation
	ImmediateWindow        time.Duration // statistics window of an immediate report
	MinPeriod              time.Duration // smallest repetitionPeriod accepted
	NotifyTimeout          time.Duration
	NotifyAttempts         int
	MaxConsecutiveFailures int
	StoreTimeout           time.Duration
	Recorder               Recorder
	Heartbeat              func(time.Duration)
}

// Manager keeps the subscriptions; it implements producer.Subscriptions.
type Manager struct {
	o    Options
	mu   sync.Mutex
	subs map[string]*sub
	wake chan struct{}
	done chan struct{}
	// loaded is set once the stored subscriptions have been read. Until then an ID that is not
	// in memory may be a stored one, so it is not answered 404.
	loaded atomic.Bool
}

type sub struct {
	id      string
	rev     int64 // store revision
	version int64 // bumped by every update; a notification belongs to one version
	raw     []byte
	plan    *Plan
	reports int
	fails   int
	busy    bool
	next    []time.Time       // per plan event: next periodic report or threshold evaluation
	armed   []map[string]bool // per plan event: crossing keys notified and not yet re-armed
	created time.Time
}

// record is what the store keeps of a subscription (NBSubscription.Body).
type record struct {
	Request json.RawMessage `json:"request"`
	Reports int             `json:"reports"`
}

// New returns a Manager; Run starts its scheduler.
func New(o Options) *Manager {
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.NewID == nil {
		o.NewID = uuid.NewString
	}
	if o.NotifyAttempts <= 0 {
		o.NotifyAttempts = 1
	}
	if o.MaxConsecutiveFailures <= 0 {
		o.MaxConsecutiveFailures = 1
	}
	if o.StoreTimeout <= 0 {
		o.StoreTimeout = 5 * time.Second
	}
	return &Manager{o: o, subs: map[string]*sub{}, wake: make(chan struct{}, 1), done: make(chan struct{})}
}

// Done is closed when Run returns.
func (m *Manager) Done() <-chan struct{} { return m.done }

func (m *Manager) poke() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func notFound(id string) *gen.ProblemDetails {
	return problem.New(http.StatusNotFound, problem.SubscriptionNotFound, fmt.Sprintf("no Individual NWDAF Event Subscription %q", id))
}

// unknown answers an ID that is not in memory: 404 once the store has been loaded, 503 before
// (after a restart a stored subscription is not known yet, and a 404 to its DELETE would leave it
// alive; TS 29.500 §5.2.7.2, the service is temporarily unavailable).
func (m *Manager) unknown(id string) *gen.ProblemDetails {
	if m.loaded.Load() {
		return notFound(id)
	}
	return problem.New(http.StatusServiceUnavailable, "", "the stored subscriptions are being loaded; retry later")
}

func storeProblem(err error) *gen.ProblemDetails {
	return problem.New(http.StatusInternalServerError, problem.SystemFailure, "the subscription store failed: "+err.Error())
}

// Create plans, stores and schedules a subscription.
func (m *Manager) Create(ctx context.Context, req gen.NnwdafEventsSubscription) (string, gen.NnwdafEventsSubscription, *gen.ProblemDetails) {
	raw, err := json.Marshal(req)
	if err != nil {
		return "", gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, err.Error())
	}
	return m.CreateRaw(ctx, raw)
}

// answerOf is the representation answered for a plan: the request, with supportedFeatures
// replaced by the negotiated set (TS 29.500 §6.6.2). This release implements no optional
// Nnwdaf_EventsSubscription feature, so the set is empty ("0") whatever the consumer offers.
func answerOf(p *Plan) gen.NnwdafEventsSubscription {
	resp := p.Request
	if resp.SupportedFeatures != nil {
		none := "0"
		resp.SupportedFeatures = &none
	}
	return resp
}

// CreateRaw is Create from the request body as received, so that the attributes present are
// the consumer's (an attribute the generated type does not know is still rejected).
func (m *Manager) CreateRaw(ctx context.Context, raw []byte) (string, gen.NnwdafEventsSubscription, *gen.ProblemDetails) {
	now := m.o.Clock.Now()
	plan, pd := Build(raw, m.o.Engines, now, m.o.MinPeriod)
	if pd != nil {
		return "", gen.NnwdafEventsSubscription{}, pd
	}
	if len(plan.Events) == 0 {
		return "", gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.MandatoryIEIncorrect,
			"none of the requested analytics events is provided by this NWDAF")
	}
	s := &sub{id: m.o.NewID(), raw: raw, plan: plan, created: now}
	m.schedule(s, now)
	resp := answerOf(plan)
	if len(plan.Failed) > 0 {
		failed := plan.Failed
		resp.FailEventReports = &failed
	}
	if plan.ImmediateReport {
		if n := m.evaluateAll(s, now, true); len(n) > 0 {
			resp.EventNotifications = &n
		}
	}
	body, err := json.Marshal(record{Request: raw})
	if err != nil {
		return "", gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	created, err := m.o.Store.Create(sctx, store.NBSubscription{
		ID: s.id, NotificationURI: deref(plan.Request.NotificationURI), Body: body, CreatedAt: now, UpdatedAt: now,
	})
	cancel()
	if err != nil {
		return "", gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	s.rev = created.Rev
	m.mu.Lock()
	m.subs[s.id] = s
	m.mu.Unlock()
	m.gauge()
	m.poke()
	logger.ProducerLog.Infow("Analytics subscription created", "subscription", s.id, "events", describe(plan))
	return s.id, resp, nil
}

// Update replaces a subscription (PUT); its reports, schedule and thresholds start afresh.
func (m *Manager) Update(ctx context.Context, id string, req gen.NnwdafEventsSubscription) (gen.NnwdafEventsSubscription, *gen.ProblemDetails) {
	raw, err := json.Marshal(req)
	if err != nil {
		return gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, err.Error())
	}
	return m.UpdateRaw(ctx, id, raw)
}

// UpdateRaw is Update from the request body as received.
func (m *Manager) UpdateRaw(ctx context.Context, id string, raw []byte) (gen.NnwdafEventsSubscription, *gen.ProblemDetails) {
	m.mu.Lock()
	s, ok := m.subs[id]
	m.mu.Unlock()
	if !ok {
		return gen.NnwdafEventsSubscription{}, m.unknown(id)
	}
	now := m.o.Clock.Now()
	plan, pd := Build(raw, m.o.Engines, now, m.o.MinPeriod)
	if pd != nil {
		return gen.NnwdafEventsSubscription{}, pd
	}
	if len(plan.Events) == 0 {
		return gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.MandatoryIEIncorrect,
			"none of the requested analytics events is provided by this NWDAF")
	}
	body, err := json.Marshal(record{Request: raw})
	if err != nil {
		return gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	m.mu.Lock()
	rev := s.rev
	m.mu.Unlock()
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	updated, err := m.o.Store.Update(sctx, store.NBSubscription{
		ID: id, NotificationURI: deref(plan.Request.NotificationURI), Body: body, CreatedAt: s.created, UpdatedAt: now, Rev: rev,
	})
	cancel()
	switch {
	case errors.Is(err, store.ErrNotFound):
		m.forget(id)
		return gen.NnwdafEventsSubscription{}, notFound(id)
	case err != nil:
		return gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	m.mu.Lock()
	if cur, ok := m.subs[id]; ok && cur == s {
		s.raw, s.plan, s.rev, s.reports, s.fails = raw, plan, updated.Rev, 0, 0
		s.version++
		m.schedule(s, now)
	}
	m.mu.Unlock()
	m.poke()
	resp := answerOf(plan)
	if len(plan.Failed) > 0 {
		failed := plan.Failed
		resp.FailEventReports = &failed
	}
	logger.ProducerLog.Infow("Analytics subscription updated", "subscription", id, "events", describe(plan))
	return resp, nil
}

// Delete removes a subscription (DELETE).
func (m *Manager) Delete(ctx context.Context, id string) *gen.ProblemDetails {
	m.mu.Lock()
	s, ok := m.subs[id]
	m.mu.Unlock()
	if !ok {
		return m.unknown(id)
	}
	if err := m.remove(ctx, s); err != nil && !errors.Is(err, store.ErrNotFound) {
		return storeProblem(err)
	}
	logger.ProducerLog.Infow("Analytics subscription deleted", "subscription", id)
	return nil
}

// remove deletes s from the store and from memory.
func (m *Manager) remove(ctx context.Context, s *sub) error {
	m.mu.Lock()
	rev := s.rev
	m.mu.Unlock()
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	err := m.o.Store.Delete(sctx, s.id, rev)
	cancel()
	if errors.Is(err, store.ErrConflict) {
		// Our revision is stale (a reload): read the current one and delete that.
		sctx, cancel = context.WithTimeout(ctx, m.o.StoreTimeout)
		if cur, gerr := m.o.Store.Get(sctx, s.id); gerr == nil {
			err = m.o.Store.Delete(sctx, s.id, cur.Rev)
		} else {
			err = gerr
		}
		cancel()
	}
	if err == nil || errors.Is(err, store.ErrNotFound) {
		m.forget(s.id)
	}
	return err
}

func (m *Manager) forget(id string) {
	m.mu.Lock()
	if s, ok := m.subs[id]; ok {
		s.version++ // anything in flight for it is discarded
		delete(m.subs, id)
	}
	m.mu.Unlock()
	m.gauge()
}

func (m *Manager) gauge() {
	if m.o.Recorder == nil {
		return
	}
	m.mu.Lock()
	n := len(m.subs)
	m.mu.Unlock()
	m.o.Recorder.SetAnalyticsSubscriptions(n)
}

// schedule sets the first due times and clears the threshold state.
func (m *Manager) schedule(s *sub, now time.Time) {
	s.next = make([]time.Time, len(s.plan.Events))
	s.armed = make([]map[string]bool, len(s.plan.Events))
	for i, ep := range s.plan.Events {
		s.armed[i] = map[string]bool{}
		if ep.Periodic {
			s.next[i] = now.Add(ep.Period)
		} else {
			s.next[i] = now.Add(m.o.EvaluationInterval)
		}
	}
}

// Load reads the stored subscriptions (at start). A record that no longer plans (the engine
// or the configuration changed) is deleted.
func (m *Manager) Load(ctx context.Context) error {
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	all, err := m.o.Store.List(sctx)
	cancel()
	if err != nil {
		return err
	}
	now := m.o.Clock.Now()
	for _, r := range all {
		var rec record
		if err := json.Unmarshal(r.Body, &rec); err != nil {
			logger.ProducerLog.Warnw("Unreadable analytics subscription record dropped", "subscription", r.ID, "error", err)
			m.deleteStored(ctx, r)
			continue
		}
		plan, pd := Build(rec.Request, m.o.Engines, now, m.o.MinPeriod)
		switch {
		case pd != nil:
			logger.ProducerLog.Warnw("Analytics subscription no longer served: deleted", "subscription", r.ID, "why", deref(pd.Detail))
			m.deleteStored(ctx, r)
			continue
		case len(plan.Events) == 0:
			logger.ProducerLog.Warnw("Analytics subscription deleted: none of its events is provided any more", "subscription", r.ID)
			m.deleteStored(ctx, r)
			continue
		case !plan.Expiry.IsZero() && !plan.Expiry.After(now):
			m.deleteStored(ctx, r)
			continue
		}
		s := &sub{id: r.ID, rev: r.Rev, raw: rec.Request, plan: plan, reports: rec.Reports, created: r.CreatedAt}
		m.schedule(s, now)
		m.mu.Lock()
		m.subs[s.id] = s
		m.mu.Unlock()
	}
	m.gauge()
	m.loaded.Store(true)
	logger.ProducerLog.Infow("Analytics subscriptions loaded", "count", len(all))
	return nil
}

func (m *Manager) deleteStored(ctx context.Context, r store.NBSubscription) {
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	defer cancel()
	if err := m.o.Store.Delete(sctx, r.ID, r.Rev); err != nil && !errors.Is(err, store.ErrNotFound) {
		logger.ProducerLog.Warnw("Analytics subscription delete failed", "subscription", r.ID, "error", err)
	}
}

// Run loads the stored subscriptions and serves them until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	defer close(m.done)
	for {
		if err := m.Load(ctx); err == nil {
			break
		} else {
			logger.ProducerLog.Warnw("Analytics subscriptions could not be read from the store, retrying", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-m.o.Clock.After(m.o.EvaluationInterval):
		}
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		now := m.o.Clock.Now()
		m.expire(ctx, now)
		for _, d := range m.due(now) {
			wg.Add(1)
			go func(d dueWork) {
				defer wg.Done()
				m.send(ctx, d)
			}(d)
		}
		wait := m.nextWait(now)
		if m.o.Heartbeat != nil {
			m.o.Heartbeat(wait + m.o.NotifyTimeout*time.Duration(m.o.NotifyAttempts))
		}
		timer := m.o.Clock.After(wait)
		if m.o.Clock.Now().Sub(now) >= time.Millisecond && ctx.Err() == nil {
			// The clock moved while this pass ran, so the timer may be armed later than
			// now+wait (a manual clock advanced between Now and After): evaluate again.
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-m.wake:
		case <-timer:
		}
	}
}

func (m *Manager) expire(ctx context.Context, now time.Time) {
	var gone []*sub
	m.mu.Lock()
	for _, s := range m.subs {
		if !s.plan.Expiry.IsZero() && !s.plan.Expiry.After(now) {
			gone = append(gone, s)
		}
	}
	m.mu.Unlock()
	for _, s := range gone {
		if err := m.remove(ctx, s); err != nil {
			logger.ProducerLog.Warnw("Analytics subscription expired, but its delete failed", "subscription", s.id, "error", err)
			continue
		}
		logger.ProducerLog.Infow("Analytics subscription expired at the end of its monitoring duration", "subscription", s.id)
	}
}

// nextWait is the time until the earliest due event, at most one evaluation interval.
func (m *Manager) nextWait(now time.Time) time.Duration {
	wait := m.o.EvaluationInterval
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.subs {
		for _, t := range s.next {
			if d := t.Sub(now); d < wait {
				wait = d
			}
		}
		if !s.plan.Expiry.IsZero() {
			if d := s.plan.Expiry.Sub(now); d < wait {
				wait = d
			}
		}
	}
	if wait < 0 {
		wait = 0
	}
	return wait
}

// dueWork is one notification to send for one version of a subscription.
type dueWork struct {
	s       *sub
	version int64
	plan    *Plan // the plan of that version (its URI, correlation ID); s.plan may change
	notifs  []gen.EventNotification
	armed   []map[string]bool // threshold state to apply if the notification is delivered
}

// due evaluates the subscriptions whose time has come and returns the notifications to send.
// A subscription with a notification in flight is skipped until it completes.
func (m *Manager) due(now time.Time) []dueWork {
	m.mu.Lock()
	var ready []*sub
	for _, s := range m.subs {
		if s.busy {
			continue
		}
		for _, t := range s.next {
			if !t.After(now) {
				ready = append(ready, s)
				break
			}
		}
	}
	m.mu.Unlock()
	sort.Slice(ready, func(i, j int) bool { return ready[i].id < ready[j].id })

	var out []dueWork
	for _, s := range ready {
		m.mu.Lock()
		version, plan := s.version, s.plan
		armed := cloneArmed(s.armed)
		dueIdx := []int{}
		for i, t := range s.next {
			if !t.After(now) {
				dueIdx = append(dueIdx, i)
				ep := plan.Events[i]
				step := m.o.EvaluationInterval
				if ep.Periodic {
					step = ep.Period
				}
				for !s.next[i].After(now) {
					s.next[i] = s.next[i].Add(step)
				}
			}
		}
		m.mu.Unlock()
		var notifs []gen.EventNotification
		for _, i := range dueIdx {
			notifs = append(notifs, m.evaluate(plan.Events[i], now, armed[i], false)...)
		}
		if len(notifs) == 0 {
			m.mu.Lock()
			if s.version == version {
				s.armed = armed // re-armed entries
			}
			m.mu.Unlock()
			continue
		}
		m.mu.Lock()
		if s.version != version || m.subs[s.id] != s {
			m.mu.Unlock()
			continue
		}
		s.busy = true
		m.mu.Unlock()
		out = append(out, dueWork{s: s, version: version, plan: plan, notifs: notifs, armed: armed})
	}
	return out
}

func cloneArmed(a []map[string]bool) []map[string]bool {
	out := make([]map[string]bool, len(a))
	for i, m := range a {
		out[i] = make(map[string]bool, len(m))
		for k, v := range m {
			out[i][k] = v
		}
	}
	return out
}

// evaluate computes one event's notification. Periodic: the statistics of the period just
// ended. Threshold: the entries newly reaching a threshold; armed is updated in place (new
// crossings added, entries no longer crossing removed). immediate: the current statistics
// whatever the method (evtReq.immRep), arming the current crossings.
func (m *Manager) evaluate(ep EventPlan, now time.Time, armed map[string]bool, immediate bool) []gen.EventNotification {
	q := ep.Query
	switch {
	case ep.Periodic && !immediate:
		q.Window = analytics.Window{Start: now.Add(-ep.Period), End: now}
	case immediate:
		q.Window = analytics.Window{Start: now.Add(-m.o.ImmediateWindow), End: now}
	default:
		q.Window = analytics.Window{Start: now.Add(-m.o.ThresholdWindow), End: now}
	}
	res, err := ep.Engine.Compute(q)
	if err != nil {
		if !errors.Is(err, analytics.ErrUnavailable) {
			logger.ProducerLog.Warnw("Analytics event failed", "event", ep.Sub.Event, "error", err)
		}
		return nil
	}
	if ep.Periodic || immediate {
		if !ep.Periodic {
			for _, t := range ep.Thresholds {
				for _, c := range ep.Engine.Crossed(res, t) {
					armed[c.Key] = true
				}
			}
		}
		if res.Empty() {
			return nil
		}
		return notifications(ep, q.Window, now, res)
	}
	current := map[string]bool{}
	var fresh analytics.Result
	seenNF := map[string]bool{}
	for _, t := range ep.Thresholds {
		for _, c := range ep.Engine.Crossed(res, t) {
			current[c.Key] = true
			if armed[c.Key] {
				continue
			}
			if c.NfLoad != nil && !seenNF[*c.NfLoad.NfInstanceId] {
				seenNF[*c.NfLoad.NfInstanceId] = true
				fresh.NfLoad = append(fresh.NfLoad, *c.NfLoad)
			}
			if c.Slice != nil {
				fresh.Slices = append(fresh.Slices, *c.Slice)
			}
			if c.Nsi != nil {
				fresh.Nsi = append(fresh.Nsi, *c.Nsi)
			}
		}
	}
	for k := range armed {
		if !current[k] {
			delete(armed, k) // fell below: re-armed
		}
	}
	for k := range current {
		armed[k] = true
	}
	if fresh.Empty() {
		return nil
	}
	return notifications(ep, q.Window, now, fresh)
}

// notifications builds the EventNotification(s) of a result: one for NF_LOAD, one per slice
// for SLICE_LOAD_LEVEL (sliceLoadLevelInfo is a single object), one for NSI_LOAD_LEVEL
// (nsiLoadLevelInfos is a list).
func notifications(ep EventPlan, w analytics.Window, now time.Time, res analytics.Result) []gen.EventNotification {
	start, expiry, gen0 := w.Start.UTC(), w.End.UTC(), now.UTC()
	base := gen.EventNotification{Event: ep.Sub.Event, Start: &start, Expiry: &expiry, TimeStampGen: &gen0}
	if ep.AnaMeta != nil {
		base.AnaMetaInfo = metaInfo(*ep.AnaMeta, res)
	}
	var out []gen.EventNotification
	if len(res.NfLoad) > 0 {
		n := base
		infos := res.NfLoad
		n.NfLoadLevelInfos = &infos
		out = append(out, n)
	}
	for i := range res.Slices {
		n := base
		s := res.Slices[i]
		n.SliceLoadLevelInfo = &s
		out = append(out, n)
	}
	if len(res.Nsi) > 0 {
		n := base
		infos := res.Nsi
		n.NsiLoadLevelInfos = &infos
		out = append(out, n)
	}
	return out
}

func metaInfo(asked []gen.AnalyticsMetadata, res analytics.Result) *gen.AnalyticsMetadataInfo {
	var info gen.AnalyticsMetadataInfo
	set := false
	for _, a := range asked {
		switch a {
		case gen.NUMOFSAMPLES:
			n := res.Samples
			info.NumSamples, set = &n, true
		case gen.DATAWINDOW:
			if !res.DataWindow.Start.IsZero() {
				info.DataWindow, set = &gen.TimeWindow{StartTime: res.DataWindow.Start.UTC(), StopTime: res.DataWindow.End.UTC()}, true
			}
		}
	}
	if !set {
		return nil
	}
	return &info
}

// evaluateAll returns the immediate report of every event (evtReq.immRep).
func (m *Manager) evaluateAll(s *sub, now time.Time, immediate bool) []gen.EventNotification {
	var out []gen.EventNotification
	for i, ep := range s.plan.Events {
		out = append(out, m.evaluate(ep, now, s.armed[i], immediate)...)
	}
	return out
}

// send delivers one notification and applies its outcome to the subscription version it
// was built for.
func (m *Manager) send(ctx context.Context, d dueWork) {
	s := d.s
	body := []gen.NnwdafEventsSubscriptionNotification{{
		SubscriptionId: s.id, NotifCorrId: d.plan.Request.NotifCorrId, EventNotifications: &d.notifs,
	}}
	uri := deref(d.plan.Request.NotificationURI)
	var status int
	var err error
	for attempt := 0; attempt < m.o.NotifyAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
			case <-m.o.Clock.After(time.Duration(attempt) * time.Second):
			}
		}
		if ctx.Err() != nil {
			break
		}
		m.mu.Lock()
		stale := s.version != d.version || m.subs[s.id] != s
		m.mu.Unlock()
		if stale {
			break // updated or deleted meanwhile: not sent for the old version
		}
		nctx, cancel := context.WithTimeout(ctx, m.o.NotifyTimeout)
		status, err = m.o.Notifier.Notify(nctx, uri, body)
		cancel()
		if err == nil && status >= 200 && status < 300 || status == http.StatusNotFound {
			break
		}
	}
	event := string(d.notifs[0].Event)
	delivered := err == nil && status >= 200 && status < 300
	m.mu.Lock()
	current := s.version == d.version && m.subs[s.id] == s
	s.busy = false
	var finished, drop bool
	switch {
	case !current:
	case delivered:
		s.armed = d.armed
		s.reports++
		s.fails = 0
		finished = d.plan.MaxReports > 0 && s.reports >= d.plan.MaxReports
	case status == http.StatusNotFound:
		drop = true
	default:
		s.fails++
		drop = s.fails >= m.o.MaxConsecutiveFailures
	}
	m.mu.Unlock()
	result := "delivered"
	switch {
	case !current:
		result = "discarded"
	case !delivered:
		result = "failed"
	}
	if m.o.Recorder != nil {
		m.o.Recorder.ObserveAnalyticsNotification(event, result)
	}
	switch {
	case finished:
		logger.ProducerLog.Infow("Analytics subscription ended: maximum number of reports reached", "subscription", s.id)
		m.removeLogged(ctx, s)
	case drop:
		logger.ProducerLog.Warnw("Analytics subscription dropped: its notification failed", "subscription", s.id, "uri", uri, "status", status, "error", err)
		m.removeLogged(ctx, s)
	case current && delivered && d.plan.MaxReports > 0:
		m.persistReports(ctx, s)
	}
	m.poke()
}

// removeLogged ends a subscription the NWDAF itself ends; a store failure is only logged
// (the record is dropped again at the next load if it can no longer be served).
func (m *Manager) removeLogged(ctx context.Context, s *sub) {
	if err := m.remove(ctx, s); err != nil {
		logger.ProducerLog.Warnw("Analytics subscription ended, but its delete failed", "subscription", s.id, "error", err)
	}
}

// persistReports stores the number of reports sent (only when maxReportNbr bounds them).
func (m *Manager) persistReports(ctx context.Context, s *sub) {
	m.mu.Lock()
	body, err := json.Marshal(record{Request: s.raw, Reports: s.reports})
	if err != nil {
		m.mu.Unlock()
		logger.ProducerLog.Warnw("Analytics subscription report count not stored", "subscription", s.id, "error", err)
		return
	}
	next := store.NBSubscription{
		ID: s.id, NotificationURI: deref(s.plan.Request.NotificationURI), Body: body,
		CreatedAt: s.created, UpdatedAt: m.o.Clock.Now(), Rev: s.rev,
	}
	m.mu.Unlock()
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	updated, err := m.o.Store.Update(sctx, next)
	cancel()
	if err != nil {
		logger.ProducerLog.Warnw("Analytics subscription report count not stored", "subscription", s.id, "error", err)
		return
	}
	m.mu.Lock()
	s.rev = updated.Rev
	m.mu.Unlock()
}

// Subscriptions returns the IDs held, sorted (nwdafctl, tests).
func (m *Manager) Subscriptions() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.subs))
	for id := range m.subs {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

func describe(p *Plan) string {
	var parts []string
	for _, e := range p.Events {
		mode := "threshold"
		if e.Periodic {
			mode = "periodic " + e.Period.String()
		}
		parts = append(parts, string(e.Sub.Event)+" "+mode)
	}
	for _, f := range p.Failed {
		parts = append(parts, string(f.Event)+" not provided")
	}
	return strings.Join(parts, "; ")
}
