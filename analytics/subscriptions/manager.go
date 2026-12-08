// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package subscriptions

import (
	"bytes"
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
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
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
	// Accuracy is the source of the analytics accuracy information (accuReq); nil: none is
	// provided.
	Accuracy accuracy.Tallier
}

// Manager keeps the subscriptions; it implements producer.Subscriptions.
type Manager struct {
	o  Options
	mu sync.Mutex
	// life serialises every change of the subscription set and of the engine state it holds
	// (analytics.Activator leases), each together with its store write: create, update, remove,
	// the report count and load. One operation at a time, so a lease is never taken over, leaked
	// or released by another operation, and the load never acts on a store read a request has
	// made stale. A one-slot channel so that a request waits for it at most StoreTimeout (then
	// 503, nothing done). Lock order: life before mu; engine locks are taken only inside engine
	// calls, under life.
	life chan struct{}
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
	// ending: the NWDAF ended this version (maxReportNbr reached, consumer dropped) but the
	// removal has not been applied yet (busy or store failure): it is not notified again, and
	// expire retries the removal. A PUT (a new version) clears it.
	ending bool
	// unsure: the outcome of the last store write of s is unknown and could not be read back,
	// so rev may be stale; the next write reads the record first (storeUpdate).
	unsure bool
	// countDirty: putting back a write-ahead count (an undelivered report), or storing a changed
	// accuracy indication state, failed or is pending; expire
	// retries it, so that a restart does not lose a report that was never delivered.
	countDirty bool
	next       []time.Time       // per plan event: next periodic report or threshold evaluation
	armed      []map[string]bool // per plan event: crossing keys notified and not yet re-armed
	// accuNext: per plan event, the next separate accuracy notification (accuReq.accuPeriod);
	// zero without one. models: per plan event, the models of its last prediction, whose
	// accuracy those notifications report (Predict is not called for them: it would record
	// predictions that are never provided).
	accuNext []time.Time
	models   [][]analytics.ModelRef
	created  time.Time
	release  []func() // the engines' state for this subscription (analytics.Activator)
}

// activate takes the engines' state for every event of plan (analytics.Activator). On a conflict
// it gives back what it took and answers 400 OPTIONAL_IE_INCORRECT naming the attribute.
func activate(plan *Plan) ([]func(), *gen.ProblemDetails) {
	var rels []func()
	for _, ep := range plan.Events {
		a, ok := ep.Engine.(analytics.Activator)
		if !ok {
			continue
		}
		rel, bad := a.Activate(ep.Query)
		if bad != nil {
			releaseAll(rels)
			param := fmt.Sprintf("/eventSubscriptions/%d/%s", ep.Index, bad.Param)
			return nil, problem.New(http.StatusBadRequest, problem.OptionalIEIncorrect,
				"the request asks for what this NWDAF does not provide", problem.Param(param, deref(bad.Reason)))
		}
		if rel != nil {
			rels = append(rels, rel)
		}
	}
	return rels, nil
}

// holdAll takes whatever state of plan the engines allow now (analytics.Holder), skipping conflicts.
func holdAll(plan *Plan) []func() {
	var rels []func()
	for _, ep := range plan.Events {
		if h, ok := ep.Engine.(analytics.Holder); ok {
			if rel := h.Hold(ep.Query); rel != nil {
				rels = append(rels, rel)
			}
		}
	}
	return rels
}

// canReplace is the dry run of replace(from, to): supported is false when an engine with state
// cannot run it (analytics.Replacer); otherwise pd is nil when to can be taken once from is given
// back, else the 400 that activate would answer. Nothing changes.
func canReplace(from, to *Plan) (supported bool, pd *gen.ProblemDetails) {
	type group struct {
		r          analytics.Replacer
		prev, next []analytics.Query
		index      []int
	}
	var groups []*group
	find := func(e analytics.Engine) *group {
		for _, g := range groups {
			if any(g.r) == any(e) {
				return g
			}
		}
		r, ok := e.(analytics.Replacer)
		if !ok {
			return nil
		}
		g := &group{r: r}
		groups = append(groups, g)
		return g
	}
	for _, ep := range to.Events {
		if _, ok := ep.Engine.(analytics.Activator); !ok {
			continue
		}
		g := find(ep.Engine)
		if g == nil {
			return false, nil
		}
		g.next, g.index = append(g.next, ep.Query), append(g.index, ep.Index)
	}
	for _, ep := range from.Events {
		if _, ok := ep.Engine.(analytics.Activator); !ok {
			continue
		}
		g := find(ep.Engine)
		if g == nil {
			return false, nil
		}
		g.prev = append(g.prev, ep.Query)
	}
	for _, g := range groups {
		ok, i, bad := g.r.CanReplace(g.prev, g.next)
		if !ok {
			return false, nil
		}
		if bad != nil {
			param := fmt.Sprintf("/eventSubscriptions/%d/%s", g.index[i], bad.Param)
			return true, problem.New(http.StatusBadRequest, problem.OptionalIEIncorrect,
				"the request asks for what this NWDAF does not provide", problem.Param(param, deref(bad.Reason)))
		}
	}
	return true, nil
}

// replace gives back held (the state of from) and takes the state of to. What the two plans share
// is held across the change (holdAll), so it never drops to no user and its open windows keep
// their data; only what changes is given back. On a conflict the state of from is taken again.
// It returns what is held afterwards: the state of to, or on pd that of from. The caller holds
// m.life, so nothing else takes or gives back state meanwhile.
func replace(id string, held []func(), from, to *Plan) ([]func(), *gen.ProblemDetails) {
	bridge := holdAll(to)
	defer releaseAll(bridge)
	releaseAll(held)
	rels, pd := activate(to)
	if pd == nil {
		return rels, nil
	}
	back, bpd := activate(from)
	if bpd != nil {
		logger.ProducerLog.Warnf("analytics subscription %s: previous engine state not restored: %s", id, deref(bpd.Detail))
	}
	return back, pd
}

func releaseAll(rels []func()) {
	for _, r := range rels {
		r()
	}
}

// record is what the store keeps of a subscription (NBSubscription.Body).
type record struct {
	Request json.RawMessage `json:"request"`
	Reports int             `json:"reports"`
	// Ended is set when the NWDAF ended the subscription (the consumer answered 404, or its
	// notifications kept failing) before the record's delete: a restart then deletes the record
	// instead of notifying again (TS 29.500 V18.10.0 clause 6.2.3).
	Ended string `json:"ended,omitempty"`
	// Accu is the accuracy indication state of the events (a pauseInd sent and not yet followed
	// by resumeInd; a resumeInd advice sent while the consumer has the event paused), so that a
	// restart neither repeats an indication nor loses the resumeInd a pauseInd promised.
	Accu []accuState `json:"accu,omitempty"`
}

// accuState is one event's accuracy indication state in the stored record.
type accuState struct {
	Index   int            `json:"index"`
	Event   gen.NwdafEvent `json:"event"`
	Paused  bool           `json:"pauseIndSent,omitempty"`
	Advised bool           `json:"resumeAdviceSent,omitempty"`
}

// accuOf is the accuracy indication state of plan's events held in armed.
func accuOf(plan *Plan, armed []map[string]bool) []accuState {
	var out []accuState
	for i, ep := range plan.Events {
		if i >= len(armed) || ep.Accu == nil {
			continue
		}
		if st := (accuState{Index: i, Event: ep.Sub.Event, Paused: armed[i][accuPaused], Advised: armed[i][accuAdvised]}); st.Paused || st.Advised {
			out = append(out, st)
		}
	}
	return out
}

// restoreAccu puts back into armed the state of the events of plan that st names: the same event
// at the same position, still with an accuracy requirement.
func restoreAccu(plan *Plan, armed []map[string]bool, st []accuState) {
	for _, x := range st {
		if x.Index < 0 || x.Index >= len(plan.Events) || x.Index >= len(armed) {
			continue
		}
		if ep := plan.Events[x.Index]; ep.Sub.Event != x.Event || ep.Accu == nil {
			continue
		}
		if x.Paused {
			armed[x.Index][accuPaused] = true
		}
		if x.Advised {
			armed[x.Index][accuAdvised] = true
		}
	}
}

// sameAccu reports whether two accuracy states are equal.
func sameAccu(a, b []accuState) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
	return &Manager{o: o, subs: map[string]*sub{}, wake: make(chan struct{}, 1), done: make(chan struct{}), life: make(chan struct{}, 1)}
}

// errBusy: the change could not start within StoreTimeout (the load or another change holds the
// subscription set); nothing was done.
var errBusy = errors.New("the analytics subscriptions are busy (loading or changing); retry later")

// errSuperseded: the subscription was deleted, or (for a change the NWDAF decided for one
// version) updated, after the change was decided and before it could start; nothing was done.
var errSuperseded = errors.New("the analytics subscription changed meanwhile")

// anyVersion: a consumer's DELETE applies to whatever version is held.
const anyVersion = -1

// lock takes m.life, waiting at most StoreTimeout (and never past ctx).
func (m *Manager) lock(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	defer cancel()
	select {
	case m.life <- struct{}{}:
		return nil
	case <-ctx.Done():
		return errBusy
	}
}

func (m *Manager) unlock() { <-m.life }

// busy answers a change that did not start (TS 29.500 §5.2.7.2: the consumer retries).
func busy() *gen.ProblemDetails {
	return problem.New(http.StatusServiceUnavailable, "", errBusy.Error())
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
// replaced by the negotiated set (TS 29.500 §6.6.2): what the consumer offers of the engines'
// supported features, "0" when nothing is in common.
func answerOf(p *Plan) gen.NnwdafEventsSubscription {
	resp := p.Request
	if resp.SupportedFeatures != nil {
		set := p.Features.String()
		if set == "" {
			set = "0"
		}
		resp.SupportedFeatures = &set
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
		// Every event is a valid value this NWDAF does not provide (no engine, or unavailable with
		// the inputs given): not a semantically incorrect mandatory IE, which Build has already
		// answered. TS 29.500 V18.10.0 Table 5.2.7.2-1 NOTE 2: UNSPECIFIED_MSG_FAILURE when no
		// other application error applies; TS 29.520 V18.15.0 defines none for this case.
		return "", gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.UnspecifiedMsgFailure,
			"none of the requested analytics events is provided by this NWDAF")
	}
	for _, ep := range plan.Events {
		// pauseFlg and resumeFlg act on an existing subscription: TS 29.520 V18.15.0 Table
		// 5.1.6.2.3-1 ("may be present in a update request message"), TS 23.288 V18.13.0 clause
		// 6.2D.2 steps 6 and 8 (the consumer modifies an existing subscription).
		if ep.Paused || ep.ResumeFlg {
			return "", gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.OptionalIEIncorrect,
				"pauseFlg and resumeFlg apply to an existing subscription (update)",
				problem.Param(fmt.Sprintf("/eventSubscriptions/%d/pauseFlg", ep.Index), "only in an update"))
		}
	}
	if m.lock(ctx) != nil { // before any engine state is taken
		return "", gen.NnwdafEventsSubscription{}, busy()
	}
	defer m.unlock()
	rels, pd := activate(plan)
	if pd != nil {
		return "", gen.NnwdafEventsSubscription{}, pd
	}
	s := &sub{id: m.o.NewID(), raw: raw, plan: plan, created: now, release: rels}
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
	if err != nil && errors.Is(err, store.ErrUnknownOutcome) {
		// The store contract: the caller reads again. A record with exactly this content was
		// written by this create (the ID is new), so the subscription exists and is answered 201;
		// otherwise no stored subscription is left whose ID the consumer never received.
		if cur, gerr := m.storeGet(ctx, s.id); gerr == nil && cur.NotificationURI == deref(plan.Request.NotificationURI) && bytes.Equal(cur.Body, body) {
			created, err = cur, nil
		}
	}
	if err != nil {
		releaseAll(rels)
		return "", gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	s.rev = created.Rev
	m.mu.Lock()
	m.subs[s.id] = s
	m.mu.Unlock()
	m.gauge()
	m.poke()
	logger.ProducerLog.Infof("analytics subscription %s created: %s", s.id, describe(plan))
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
	_, held := m.subs[id]
	m.mu.Unlock()
	if !held { // answered without waiting for m.life
		return gen.NnwdafEventsSubscription{}, m.unknown(id)
	}
	if err := m.lock(ctx); err != nil {
		return gen.NnwdafEventsSubscription{}, busy()
	}
	defer m.unlock()
	m.mu.Lock()
	s, ok := m.subs[id] // again under m.life: it may have been deleted meanwhile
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
		return gen.NnwdafEventsSubscription{}, problem.New(http.StatusBadRequest, problem.UnspecifiedMsgFailure,
			"none of the requested analytics events is provided by this NWDAF")
	}
	m.mu.Lock()
	rev, oldPlan, oldRels := s.rev, s.plan, s.release
	// The accuracy indication state of an event that stays the same event at the same position
	// is carried over: an update does not repeat a pauseInd or lose its resumeInd.
	var carried []accuState
	for _, x := range accuOf(oldPlan, s.armed) {
		if x.Index < len(plan.Events) && plan.Events[x.Index].Sub.Event == x.Event && plan.Events[x.Index].Accu != nil {
			carried = append(carried, x)
		}
	}
	m.mu.Unlock()
	body, err := json.Marshal(record{Request: raw, Accu: carried})
	if err != nil {
		return gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	// Make before break: the new plan's state is taken while the old one is still held, so an
	// unchanged Periodic Time only gains a reference and the open windows keep their data. When
	// that conflicts, a dry run (canReplace) decides without changing anything: a refusal answers
	// 400 with the old state untouched; otherwise the break is deferred until the store write has
	// succeeded (staged), so a failed write (500) also leaves the old state and all its windows
	// as they were. Only then is the old state replaced: what the plans share is held across, so
	// only a DNN whose T changes gives up its open windows (withheld, ueprivate). Everything runs
	// under m.life, so no other operation changes the state between the dry run and the replace.
	brokeOld, staged := false, false
	rels, pd := activate(plan)
	if pd != nil {
		switch supported, cpd := canReplace(oldPlan, plan); {
		case supported && cpd != nil:
			return gen.NnwdafEventsSubscription{}, cpd
		case supported:
			staged = true
		default: // an engine without a dry run: replace before the write, as before
			var held []func()
			if held, pd = replace(id, oldRels, oldPlan, plan); pd != nil {
				m.setRelease(s, held)
				return gen.NnwdafEventsSubscription{}, pd
			}
			// oldRels were given back: s must not hold them, or forget (a 404 from the store)
			// would give them back a second time.
			rels, brokeOld = held, true
			m.setRelease(s, nil)
		}
	}
	restore := func() {
		if !brokeOld {
			releaseAll(rels)
			return
		}
		back, rpd := replace(id, rels, plan, oldPlan)
		if rpd != nil {
			logger.ProducerLog.Warnf("analytics subscription %s: previous engine state not restored: %s", id, deref(rpd.Detail))
			releaseAll(back)
			back = nil
		}
		m.setRelease(s, back)
	}
	updated, err := m.storeUpdate(ctx, s, store.NBSubscription{
		ID: id, NotificationURI: deref(plan.Request.NotificationURI), Body: body, CreatedAt: s.created, UpdatedAt: now, Rev: rev,
	})
	switch {
	case errors.Is(err, store.ErrNotFound):
		releaseAll(rels)
		m.forget(id)
		return gen.NnwdafEventsSubscription{}, notFound(id)
	case err != nil:
		restore()
		return gen.NnwdafEventsSubscription{}, storeProblem(err)
	}
	switch {
	case staged:
		held, rpd := replace(id, oldRels, oldPlan, plan)
		if rpd != nil {
			// The dry run said yes and nothing could change the state since (m.life): an engine
			// whose dry run disagrees with its Activate. The old state is held again (held); the
			// store is put back to the old request so that memory and store agree.
			logger.ProducerLog.Errorf("analytics subscription %s: engine state not taken after a successful dry run: %s", id, deref(rpd.Detail))
			m.setRelease(s, held)
			m.revertStored(ctx, s, oldRaw(s), updated)
			return gen.NnwdafEventsSubscription{}, problem.New(http.StatusInternalServerError, problem.SystemFailure,
				"the analytics engine state could not be changed; the subscription is unchanged")
		}
		rels = held
	case !brokeOld:
		releaseAll(oldRels)
	}
	m.mu.Lock()
	s.release = rels
	if cur, ok := m.subs[id]; ok && cur == s {
		s.raw, s.plan, s.rev, s.reports, s.fails, s.ending, s.countDirty = raw, plan, updated.Rev, 0, 0, false, false
		s.version++
		m.schedule(s, now)
		restoreAccu(plan, s.armed, carried)
	}
	m.mu.Unlock()
	m.poke()
	resp := answerOf(plan)
	if len(plan.Failed) > 0 {
		failed := plan.Failed
		resp.FailEventReports = &failed
	}
	logger.ProducerLog.Infof("analytics subscription %s updated: %s", id, describe(plan))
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
	switch err := m.remove(ctx, s, anyVersion); {
	case errors.Is(err, errBusy):
		return busy()
	case errors.Is(err, errSuperseded): // deleted by a concurrent DELETE (or ended) meanwhile
		return notFound(id)
	case err != nil && !errors.Is(err, store.ErrNotFound):
		return storeProblem(err)
	}
	logger.ProducerLog.Infof("analytics subscription %s deleted", id)
	return nil
}

// remove deletes s from the store and from memory, and gives back its engine state. version is
// the version the removal was decided for (anyVersion for a consumer's DELETE): under m.life it
// is checked again, so an end the NWDAF decided (monDur, maxReportNbr, failed notifications)
// never deletes the version a PUT completed meanwhile, and a second DELETE finds the subscription
// gone (errSuperseded).
func (m *Manager) remove(ctx context.Context, s *sub, version int64) error {
	if err := m.lock(ctx); err != nil {
		return err
	}
	defer m.unlock()
	m.mu.Lock()
	cur := m.subs[s.id] == s && (version == anyVersion || s.version == version)
	rev := s.rev
	m.mu.Unlock()
	if !cur {
		return errSuperseded
	}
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

// oldRaw is the request s holds (before an update changes it).
func oldRaw(s *sub) []byte { return s.raw }

// revertStored writes the request s still serves back over updated (a failed staged update),
// with the number of reports already sent for it: the reverted record must not let a restart
// send them again (TS 23.502 V18.14.0 Table 4.15.1-1).
func (m *Manager) revertStored(ctx context.Context, s *sub, raw []byte, updated store.NBSubscription) {
	m.mu.Lock()
	reports := s.reports
	s.rev = updated.Rev // the PUT's write was applied: the revision to write over
	m.mu.Unlock()
	body, err := json.Marshal(record{Request: raw, Reports: reports})
	if err == nil {
		var back store.NBSubscription
		back, err = m.storeUpdate(ctx, s, store.NBSubscription{
			ID: s.id, NotificationURI: deref(s.plan.Request.NotificationURI), Body: body, CreatedAt: s.created, UpdatedAt: m.o.Clock.Now(), Rev: updated.Rev,
		})
		if err == nil {
			m.mu.Lock()
			s.rev = back.Rev
			m.mu.Unlock()
			return
		}
	}
	logger.ProducerLog.Errorf("analytics subscription %s: store not reverted: %v", s.id, err)
}

// setRelease records the engine state s holds after a failed update.
func (m *Manager) setRelease(s *sub, rels []func()) {
	m.mu.Lock()
	s.release = rels
	m.mu.Unlock()
}

// forget drops s from memory and gives back its engine state; the caller holds m.life.
func (m *Manager) forget(id string) {
	var rels []func()
	m.mu.Lock()
	if s, ok := m.subs[id]; ok {
		s.version++ // anything in flight for it is discarded
		delete(m.subs, id)
		rels, s.release = s.release, nil
	}
	m.mu.Unlock()
	releaseAll(rels)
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
	s.accuNext = make([]time.Time, len(s.plan.Events))
	s.models = make([][]analytics.ModelRef, len(s.plan.Events))
	for i, ep := range s.plan.Events {
		s.armed[i] = map[string]bool{}
		if ep.Accu != nil && ep.AccuPeriod > 0 {
			s.accuNext[i] = now.Add(ep.AccuPeriod)
		}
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
	// m.life from before the read: requests are not gated on the load, so a create or delete
	// between the read and its use would be activated twice (a leaked lease) or come back after
	// its 204 (a ghost), and an update would be reverted. Requests wait for it at most
	// StoreTimeout (then 503); the retries in Run release it in between.
	select {
	case m.life <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer m.unlock()
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	all, err := m.o.Store.List(sctx)
	cancel()
	if err != nil {
		return err
	}
	now := m.o.Clock.Now()
	for _, r := range all {
		m.mu.Lock()
		_, known := m.subs[r.ID]
		m.mu.Unlock()
		if known { // created before the load took m.life: already active with its own state
			continue
		}
		var rec record
		if err := json.Unmarshal(r.Body, &rec); err != nil {
			logger.ProducerLog.Warnf("analytics subscription %s: unreadable record dropped: %v", r.ID, err)
			m.deleteStored(ctx, r)
			continue
		}
		plan, pd := Build(rec.Request, m.o.Engines, now, m.o.MinPeriod)
		switch {
		case pd != nil:
			logger.ProducerLog.Warnf("analytics subscription %s no longer served (%s); deleted", r.ID, deref(pd.Detail))
			m.deleteStored(ctx, r)
			continue
		case len(plan.Events) == 0:
			logger.ProducerLog.Warnf("analytics subscription %s: none of its events is provided any more; deleted", r.ID)
			m.deleteStored(ctx, r)
			continue
		case !plan.Expiry.IsZero() && !plan.Expiry.After(now):
			m.deleteStored(ctx, r)
			continue
		case rec.Ended != "":
			// Ended by the NWDAF before a restart, its delete not applied: not notified again.
			logger.ProducerLog.Infof("analytics subscription %s had been ended (%s); deleted", r.ID, rec.Ended)
			m.deleteStored(ctx, r)
			continue
		case plan.MaxReports > 0 && rec.Reports >= plan.MaxReports:
			// Ended at maxReportNbr before a restart, its delete not applied: not reported again.
			logger.ProducerLog.Infof("analytics subscription %s had reached maxReportNbr; deleted", r.ID)
			m.deleteStored(ctx, r)
			continue
		}
		rels, apd := activate(plan)
		if apd != nil {
			logger.ProducerLog.Warnf("analytics subscription %s no longer served (%s); deleted", r.ID, deref(apd.Detail))
			m.deleteStored(ctx, r)
			continue
		}
		s := &sub{id: r.ID, rev: r.Rev, raw: rec.Request, plan: plan, reports: rec.Reports, created: r.CreatedAt, release: rels}
		m.schedule(s, now)
		restoreAccu(plan, s.armed, rec.Accu)
		m.mu.Lock()
		m.subs[s.id] = s
		m.mu.Unlock()
	}
	m.gauge()
	m.loaded.Store(true)
	logger.ProducerLog.Infof("analytics subscriptions loaded: %d", len(all))
	return nil
}

func (m *Manager) deleteStored(ctx context.Context, r store.NBSubscription) {
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	defer cancel()
	if err := m.o.Store.Delete(sctx, r.ID, r.Rev); err != nil && !errors.Is(err, store.ErrNotFound) {
		logger.ProducerLog.Warnf("analytics subscription %s: delete failed: %v", r.ID, err)
	}
}

// Run loads the stored subscriptions and serves them until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	defer close(m.done)
	for {
		if err := m.Load(ctx); err == nil {
			break
		} else {
			logger.ProducerLog.Warnf("analytics subscriptions: store read failed, retrying: %v", err)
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
	type expired struct {
		s       *sub
		version int64
		why     string
	}
	var gone []expired
	var dirty []expired
	m.mu.Lock()
	for _, s := range m.subs {
		if s.countDirty && !s.ending && !s.busy {
			dirty = append(dirty, expired{s, s.version, ""})
		}
		switch {
		case s.ending: // an end decided by send whose removal was not applied: retried here
			gone = append(gone, expired{s, s.version, "ended (maxReportNbr or consumer dropped)"})
		case !s.plan.Expiry.IsZero() && !s.plan.Expiry.After(now):
			gone = append(gone, expired{s, s.version, "expired (monDur)"})
		}
	}
	m.mu.Unlock()
	for _, d := range dirty {
		m.persistReports(ctx, d.s, d.version)
	}
	for _, g := range gone {
		s := g.s
		switch err := m.remove(ctx, s, g.version); {
		case errors.Is(err, errSuperseded):
			continue // updated (a new monDur, a renewed subscription) or deleted meanwhile
		case err != nil:
			logger.ProducerLog.Warnf("analytics subscription %s %s; delete failed, retried: %v", s.id, g.why, err)
			continue
		}
		logger.ProducerLog.Infof("analytics subscription %s %s", s.id, g.why)
	}
}

// nextWait is the time until the earliest due event, at most one evaluation interval.
func (m *Manager) nextWait(now time.Time) time.Duration {
	wait := m.o.EvaluationInterval
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.subs {
		if s.ending {
			continue // its pending end is retried at the normal pace (at most one interval), not in a busy loop
		}
		for _, t := range s.next {
			if d := t.Sub(now); d < wait {
				wait = d
			}
		}
		for _, t := range s.accuNext {
			if d := t.Sub(now); !t.IsZero() && d < wait {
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
		if s.busy || s.ending {
			continue
		}
		if anyDue(s.next, now) || anyDue(s.accuNext, now) {
			ready = append(ready, s)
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
		accuIdx := []int{}
		models := make([][]analytics.ModelRef, len(s.models))
		copy(models, s.models)
		for i, t := range s.accuNext {
			if !t.IsZero() && !t.After(now) {
				accuIdx = append(accuIdx, i)
				for !s.accuNext[i].After(now) {
					s.accuNext[i] = s.accuNext[i].Add(plan.Events[i].AccuPeriod)
				}
			}
		}
		m.mu.Unlock()
		var notifs []gen.EventNotification
		reported := map[int]bool{} // events whose evaluation already carries their accuracy
		for _, i := range dueIdx {
			n := m.evaluate(plan.Events[i], now, armed[i], false, &models[i])
			for _, en := range n {
				if en.AccuInfo != nil {
					reported[i] = true
				}
			}
			notifs = append(notifs, n...)
		}
		for _, i := range accuIdx {
			if !reported[i] {
				notifs = append(notifs, m.accuracyReport(plan.Events[i], now, models[i])...)
			}
		}
		m.mu.Lock()
		if s.version == version {
			s.models = models // the models used are known whether or not a notification follows
		}
		m.mu.Unlock()
		if len(notifs) == 0 {
			m.mu.Lock()
			if s.version == version {
				if !sameAccu(accuOf(plan, s.armed), accuOf(plan, armed)) {
					s.countDirty = true // the accuracy state changed silently: written by expire
				}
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
func (m *Manager) evaluate(ep EventPlan, now time.Time, armed map[string]bool, immediate bool, models *[]analytics.ModelRef) []gen.EventNotification {
	q := ep.Query
	switch {
	case ep.Offset > 0:
		q.Window, q.Prediction = analytics.Window{Start: now, End: now.Add(ep.Offset)}, true
	case ep.Offset < 0:
		q.Window = analytics.Window{Start: now.Add(ep.Offset), End: now}
	case ep.Periodic && !immediate:
		q.Window = analytics.Window{Start: now.Add(-ep.Period), End: now}
	case immediate:
		q.Window = analytics.Window{Start: now.Add(-m.o.ImmediateWindow), End: now}
	default:
		q.Window = analytics.Window{Start: now.Add(-m.o.ThresholdWindow), End: now}
	}
	var res analytics.Result
	var err error
	if q.Prediction {
		res, err = ep.Engine.(analytics.Predictor).Predict(q)
		q.Window = res.Valid // the notification's start and expiry: the validity period
		if err == nil && models != nil {
			*models = res.Models
		}
	} else {
		res, err = ep.Engine.Compute(q)
	}
	if err != nil {
		if !errors.Is(err, analytics.ErrUnavailable) {
			logger.ProducerLog.Warnf("analytics %s: %v", ep.Sub.Event, err)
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
		return m.withAccuracy(ep, armed, notifications(ep, q.Window, now, res), res)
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
		if !current[k] && !isAccuState(k) {
			delete(armed, k) // fell below: re-armed
		}
	}
	for k := range current {
		armed[k] = true
	}
	if fresh.Empty() {
		// No new crossing: the accuracy indications (pauseInd, resumeInd) still go out.
		return m.accuracyIndications(ep, armed, now, q.Window, res.Models)
	}
	// The crossings were computed from res's inputs: its metadata (anaMeta NUM_OF_SAMPLES,
	// DATA_WINDOW) describes them, and the accuracy information is that of the models res used.
	fresh.Models, fresh.Samples, fresh.DataWindow = res.Models, res.Samples, res.DataWindow
	return m.withAccuracy(ep, armed, notifications(ep, q.Window, now, fresh), res)
}

// The accuracy state keys of an event (in its armed map, reset by every update): accuPaused, a
// pauseInd sent and not yet followed by resumeInd; accuAdvised, a resumeInd sent while the
// consumer has the event paused (pauseFlg), not to be repeated until the accuracy drops again.
const (
	accuPaused  = "\x00accuracy-paused"
	accuAdvised = "\x00accuracy-resume-advised"
)

func isAccuState(k string) bool { return k == accuPaused || k == accuAdvised }

// withAccuracy applies the analytics accuracy requirement (accuReq) and the consumer's pause
// (pauseFlg) to an event's notifications (TS 29.520 V18.15.0 clause 4.2.2.4.2, Tables
// 5.1.6.2.3-1 and 5.1.6.2.5-1; TS 23.288 V18.13.0 clause 6.2D.2):
//   - Paused by the consumer: the analytics are not included (step 6). With accuDevThr, a
//     resumeInd is sent once, in an accuracy-only notification, when the accuracy meets it
//     (step 7); the event stays paused until the consumer's update (step 8).
//   - Below accuDevThr: the analytics are withheld (the threshold: "notify about the analytics
//     output ... only when the accuracy value is above") and an accuracy-only notification is
//     sent, with pauseInd the first time (step 5). When it meets accuDevThr again, the analytics
//     return with resumeInd (step 7).
//   - Otherwise the accuracy information goes with each notification, unless accuPeriod asks
//     for separate accuracy notifications (accuracyReport; step 4c).
//
// While the accuracy is not known yet (fewer than minNum judged predictions) the analytics go
// out without it, and nothing is paused or resumed by the NWDAF.
func (m *Manager) withAccuracy(ep EventPlan, armed map[string]bool, notifs []gen.EventNotification, res analytics.Result) []gen.EventNotification {
	if len(notifs) == 0 {
		return notifs
	}
	var info *gen.AccuracyInfo
	if ep.Accu != nil {
		info = accuracy.AccuracyInfo(m.o.Accuracy, res.Models, ep.Accu)
	}
	ind := gen.AnalyticsAccuracyIndication("")
	if info != nil && info.AnaAccuInd != nil {
		ind = *info.AnaAccuInd
	}
	yes := true
	only := func() gen.EventNotification {
		return gen.EventNotification{
			Event: notifs[0].Event, Start: notifs[0].Start, Expiry: notifs[0].Expiry,
			TimeStampGen: notifs[0].TimeStampGen, AccuInfo: info,
		}
	}
	if ep.Paused {
		switch {
		case ind == gen.NOTMEET:
			delete(armed, accuAdvised)
		case ind == gen.MEET && !armed[accuAdvised]:
			armed[accuAdvised] = true
			delete(armed, accuPaused) // this resumeInd answers an earlier pauseInd too
			n := only()
			n.ResumeInd = &yes
			return []gen.EventNotification{n}
		}
		return nil
	}
	if ind == gen.NOTMEET {
		if armed[accuPaused] && ep.AccuPeriod > 0 {
			return nil // reported every accuPeriod (accuracyReport)
		}
		n := only()
		if !armed[accuPaused] {
			n.PauseInd = &yes
			armed[accuPaused] = true
		}
		return []gen.EventNotification{n}
	}
	if ep.AccuPeriod == 0 {
		for i := range notifs {
			notifs[i].AccuInfo = info
		}
	}
	if armed[accuPaused] {
		// The analytics are sent again: the accuracy meets accuDevThr again, or is no longer
		// known (another model, or too few judged predictions), so the consumer is told.
		delete(armed, accuPaused)
		notifs[0].ResumeInd = &yes
		if notifs[0].AccuInfo == nil {
			notifs[0].AccuInfo = info
		}
	}
	return notifs
}

// accuracyIndications is the part of withAccuracy that needs no analytics output: for a
// threshold event without a new crossing, the indications its accuracy calls for (pauseInd when it
// drops below accuDevThr, resumeInd when it meets it again, resumeInd advice for a consumer-paused
// event), each in an accuracy-only notification.
func (m *Manager) accuracyIndications(ep EventPlan, armed map[string]bool, now time.Time, w analytics.Window, models []analytics.ModelRef) []gen.EventNotification {
	if ep.Accu == nil || ep.Offset <= 0 {
		return nil
	}
	info := accuracy.AccuracyInfo(m.o.Accuracy, models, ep.Accu)
	if info == nil || info.AnaAccuInd == nil {
		return nil
	}
	ind := *info.AnaAccuInd
	start, expiry, ts := w.Start.UTC(), w.End.UTC(), now.UTC()
	n := gen.EventNotification{Event: ep.Sub.Event, Start: &start, Expiry: &expiry, TimeStampGen: &ts, AccuInfo: info}
	yes := true
	switch {
	case ep.Paused && ind == gen.NOTMEET:
		delete(armed, accuAdvised)
	case ep.Paused && ind == gen.MEET && !armed[accuAdvised]:
		armed[accuAdvised] = true
		delete(armed, accuPaused) // this resumeInd answers an earlier pauseInd too
		n.ResumeInd = &yes
		return []gen.EventNotification{n}
	case !ep.Paused && ind == gen.NOTMEET && !armed[accuPaused]:
		armed[accuPaused] = true
		n.PauseInd = &yes
		return []gen.EventNotification{n}
	case !ep.Paused && ind == gen.MEET && armed[accuPaused]:
		delete(armed, accuPaused)
		n.ResumeInd = &yes
		return []gen.EventNotification{n}
	}
	return nil
}

// accuracyReport is the separate accuracy notification of an event with accuReq.accuPeriod
// (TS 23.288 V18.13.0 clause 6.2D.2 step 4c): the accuracy information only, for the models
// of the event's last prediction, also while the event is paused. Nothing is sent while the
// accuracy is not known (no prediction yet, or fewer than minNum judged predictions).
func (m *Manager) accuracyReport(ep EventPlan, now time.Time, models []analytics.ModelRef) []gen.EventNotification {
	if ep.Accu == nil || ep.AccuPeriod <= 0 {
		return nil
	}
	info := accuracy.AccuracyInfo(m.o.Accuracy, models, ep.Accu)
	if info == nil {
		return nil
	}
	ts := now.UTC()
	return []gen.EventNotification{{Event: ep.Sub.Event, TimeStampGen: &ts, AccuInfo: info}}
}

func anyDue(ts []time.Time, now time.Time) bool {
	for _, t := range ts {
		if !t.IsZero() && !t.After(now) {
			return true
		}
	}
	return false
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
	if len(res.NwPerf) > 0 {
		n := base
		infos := res.NwPerf
		n.NwPerfs = &infos
		out = append(out, n)
	}
	if len(res.Abnormal) > 0 {
		n := base
		infos := res.Abnormal
		n.AbnorBehavrs = &infos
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
		out = append(out, m.evaluate(ep, now, s.armed[i], immediate, &s.models[i])...)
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
	if d.plan.MaxReports > 0 {
		// Write-ahead: the count this report reaches is stored before it is sent, so that no
		// restart can lead to more than maxReportNbr reports (TS 23.502 V18.14.0 Table 4.15.1-1:
		// the subscription "ceases to exist" after them). Not stored: not sent now; the next
		// due time tries again.
		m.mu.Lock()
		next := s.reports + 1
		m.mu.Unlock()
		if err := m.writeRecord(ctx, s, d.version, next, ""); err != nil {
			logger.ProducerLog.Warnf("analytics subscription %s: report not sent, its count could not be stored first: %v", s.id, err)
			m.mu.Lock()
			s.busy = false
			m.mu.Unlock()
			return
		}
	}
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
	var finished, drop, accuChanged bool
	switch {
	case !current:
	case delivered:
		accuChanged = !sameAccu(accuOf(d.plan, s.armed), accuOf(d.plan, d.armed))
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
	s.ending = s.ending || finished || drop // until the removal is applied: never notified again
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
		// The final count was stored before the report (write-ahead): if the delete fails and
		// the NWDAF restarts, the load finds maxReportNbr reached and does not report again.
		logger.ProducerLog.Infof("analytics subscription %s reached maxReportNbr; ended", s.id)
		m.removeLogged(ctx, s, d.version)
	case drop:
		logger.ProducerLog.Warnf("analytics subscription %s dropped: notification to %s failed (status %d, %v)", s.id, uri, status, err)
		why := "notifications failed"
		if status == http.StatusNotFound {
			why = "consumer answered 404"
		}
		// The end first, so that a restart before the delete does not notify again.
		if werr := m.writeRecord(ctx, s, d.version, -1, why); werr != nil {
			logger.ProducerLog.Warnf("analytics subscription %s: end not recorded: %v", s.id, werr)
		}
		m.removeLogged(ctx, s, d.version)
	case current && !delivered && d.plan.MaxReports > 0:
		// The write-ahead counted a report that was not delivered: the count is put back
		// (best effort; if this fails, a restart allows one report fewer, never one more).
		m.persistReports(ctx, s, d.version)
	case accuChanged:
		// A pauseInd, resumeInd or resume advice was delivered: its state is stored (a failure
		// is retried by expire), so that a restart neither repeats nor forgets it.
		m.persistReports(ctx, s, d.version)
	}
	m.poke()
}

// removeLogged ends a subscription the NWDAF itself ends; a store failure is only logged
// (the record is dropped again at the next load if it can no longer be served).
func (m *Manager) removeLogged(ctx context.Context, s *sub, version int64) {
	switch err := m.remove(ctx, s, version); {
	case errors.Is(err, errSuperseded):
		logger.ProducerLog.Infof("analytics subscription %s: updated or deleted meanwhile; the end decided for the previous version is not applied", s.id)
	case err != nil:
		logger.ProducerLog.Warnf("analytics subscription %s ended; delete failed: %v", s.id, err)
	}
}

// persistReports stores the number of reports sent for version (only when maxReportNbr bounds
// them). It holds m.life like every other store write of a subscription, so a PUT never reads a
// revision this write is about to make stale. A version updated or deleted meanwhile is skipped
// (the PUT stored its own record, with no reports). When m.life cannot be had within
// StoreTimeout, the count is not stored, as on a store failure: the store keeps the write-ahead
// count (one report more than delivered), so a restart before the retry allows one report fewer,
// never one more. expire retries it (countDirty) once the store works again.
func (m *Manager) persistReports(ctx context.Context, s *sub, version int64) {
	err := m.writeRecord(ctx, s, version, -1, "")
	if err == nil || errors.Is(err, errSuperseded) {
		return
	}
	logger.ProducerLog.Warnf("analytics subscription %s: report count not stored (retried): %v", s.id, err)
	m.mu.Lock()
	if s.version == version {
		s.countDirty = true
	}
	m.mu.Unlock()
}

// writeRecord stores the record of version with the report count reports (-1: the count held)
// and the end marker ended, under m.life. errSuperseded when version is no longer current.
func (m *Manager) writeRecord(ctx context.Context, s *sub, version int64, reports int, ended string) error {
	if err := m.lock(ctx); err != nil {
		return err
	}
	defer m.unlock()
	m.mu.Lock()
	if m.subs[s.id] != s || s.version != version {
		m.mu.Unlock()
		return errSuperseded
	}
	if reports < 0 {
		if s.busy {
			// A send is in flight: its write-ahead already stored the count it may reach; the
			// delivered count must not overwrite it (a restart could then send one more).
			m.mu.Unlock()
			return errSuperseded
		}
		reports = s.reports
	}
	body, err := json.Marshal(record{Request: s.raw, Reports: reports, Ended: ended, Accu: accuOf(s.plan, s.armed)})
	if err != nil {
		m.mu.Unlock()
		return err
	}
	next := store.NBSubscription{
		ID: s.id, NotificationURI: deref(s.plan.Request.NotificationURI), Body: body,
		CreatedAt: s.created, UpdatedAt: m.o.Clock.Now(), Rev: s.rev,
	}
	m.mu.Unlock()
	updated, err := m.storeUpdate(ctx, s, next)
	if err != nil {
		return err
	}
	m.mu.Lock()
	// Any count written for the current version settles a pending put-back: a write-ahead is
	// either delivered (the count is exact) or put back again by send.
	s.rev, s.countDirty = updated.Rev, false
	m.mu.Unlock()
	return nil
}

// storeGet reads the record of id within StoreTimeout.
func (m *Manager) storeGet(ctx context.Context, id string) (store.NBSubscription, error) {
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	defer cancel()
	return m.o.Store.Get(sctx, id)
}

// storeUpdate writes next over the record of s; the caller holds m.life, so no other write of
// this NWDAF changes the record meanwhile. The store contract leaves an unknown outcome to the
// caller (store.ErrUnknownOutcome, or the mongo store's ErrConflict when a retry finds its own
// first attempt applied): the record is read again, and a record at next.Rev+1 with exactly
// next's content is this write, applied. When the read-back fails too, s is marked unsure and the
// next write reads the current revision first, so one ambiguous write cannot leave a stale
// revision that makes every later write conflict.
func (m *Manager) storeUpdate(ctx context.Context, s *sub, next store.NBSubscription) (store.NBSubscription, error) {
	same := func(cur store.NBSubscription) bool {
		return cur.NotificationURI == next.NotificationURI && bytes.Equal(cur.Body, next.Body)
	}
	m.mu.Lock()
	unsure := s.unsure
	m.mu.Unlock()
	if unsure {
		cur, err := m.storeGet(ctx, s.id)
		if err != nil {
			return store.NBSubscription{}, err
		}
		m.mu.Lock()
		s.rev, s.unsure = cur.Rev, false
		m.mu.Unlock()
		if same(cur) {
			return cur, nil
		}
		next.Rev = cur.Rev
	}
	sctx, cancel := context.WithTimeout(ctx, m.o.StoreTimeout)
	updated, err := m.o.Store.Update(sctx, next)
	cancel()
	if err == nil || !errors.Is(err, store.ErrUnknownOutcome) && !errors.Is(err, store.ErrConflict) {
		return updated, err
	}
	cur, gerr := m.storeGet(ctx, s.id)
	switch {
	case gerr == nil && cur.Rev == next.Rev+1 && same(cur):
		return cur, nil
	case gerr != nil && !errors.Is(gerr, store.ErrNotFound):
		m.mu.Lock()
		s.unsure = true
		m.mu.Unlock()
	}
	return store.NBSubscription{}, err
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
