// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package mlmodel is the AnLF side of Nnwdaf_MLModelProvision (TS 23.288 V18.13.0 clause 6.2A;
// TS 29.520 Rel-18 YAML TS29520_Nnwdaf_MLModelProvision.yaml 1.1.4): it subscribes at the NWDAF
// containing MTLF, receives the trained models, verifies and installs them for the forecast
// package (forecast.Models). The MTLF is locally configured (clause 6.2A.0 allows it).
//
// One MLEventNotif is one model: event (NF_LOAD, NSI_LOAD_LEVEL, NETWORK_PERFORMANCE), mLEventFilter naming its NF
// type, S-NSSAI or TAI, useCaseCxt naming the predicted value (implementation-defined, clause 6.2A.2
// NOTE 1). The artefact is served under its SHA-256 (mLModelUrl ends in /<sha256>.json); a
// fetched artefact whose digest differs, that does not parse, or whose key is not the one the
// notification named, is refused and the previous model (or the baseline) stays in use.
//
// Local restrictions (not TS 29.520 requirements, which leave them to the deployment): a
// notification is accepted only for this AnLF's current subscription (its subscriptionId is the
// last segment of the 201's Location), and artefacts are fetched only from the configured MTLF
// (mLModelUrl with the scheme and authority of APIRoot), so a notification cannot make the AnLF
// fetch from anywhere else.
//
// The 201 of each (re)subscription lists the MTLF's active models for it; a model installed
// earlier that the 201 no longer lists (the MTLF retired it) is withdrawn and the baseline
// answers for its key (reconcile). A failed subscription, or a 201 with a model that names no
// key, withdraws nothing.
//
// Lifecycle safety (a model that is no longer trusted does not keep answering):
//   - validityPeriod (TS 23.288 V18.13.0 clause 6.2A.2 outputs: "time period when the provided
//     ML Model Information applies", determined by the MTLF) is honoured: from its stopTime on
//     the model is not used (Model returns nil, the baseline answers) and Enforce drops it. An
//     MTLF that renews it with every 201 thereby gives a lease: a model whose MTLF stops offering
//     it, or cannot be reached, lapses at the latest at the end of its last validity period.
//   - a notification (or 201 entry) with an EMPTY validityPeriod (stopTime not after startTime)
//     is a revocation of that artefact (project interpretation of the standard attribute; TS
//     29.520 defines no withdrawal operation): the model is dropped at once and tombstoned. One
//     whose period has merely ended (by this NWDAF's clock) is not installed and is dropped, not
//     tombstoned.
//   - per key, the highest modelUniqueId notified is remembered even after its model went: an
//     older notification never installs a superseded model; a 201 never replaces a model a
//     notification installed while the 201 was answered with an older one.
//   - Options.Judge, the AnLF's own accuracy evidence (the runtime: accuracy.Assess with the
//     prediction.disableBelow coverage floor), suspends a model at install and at every Enforce
//     (lifecycle.go: SUSPENDED, kept in shadow, reinstated only with an operator approval).
//     Registrations (Nnwdaf_MLModelMonitor_Register/_Deregister, TS 23.288 clause 6.2E.3.2): with
//     Options.RegisterAt, every installed model with a modelUniqueId is registered at the MTLF
//     (this AnLF uses and monitors it) and deregistered when it is no longer installed (withdrawn,
//     revoked, expired, disabled, replaced, or at shutdown). The registrations follow the installed
//     set (syncRegistrations: on every change and every minute, retrying failures); the MTLF
//     answers a repeated registration with the existing one, so a restarted AnLF registers again
//     without duplicates. The MTLF's monitoring subscription has a lifecycle of its own.
//     A revoked artefact is tombstoned by its SHA-256 and never installed again; a suspended one
//     is held (lifecycle.go) and never made ACTIVE by a duplicate, a retry or a late or
//     out-of-order notification. A model whose lease merely lapsed is neither (its MTLF may renew
//     it). With Options.States both decisions survive a restart; Judge also sees the restored
//     accuracy outcomes (the runtime starts the client after they are loaded).
package mlmodel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/netperf"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/nfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodelmonitor"
)

// API is the MTLF's API name and version.
const (
	API     = "nnwdaf-mlmodelprovision"
	Version = "v1"
	peer    = "MTLF"
)

// Recorder results: a model not installed; a notification older than one already seen.
const (
	resultRefused = "refused"
	resultStale   = "stale"
)

// MLEventSubscription is TS29520_Nnwdaf_MLModelProvision.yaml MLEventSubscription (the
// attributes this client sends).
type MLEventSubscription struct {
	MLEvent       gen.NwdafEvent  `json:"mLEvent"`
	MLEventFilter gen.EventFilter `json:"mLEventFilter"`
}

// MLModelAddr is MLModelAddr.
type MLModelAddr struct {
	MLModelURL *string `json:"mLModelUrl,omitempty"`
	MlFileFqdn *string `json:"mlFileFqdn,omitempty"`
}

// MLEventNotif is MLEventNotif.
type MLEventNotif struct {
	Event          gen.NwdafEvent   `json:"event"`
	NotifCorreID   *string          `json:"notifCorreId,omitempty"`
	MLFileAddr     *MLModelAddr     `json:"mLFileAddr,omitempty"`
	ValidityPeriod *gen.TimeWindow  `json:"validityPeriod,omitempty"`
	ModelUniqueID  *int             `json:"modelUniqueId,omitempty"`
	UseCaseCxt     *string          `json:"useCaseCxt,omitempty"`
	MLEventFilter  *gen.EventFilter `json:"mLEventFilter,omitempty"`
}

// NwdafMLModelProvSubsc is NwdafMLModelProvSubsc.
type NwdafMLModelProvSubsc struct {
	MLEventSubscs []MLEventSubscription `json:"mLEventSubscs"`
	NotifURI      string                `json:"notifUri"`
	MLEventNotifs []MLEventNotif        `json:"mLEventNotifs,omitempty"`
	NotifCorreID  *string               `json:"notifCorreId,omitempty"`
	// EventReq is TS 29.523 ReportingInformation; the AnLF sets monDur, the end of the
	// subscription, so that the MTLF drops subscriptions of an AnLF that is gone.
	EventReq *gen.ReportingInformation `json:"eventReq,omitempty"`
}

// NwdafMLModelProvNotif is NwdafMLModelProvNotif.
type NwdafMLModelProvNotif struct {
	EventNotifs    []MLEventNotif `json:"eventNotifs"`
	SubscriptionID string         `json:"subscriptionId"`
}

// Options configures a Client.
type Options struct {
	APIRoot  string // the MTLF, e.g. http://nwdaf-mtlf:8080
	HTTP     *client.Client
	NotifURI string // this NWDAF's callback for the notifications
	CorrID   string
	NFTypes  []gen.NFType
	Slices   []gen.Snssai
	// TAIs are the tracking areas of the NETWORK_PERFORMANCE models (mLEventFilter networkArea).
	TAIs []gen.Tai
	// Resubscribe is how often the subscription is created again (an MTLF keeps it in memory);
	// the 201 of each brings the current models. Default 30m.
	Resubscribe time.Duration
	Clock       clock.Clock
	Recorder    Recorder
	// Judge, when set, tells whether this AnLF's own accuracy evidence suspends the model
	// modelID of key, with the reason (the runtime: accuracy.Assess, service.localJudge).
	Judge func(key, modelID string) (disable bool, reason string)
	// RegisterAt, when set, is the API root of the MTLF's Nnwdaf_MLModelMonitor service (the
	// MTLF's apiRoot) at which the installed models are registered; ConsumerID is this NWDAF's
	// NF instance ID (MLModelMonitorReg consumerId).
	RegisterAt string
	ConsumerID string
	// States, when set, keeps the SUSPENDED and REVOKED decisions and gives the operator's
	// requests (lifecycle.go). Reinstatable tells whether the fresh shadow evidence of modelID
	// since its suspension allows an approved reinstatement (the runtime: accuracy.Assess).
	States       store.ModelStates
	Reinstatable func(key, modelID string, since time.Time) (ok bool, reason string)
}

// Recorder counts the models installed and refused (metrics.Metrics implements it).
type Recorder interface {
	ObserveMLModel(result string)
}

// Client holds the installed models; it implements forecast.Models.
type Client struct {
	o Options

	mu     sync.RWMutex
	models map[string]forecast.Model
	uids   map[string]int       // the modelUniqueId of each installed model (0: none given)
	gens   map[string]int       // the install generation of each installed model
	gen    int                  // incremented by every install
	sub    string               // the subscription's URI at the MTLF
	shas   map[string]string    // the artefact SHA-256 of each installed model
	valid  map[string]time.Time // the end of each installed model's validityPeriod (zero: none)
	tomb   map[string]string    // revoked or disabled artefacts by SHA-256: the reason
	since  map[string]time.Time // when each installed model was installed (and registered)
	// hwm: per key, the highest modelUniqueId notified; not cleared when the key's model goes,
	// so an older notification arriving after it cannot install a superseded model.
	hwm map[string]int
	// held: suspended models and shadow candidates by SHA-256 (lifecycle.go); stateQueue: the
	// decisions not stored yet.
	held       map[string]*held
	stateQueue []store.ModelState
	regs       map[int]string // the MLModelMonitor registration (Location) of each registered modelUniqueId
	// regPause: the MTLF answered a registration with 404, 405 or 501 (it does not serve
	// Nnwdaf_MLModelMonitor_Register, e.g. an older MTLF): no new attempt before this time.
	regPause time.Time
	kick     chan struct{} // the installed set changed: syncRegistrations
}

// New returns a Client; Run subscribes.
func New(o Options) *Client {
	if o.Resubscribe <= 0 {
		o.Resubscribe = 30 * time.Minute
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	return &Client{
		o: o, models: map[string]forecast.Model{}, uids: map[string]int{}, gens: map[string]int{},
		shas: map[string]string{}, valid: map[string]time.Time{}, tomb: map[string]string{}, since: map[string]time.Time{},
		regs: map[int]string{}, kick: make(chan struct{}, 1), hwm: map[string]int{}, held: map[string]*held{},
	}
}

// Model implements forecast.Models: nil (the baseline answers) for a key without a model or
// whose model's validity period has ended.
func (c *Client) Model(key string) forecast.Model {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if end := c.valid[key]; !end.IsZero() && !c.o.Clock.Now().Before(end) {
		return nil
	}
	return c.models[key]
}

// InstalledByUID returns the installed models that have a modelUniqueId, by it
// (Nnwdaf_MLModelMonitor names models by it).
func (c *Client) InstalledByUID() map[int]mlmodelmonitor.InstalledModel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := map[int]mlmodelmonitor.InstalledModel{}
	for k, m := range c.models {
		if uid := c.uids[k]; uid > 0 {
			out[uid] = mlmodelmonitor.InstalledModel{Key: k, ModelID: m.ID(), Since: c.since[k]}
		}
	}
	return out
}

// Installed returns the keys and model IDs installed.
func (c *Client) Installed() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := map[string]string{}
	for k, m := range c.models {
		out[k] = m.ID()
	}
	return out
}

// Run subscribes every Resubscribe (retrying sooner after a failure) until ctx ends, then
// unsubscribes.
func (c *Client) Run(ctx context.Context) {
	// The stored decisions first: a revoked or suspended artefact must not be activated by the
	// first 201. While they cannot be read, nothing is installed (the baseline answers).
	for attempt := 1; ; attempt++ {
		err := c.LoadStates(ctx)
		if err == nil {
			break
		}
		logger.ConsumerLog.Warnf("ML model lifecycle: read the stored states (attempt %d): %v; no model is used until then", attempt, err)
		select {
		case <-ctx.Done():
			return
		case <-c.o.Clock.After(30 * time.Second):
		}
	}
	wait := time.Duration(0)
	for {
		select {
		case <-ctx.Done():
			c.unsubscribe()
			c.deregisterAll()
			return
		case <-c.o.Clock.After(wait):
		}
		if err := c.subscribe(ctx); err != nil {
			logger.ConsumerLog.Warnf("ML model provisioning: subscription at %s failed, retrying in 1m: %v", c.o.APIRoot, err)
			wait = time.Minute
			continue
		}
		wait = c.o.Resubscribe
	}
}

func (c *Client) request() NwdafMLModelProvSubsc {
	// The subscription is made again every Resubscribe: it lasts two of them.
	end := c.o.Clock.Now().Add(2 * c.o.Resubscribe).UTC().Truncate(time.Second)
	req := NwdafMLModelProvSubsc{NotifURI: c.o.NotifURI, EventReq: &gen.ReportingInformation{MonDur: &end}}
	if c.o.CorrID != "" {
		id := c.o.CorrID
		req.NotifCorreID = &id
	}
	if len(c.o.NFTypes) > 0 {
		types := append([]gen.NFType(nil), c.o.NFTypes...)
		req.MLEventSubscs = append(req.MLEventSubscs, MLEventSubscription{MLEvent: gen.NwdafEventNFLOAD, MLEventFilter: gen.EventFilter{NfTypes: &types}})
	}
	if len(c.o.Slices) > 0 {
		var infos []gen.NsiIdInfo
		for _, s := range c.o.Slices {
			infos = append(infos, gen.NsiIdInfo{Snssai: s})
		}
		req.MLEventSubscs = append(req.MLEventSubscs, MLEventSubscription{MLEvent: gen.NwdafEventNSILOADLEVEL, MLEventFilter: gen.EventFilter{NsiIdInfos: &infos}})
	}
	if len(c.o.TAIs) > 0 {
		tais := append([]gen.Tai(nil), c.o.TAIs...)
		req.MLEventSubscs = append(req.MLEventSubscs, MLEventSubscription{
			MLEvent:       gen.NwdafEventNETWORKPERFORMANCE,
			MLEventFilter: gen.EventFilter{NetworkArea: &gen.NpcfBDTPolicyControlNetworkAreaInfo{Tais: &tais}},
		})
	}
	return req
}

func (c *Client) subscribe(ctx context.Context) error {
	root := strings.TrimRight(c.o.APIRoot, "/") + "/" + API + "/" + Version
	c.mu.RLock()
	before := c.gen // models installed after this (by a notification) are newer than the 201
	c.mu.RUnlock()
	resp, err := c.o.HTTP.Do(ctx, client.Request{
		Peer: peer, Operation: "MLModelProvision_Subscribe", Method: http.MethodPost,
		URL: root + "/subscriptions", Body: c.request(),
	})
	if err != nil {
		return err
	}
	if err := resp.Err(peer, "MLModelProvision_Subscribe"); err != nil {
		return err
	}
	var created NwdafMLModelProvSubsc
	if err := resp.Decode(&created); err != nil {
		return fmt.Errorf("decode the created subscription: %w", err)
	}
	old := c.swapSub(resp.Header.Get("Location"))
	if old != "" {
		c.delete(ctx, old)
	}
	logger.ConsumerLog.Infof("ML model provisioning: subscribed at %s (%d models offered)",
		resp.Header.Get("Location"), len(created.MLEventNotifs))
	c.install(ctx, created.MLEventNotifs, true, before)
	c.reconcile(created.MLEventNotifs, before)
	return nil
}

// reconcile drops the installed models that the 201 no longer offers: its mLEventNotifs are the
// MTLF's active models for this subscription (the MTLF retires a model that no longer beats the
// baseline; TS 29.520 has no withdrawal notification), so the baseline answers for those keys.
// It is called only after a 201 that decoded; if any model of it names no key, the list is not
// known to be complete and nothing is dropped. A key the 201 offers is kept even if its artefact
// could not be fetched (the installed model stays), and a model installed by a notification
// after the request was sent (generation after before) is kept.
func (c *Client) reconcile(offered []MLEventNotif, before int) {
	keys := map[string]bool{}
	for _, n := range offered {
		k, err := KeyOf(n)
		if err != nil {
			logger.ConsumerLog.Warnf("ML model provisioning: the 201 holds a model without a key (%v): no model withdrawn", err)
			return
		}
		keys[k] = true
	}
	var dropped []string
	c.mu.Lock()
	for k, m := range c.models {
		if keys[k] || c.gens[k] > before {
			continue
		}
		dropped = append(dropped, k+" ("+m.ID()+")")
		c.forget(k)
	}
	c.mu.Unlock()
	sort.Strings(dropped)
	for _, d := range dropped {
		logger.ConsumerLog.Infof("ML model provisioning: %s is no longer offered by the MTLF: withdrawn, the baseline answers", d)
		if c.o.Recorder != nil {
			c.o.Recorder.ObserveMLModel("withdrawn")
		}
	}
}

func (c *Client) swapSub(uri string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.sub
	c.sub = uri
	return old
}

func (c *Client) delete(ctx context.Context, uri string) {
	resp, err := c.o.HTTP.Do(ctx, client.Request{Peer: peer, Operation: "MLModelProvision_Unsubscribe", Method: http.MethodDelete, URL: uri})
	if err == nil {
		err = resp.Err(peer, "MLModelProvision_Unsubscribe")
	}
	if err != nil {
		logger.ConsumerLog.Debugf("ML model provisioning: unsubscribe %s: %v", uri, err)
	}
}

func (c *Client) unsubscribe() {
	if uri := c.swapSub(""); uri != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c.delete(ctx, uri)
	}
}

// Notify handles an Nnwdaf_MLModelProvision_Notify (the callback calls it).
func (c *Client) Notify(ctx context.Context, n NwdafMLModelProvNotif) {
	c.mu.RLock()
	sub := c.sub
	c.mu.RUnlock()
	if sub == "" || path.Base(sub) != n.SubscriptionID {
		logger.ConsumerLog.Warnf("ML model provisioning: notification for subscription %q, not the current one: ignored",
			n.SubscriptionID)
		if c.o.Recorder != nil {
			for range n.EventNotifs {
				c.o.Recorder.ObserveMLModel(resultRefused)
			}
		}
		return
	}
	c.Install(ctx, n.EventNotifs)
}

// Install fetches, verifies and installs the models the notifications describe. The MTLF numbers
// the versions of a key in increasing modelUniqueId: a notification older than the installed
// model (a delayed or reordered one; notifications are installed concurrently) is ignored, so it
// never replaces a newer model.
func (c *Client) Install(ctx context.Context, notifs []MLEventNotif) {
	c.install(ctx, notifs, false, 0)
}

// install: current is true for the models of a 201, the MTLF's active models now, which are
// installed whatever their modelUniqueId (an MTLF whose registry was rebuilt numbers from 1 again).
// before (current only): the install generation when the request was sent; a model a
// notification installed after it (generation > before) is not replaced by an older one of the 201.
func (c *Client) install(ctx context.Context, notifs []MLEventNotif, current bool, before int) {
	for _, n := range notifs {
		if c.revoke(n) {
			continue
		}
		key, m, sha, err := c.fetch(ctx, n)
		result := "installed"
		uid := 0
		if n.ModelUniqueID != nil {
			uid = *n.ModelUniqueID
		}
		if err == nil {
			c.mu.Lock()
			isHeld := c.holdOfferedLocked(sha, m, uid, validityEnd(n))
			if !isHeld {
				if h := c.held[sha]; h != nil && h.candidate {
					delete(c.held, sha) // the MTLF offers the candidate: promoted there; activated below
				}
			}
			c.mu.Unlock()
			if isHeld {
				if c.o.Recorder != nil {
					c.o.Recorder.ObserveMLModel(resultSuspended)
				}
				logger.ConsumerLog.Debugf("ML model provisioning: %s (%s) is suspended here: offered again, kept in shadow", m.ID(), key)
				continue
			}
			err = c.admissible(key, m, sha, uid, validityEnd(n))
		}
		if errors.Is(err, errSuspended) {
			if c.o.Recorder != nil {
				c.o.Recorder.ObserveMLModel(resultSuspended)
			}
			continue
		}
		if err != nil {
			result = resultRefused
			logger.ConsumerLog.Warnf("ML model provisioning: model refused: %v", err)
		} else {
			end := validityEnd(n)
			c.mu.Lock()
			prev, prevUID := c.models[key], c.uids[key]
			switch {
			case c.tomb[sha] != "":
				// Tombstoned while it was being fetched (a revocation that overtook it).
				result = resultRefused
			case prev != nil && prev.ID() == m.ID() && c.shas[key] == sha:
				result = "unchanged"
				c.uids[key] = max(prevUID, uid)
				c.hwm[key] = max(c.hwm[key], uid)
				if !end.IsZero() { // the renewed lease; a notification without one leaves it as it is
					c.valid[key] = end
				}
			case !current && uid > 0 && uid < c.hwm[key]:
				result = resultStale // older than a model notified before (installed or gone since)
			case current && prev != nil && c.gens[key] > before && uid > 0 && prevUID > 0 && uid < prevUID:
				result = resultStale // the 201 is older than a model notified while it was answered
			default:
				c.gen++
				c.models[key], c.uids[key], c.gens[key], c.shas[key], c.valid[key] = m, uid, c.gen, sha, end
				c.since[key] = c.o.Clock.Now()
				if current {
					c.hwm[key] = uid // the MTLF's current model (its registry may number from 1 again)
				} else {
					c.hwm[key] = max(c.hwm[key], uid)
				}
				c.changed()
			}
			c.mu.Unlock()
			switch result {
			case "installed":
				logger.ConsumerLog.Infof("ML model provisioning: %s now uses %s", key, m.ID())
			case resultStale:
				logger.ConsumerLog.Warnf("ML model provisioning: %s (modelUniqueId %d) is older than modelUniqueId %d of %s: ignored",
					m.ID(), uid, max(prevUID, c.hwmOf(key)), key)
			case resultRefused:
				logger.ConsumerLog.Warnf("ML model provisioning: %s was revoked while it was fetched: not installed", m.ID())
			}
		}
		if c.o.Recorder != nil {
			c.o.Recorder.ObserveMLModel(result)
		}
	}
}

// KeyOf is the model key a notification names: event/subject/value.
func KeyOf(n MLEventNotif) (string, error) {
	if n.UseCaseCxt == nil || *n.UseCaseCxt == "" || n.MLEventFilter == nil {
		return "", errors.New("the notification names no mLEventFilter and useCaseCxt")
	}
	f := n.MLEventFilter
	switch n.Event {
	case gen.NwdafEventNFLOAD:
		if f.NfTypes == nil || len(*f.NfTypes) != 1 {
			return "", errors.New("an NF_LOAD model names one NF type")
		}
		return nfload.ModelKey(string((*f.NfTypes)[0]), *n.UseCaseCxt), nil
	case gen.NwdafEventNSILOADLEVEL:
		if f.NsiIdInfos == nil || len(*f.NsiIdInfos) != 1 {
			return "", errors.New("an NSI_LOAD_LEVEL model names one S-NSSAI")
		}
		return sliceload.NsiModelKey((*f.NsiIdInfos)[0].Snssai, *n.UseCaseCxt), nil
	case gen.NwdafEventNETWORKPERFORMANCE:
		if f.NetworkArea == nil || f.NetworkArea.Tais == nil || len(*f.NetworkArea.Tais) != 1 {
			return "", errors.New("a NETWORK_PERFORMANCE model names one TAI (networkArea.tais)")
		}
		return netperf.ModelKey(uecount.TAIKey((*f.NetworkArea.Tais)[0]), *n.UseCaseCxt), nil
	}
	return "", fmt.Errorf("models for %s are not used", n.Event)
}

func (c *Client) fetch(ctx context.Context, n MLEventNotif) (key string, m forecast.Model, sha string, err error) {
	key, err = KeyOf(n)
	if err != nil {
		return "", nil, "", err
	}
	if n.MLFileAddr == nil || n.MLFileAddr.MLModelURL == nil {
		return "", nil, "", fmt.Errorf("%s: no mLModelUrl", key)
	}
	u := *n.MLFileAddr.MLModelURL
	if !c.fromMTLF(u) {
		return "", nil, "", fmt.Errorf("%s: mLModelUrl %s is not on the MTLF %s", key, u, c.o.APIRoot)
	}
	want := shaOf(n)
	if want == "" {
		return "", nil, "", fmt.Errorf("%s: mLModelUrl %s does not name the artefact's SHA-256", key, u)
	}
	if why := c.tombstone(want); why != "" {
		return "", nil, "", fmt.Errorf("%s: artefact %s was %s: not installed again", key, want[:12], why)
	}
	resp, err := c.o.HTTP.Do(ctx, client.Request{Peer: peer, Operation: "MLModelFetch", Method: http.MethodGet, URL: u})
	if err != nil {
		return "", nil, "", err
	}
	if err = resp.Err(peer, "MLModelFetch"); err != nil {
		return "", nil, "", err
	}
	sum := sha256.Sum256(resp.Body)
	if got := hex.EncodeToString(sum[:]); got != want {
		return "", nil, "", fmt.Errorf("%s: artefact digest %s, URL names %s", key, got, want)
	}
	parsed, err := forecast.ParseModel(resp.Body) // Holt-Winters (schema 1) or gbt-quantile (schema 2)
	if err != nil {
		return "", nil, "", fmt.Errorf("%s: %w", key, err)
	}
	if parsed.Key() != key {
		return "", nil, "", fmt.Errorf("artefact key %s, the notification named %s", parsed.Key(), key)
	}
	return key, parsed, want, nil
}

// shaOf is the artefact SHA-256 the notification's mLModelUrl names (/<sha256>.json), or "".
func shaOf(n MLEventNotif) string {
	if n.MLFileAddr == nil || n.MLFileAddr.MLModelURL == nil {
		return ""
	}
	s := strings.TrimSuffix(path.Base(*n.MLFileAddr.MLModelURL), ".json")
	if len(s) != 64 {
		return ""
	}
	if _, err := hex.DecodeString(s); err != nil {
		return ""
	}
	return strings.ToLower(s)
}

// validityEnd is the end of the notification's validityPeriod (zero: none).
func validityEnd(n MLEventNotif) time.Time {
	if n.ValidityPeriod == nil {
		return time.Time{}
	}
	return n.ValidityPeriod.StopTime
}

func (c *Client) tombstone(sha string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.tomb[sha]
}

// admissible refuses a fetched model that this AnLF's own accuracy evidence disables.
// errSuspended: the fetched model is suspended at once (its evidence), not installed.
var errSuspended = errors.New("suspended")

func (c *Client) admissible(key string, m forecast.Model, sha string, uid int, end time.Time) error {
	if c.o.Judge == nil {
		return nil
	}
	if off, why := c.o.Judge(key, m.ID()); off {
		now := c.o.Clock.Now()
		c.mu.Lock()
		c.held[sha] = &held{key: key, modelID: m.ID(), uid: uid, model: m, since: now, reason: why, valid: end}
		c.queueState(store.ModelState{
			SHA256: sha, Key: key, ModelID: m.ID(), State: store.ModelSuspended, Reason: why,
			At: now, By: actorAnLF,
		})
		c.mu.Unlock()
		logger.ConsumerLog.Warnf("ML model lifecycle: %s (%s) suspended at install: %s; evaluated in shadow", m.ID(), key, why)
		return errSuspended
	}
	return nil
}

// revoke handles a notification whose validityPeriod gives no time to use the artefact:
//   - an empty period (stopTime not after startTime): a revocation by the MTLF; the artefact is
//     tombstoned and, if installed, dropped at once. No clock difference makes it valid.
//   - a period that has ended (stopTime not after now): an expired lease; the artefact is not
//     installed and, if installed, dropped, but not tombstoned (the MTLF may renew it; a clock
//     ahead of the MTLF's must not tombstone live models).
//
// Reports whether n was one of these (the caller then neither fetches nor installs it).
func (c *Client) revoke(n MLEventNotif) bool {
	if n.ValidityPeriod == nil || n.ValidityPeriod.StopTime.IsZero() {
		return false
	}
	start, end := n.ValidityPeriod.StartTime, n.ValidityPeriod.StopTime
	revoked := !start.IsZero() && !end.After(start)
	if !revoked && c.o.Clock.Now().Before(end) {
		return false
	}
	sha := shaOf(n)
	key, kerr := KeyOf(n)
	if sha == "" || kerr != nil {
		logger.ConsumerLog.Warnf("ML model provisioning: a notification without a usable validity period names no artefact or key: ignored")
		return true
	}
	c.mu.Lock()
	_, was := c.tomb[sha]
	if revoked && !was {
		c.tomb[sha] = "revoked (empty validity period " + end.UTC().Format(time.RFC3339) + ")"
		delete(c.held, sha)
		c.queueState(store.ModelState{
			SHA256: sha, Key: key, State: store.ModelRevoked,
			Reason: "revoked by the MTLF: empty validity period", At: c.o.Clock.Now(), By: "mtlf",
		})
	}
	var dropped string
	if m := c.models[key]; m != nil && c.shas[key] == sha {
		dropped = m.ID()
		c.forget(key)
	}
	c.mu.Unlock()
	what, result := "revoked by the MTLF", "revoked"
	if !revoked {
		what, result = "its validity period ended "+end.UTC().Format(time.RFC3339), "expired"
	}
	switch {
	case dropped != "":
		logger.ConsumerLog.Warnf("ML model provisioning: %s (%s) %s: withdrawn, the baseline answers", key, dropped, what)
	case revoked && !was:
		logger.ConsumerLog.Infof("ML model provisioning: artefact %s of %s revoked (not installed)", sha[:12], key)
	}
	if c.o.Recorder != nil {
		c.o.Recorder.ObserveMLModel(result)
	}
	return true
}

func (c *Client) hwmOf(key string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.hwm[key]
}

// forget removes the installed model of key; c.mu must be held.
func (c *Client) forget(key string) {
	c.changed()
	delete(c.models, key)
	delete(c.uids, key)
	delete(c.gens, key)
	delete(c.shas, key)
	delete(c.valid, key)
	delete(c.since, key)
}

// Enforce drops the installed models whose validity period has ended (not tombstoned: the MTLF
// may renew them) and those this AnLF's accuracy evidence disables (tombstoned).
func (c *Client) Enforce() {
	now := c.o.Clock.Now()
	type inst struct {
		key, id, sha string
		end          time.Time
	}
	var all []inst
	c.mu.RLock()
	for k, m := range c.models {
		all = append(all, inst{k, m.ID(), c.shas[k], c.valid[k]})
	}
	c.mu.RUnlock()
	sort.Slice(all, func(i, j int) bool { return all[i].key < all[j].key })
	for _, x := range all {
		var why, result string
		if !x.end.IsZero() && !now.Before(x.end) {
			why, result = "its validity period ended "+x.end.UTC().Format(time.RFC3339), "expired"
		} else if c.o.Judge != nil {
			if off, r := c.o.Judge(x.key, x.id); off {
				why, result = r, resultSuspended
			}
		}
		if why == "" {
			continue
		}
		c.mu.Lock()
		m := c.models[x.key]
		if m == nil || m.ID() != x.id || c.shas[x.key] != x.sha { // replaced meanwhile
			c.mu.Unlock()
			continue
		}
		if result == resultSuspended && x.sha != "" {
			c.suspendLocked(x.key, x.sha, why) // kept for shadow evaluation, not tombstoned
		} else {
			c.forget(x.key)
		}
		c.mu.Unlock()
		logger.ConsumerLog.Warnf("ML model provisioning: %s (%s) %s: %s; the baseline answers", x.key, x.id, result, why)
		if c.o.Recorder != nil {
			c.o.Recorder.ObserveMLModel(result)
		}
	}
}

// RunEnforce calls Enforce every interval and keeps the registrations in step with the
// installed models (at once after every change) until ctx ends.
func (c *Client) RunEnforce(ctx context.Context, every time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.o.Clock.After(every):
			c.Enforce()
		case <-c.kick:
		}
		c.SyncStates(ctx)
		c.syncRegistrations(ctx)
	}
}

// changed marks the installed set as changed (non-blocking).
func (c *Client) changed() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// MLModelMonitorReg is the TS 29.520 MLModelMonitorReg this AnLF sends.
type MLModelMonitorReg struct {
	ConsumerID string `json:"consumerId"`
	ModelID    int    `json:"modelId"`
}

// Registered returns the registered modelUniqueIds.
func (c *Client) Registered() []int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]int, 0, len(c.regs))
	for uid := range c.regs {
		out = append(out, uid)
	}
	sort.Ints(out)
	return out
}

// syncRegistrations registers the installed models not registered yet and deregisters the
// registrations of models no longer installed; a failure is retried at the next call.
func (c *Client) syncRegistrations(ctx context.Context) {
	if c.o.RegisterAt == "" {
		return
	}
	c.mu.RLock()
	want := map[int]bool{}
	for k := range c.models {
		if uid := c.uids[k]; uid > 0 {
			want[uid] = true
		}
	}
	have := maps.Clone(c.regs)
	c.mu.RUnlock()
	root := strings.TrimRight(c.o.RegisterAt, "/") + "/nnwdaf-mlmodelmonitor/v1/registrations"
	c.mu.RLock()
	paused := c.o.Clock.Now().Before(c.regPause)
	c.mu.RUnlock()
	for _, uid := range sortedKeys(want) {
		if have[uid] != "" || paused {
			continue
		}
		resp, err := c.o.HTTP.Do(ctx, client.Request{
			Peer: peer, Operation: "MLModelMonitor_Register", Method: http.MethodPost,
			URL: root, Body: MLModelMonitorReg{ConsumerID: c.o.ConsumerID, ModelID: uid},
		})
		if err == nil {
			err = resp.Err(peer, "MLModelMonitor_Register")
		}
		loc := ""
		if err == nil {
			if loc = resp.Header.Get("Location"); !strings.HasPrefix(loc, root+"/") {
				err = fmt.Errorf("201 without a registration Location (%q)", loc)
			}
		}
		if err != nil && resp != nil && (resp.Status == http.StatusNotFound || resp.Status == http.StatusMethodNotAllowed ||
			resp.Status == http.StatusNotImplemented) {
			c.mu.Lock()
			first := c.regPause.IsZero()
			c.regPause = c.o.Clock.Now().Add(c.o.Resubscribe)
			c.mu.Unlock()
			if first {
				logger.ConsumerLog.Warnf("ML model monitoring: the MTLF at %s does not serve registrations (HTTP %d): "+
					"models are used unregistered; trying again every %s", c.o.RegisterAt, resp.Status, c.o.Resubscribe)
			}
			paused = true
			continue
		}
		if err != nil {
			logger.ConsumerLog.Warnf("ML model monitoring: register model %d at %s failed, retrying: %v", uid, c.o.RegisterAt, err)
			continue
		}
		c.mu.Lock()
		c.regs[uid] = loc
		c.mu.Unlock()
		logger.ConsumerLog.Infof("ML model monitoring: model %d registered at %s", uid, loc)
	}
	for _, uid := range sortedKeys(have) {
		if want[uid] {
			continue
		}
		if c.deregister(ctx, uid, have[uid]) {
			c.mu.Lock()
			if c.regs[uid] == have[uid] {
				delete(c.regs, uid)
			}
			c.mu.Unlock()
		}
	}
}

// deregister deletes one registration; 204 and 404 (already gone) both end it.
func (c *Client) deregister(ctx context.Context, uid int, loc string) bool {
	resp, err := c.o.HTTP.Do(ctx, client.Request{Peer: peer, Operation: "MLModelMonitor_Deregister", Method: http.MethodDelete, URL: loc})
	if err == nil && resp.Status != http.StatusNotFound {
		err = resp.Err(peer, "MLModelMonitor_Deregister")
	}
	if err != nil {
		logger.ConsumerLog.Warnf("ML model monitoring: deregister model %d (%s) failed, retrying: %v", uid, loc, err)
		return false
	}
	logger.ConsumerLog.Infof("ML model monitoring: model %d deregistered (%s)", uid, loc)
	return true
}

// deregisterAll deletes every registration (this AnLF stops: it no longer uses the models).
func (c *Client) deregisterAll() {
	c.mu.Lock()
	regs := c.regs
	c.regs = map[int]string{}
	c.mu.Unlock()
	if len(regs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, uid := range sortedKeys(regs) {
		c.deregister(ctx, uid, regs[uid])
	}
}

func sortedKeys[V any](m map[int]V) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

// fromMTLF reports whether u has the scheme and authority of the configured MTLF.
func (c *Client) fromMTLF(u string) bool {
	a, err := url.Parse(u)
	if err != nil {
		return false
	}
	b, err := url.Parse(c.o.APIRoot)
	if err != nil {
		return false
	}
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Host, b.Host)
}
