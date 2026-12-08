// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mlmodel

// Model lifecycle states at this AnLF:
//
//	ACTIVE     installed and served (c.models)
//	SUSPENDED  this AnLF's own evidence showed it untrustworthy (Options.Judge): it stops
//	           serving at once (the baseline answers), the artefact is kept and evaluated in
//	           shadow (Shadow: predicted and judged, never served). A notification, a 201, a
//	           duplicate or a renewal of it never makes it ACTIVE again: only an operator
//	           approval (store.ModelReinstateApproved) together with fresh shadow evidence
//	           since the suspension (Options.Reinstatable) does.
//	REVOKED    revoked by the MTLF (an empty validityPeriod) or by the operator: its SHA-256 is
//	           tombstoned, never installed or evaluated again.
//	SHADOW     a candidate the operator asked to evaluate (store.ModelShadowRequested): fetched
//	           by its SHA-256 from the configured MTLF, evaluated, never served; it becomes ACTIVE
//	           only when the MTLF offers it (an operator promotion at the MTLF).
//
// With Options.States the SUSPENDED and REVOKED decisions are stored and read back at start, so
// they survive a restart, and the operator's requests are read every minute.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

const (
	resultSuspended   = "suspended"
	resultReinstated  = "reinstated"
	actorAnLF         = "anlf"
	reinstateLogEvery = time.Hour
)

// held is a model kept but not served: suspended, or a shadow candidate.
type held struct {
	key, modelID string
	uid          int
	model        forecast.Model // nil until the artefact is available (after a restart)
	since        time.Time
	reason       string
	candidate    bool
	valid        time.Time // the lease of the last offer of this artefact (zero: none)
	lastNote     time.Time // when a pending approval was last logged
	// refused: an approval up to this time was refused because a newer model was active; it is
	// not applied later (the operator approves again). In memory: after a restart a pending
	// approval is evaluated again (still with the fresh-evidence rule).
	refused time.Time
}

// Shadow implements forecast.ShadowModels: the most recent held model of key with an artefact.
func (c *Client) Shadow(key string) forecast.Model {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var best *held
	for _, h := range c.held {
		if h.key == key && h.model != nil && (best == nil || h.since.After(best.since)) {
			best = h
		}
	}
	if best == nil {
		return nil
	}
	return best.model
}

// Held returns the held models: sha -> "SUSPENDED" or "SHADOW", for tests and status.
func (c *Client) Held() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := map[string]string{}
	for sha, h := range c.held {
		if h.candidate {
			out[sha] = "SHADOW"
		} else {
			out[sha] = store.ModelSuspended
		}
	}
	return out
}

// suspendLocked moves the installed model of key (artefact sha) to SUSPENDED; c.mu held.
func (c *Client) suspendLocked(key, sha, reason string) {
	m := c.models[key]
	h := &held{key: key, uid: c.uids[key], model: m, since: c.o.Clock.Now(), reason: reason, valid: c.valid[key]}
	if m != nil {
		h.modelID = m.ID()
	}
	c.forget(key)
	c.held[sha] = h
	c.queueState(store.ModelState{
		SHA256: sha, Key: key, ModelID: h.modelID, State: store.ModelSuspended, Reason: reason,
		At: h.since, By: actorAnLF,
	})
}

// holdOffered handles the offer (a 201 entry or a notification) of an artefact this AnLF holds:
// it is not activated; a suspended one gets its artefact (after a restart) and the offer's lease.
// Reports whether sha is held; c.mu held.
func (c *Client) holdOfferedLocked(sha string, m forecast.Model, uid int, end time.Time) bool {
	h := c.held[sha]
	if h == nil || h.candidate {
		return false
	}
	if h.model == nil {
		h.model, h.modelID = m, m.ID()
	}
	h.uid = max(h.uid, uid)
	if !end.IsZero() {
		h.valid = end
	}
	return true
}

// queueState stores a decision at the next syncStates; c.mu held.
func (c *Client) queueState(s store.ModelState) {
	if c.o.States != nil {
		c.stateQueue = append(c.stateQueue, s)
	}
}

// LoadStates reads the stored decisions (at start, before the first subscription): REVOKED
// artefacts are tombstoned, SUSPENDED ones held (their artefact comes with the MTLF's next offer).
func (c *Client) LoadStates(ctx context.Context) error {
	if c.o.States == nil {
		return nil
	}
	all, err := c.o.States.All(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range all {
		switch s.State {
		case store.ModelRevoked:
			c.tomb[s.SHA256] = "revoked (" + s.Reason + ")"
		case store.ModelSuspended:
			if c.held[s.SHA256] == nil {
				c.held[s.SHA256] = &held{key: s.Key, modelID: s.ModelID, since: s.At, reason: s.Reason}
			}
		}
	}
	return nil
}

// SyncStates writes the queued decisions and applies the operator's requests (the minute loop,
// RunEnforce, calls it; exported for tests and tools).
func (c *Client) SyncStates(ctx context.Context) {
	if c.o.States == nil {
		return
	}
	c.mu.Lock()
	queue := c.stateQueue
	c.stateQueue = nil
	c.mu.Unlock()
	for i, s := range queue {
		if err := c.o.States.Put(ctx, s); err != nil {
			logger.ConsumerLog.Warnf("ML model lifecycle: keep the state of %s: %v (retried)", s.SHA256[:12], err)
			c.mu.Lock()
			c.stateQueue = append(queue[i:], c.stateQueue...)
			c.mu.Unlock()
			return
		}
	}
	all, err := c.o.States.All(ctx)
	if err != nil {
		logger.ConsumerLog.Debugf("ML model lifecycle: read the states: %v", err)
		return
	}
	sort.Slice(all, func(i, j int) bool { return all[i].At.Before(all[j].At) })
	for _, s := range all {
		switch {
		case s.State == store.ModelRevoked && s.By != actorAnLF:
			c.revokeByOperator(s)
		case s.State == store.ModelReinstateApproved:
			c.reinstate(ctx, s)
		case s.State == store.ModelShadowRequested:
			c.shadowCandidate(ctx, s)
		}
	}
}

func (c *Client) revokeByOperator(s store.ModelState) {
	c.mu.Lock()
	if _, done := c.tomb[s.SHA256]; done {
		c.mu.Unlock()
		return
	}
	c.tomb[s.SHA256] = "revoked by " + s.By
	delete(c.held, s.SHA256)
	dropped := ""
	for k, sha := range c.shas {
		if sha == s.SHA256 {
			if m := c.models[k]; m != nil {
				dropped = m.ID()
			}
			c.forget(k)
		}
	}
	c.mu.Unlock()
	logger.ConsumerLog.Warnf("ML model lifecycle: artefact %s of %s revoked by %s%s", s.SHA256[:12], s.Key, s.By,
		map[bool]string{true: " (" + dropped + " withdrawn, the baseline answers)", false: ""}[dropped != ""])
	if c.o.Recorder != nil {
		c.o.Recorder.ObserveMLModel("revoked")
	}
}

// reinstate makes an approved, suspended artefact ACTIVE when its fresh shadow evidence allows
// it, it is available, its lease (if any) has not ended and no newer model is active for the key.
func (c *Client) reinstate(ctx context.Context, s store.ModelState) {
	c.mu.Lock()
	h := c.held[s.SHA256]
	if h == nil || h.candidate || s.At.Before(h.since) || !s.At.After(h.refused) { // older than this suspension, or refused
		c.mu.Unlock()
		return
	}
	now := c.o.Clock.Now()
	note := func(format string, a ...any) {
		if now.Sub(h.lastNote) >= reinstateLogEvery {
			h.lastNote = now
			logger.ConsumerLog.Infof("ML model lifecycle: reinstatement of %s (%s) approved by %s: "+format,
				append([]any{h.modelID, s.SHA256[:12], s.By}, a...)...)
		}
	}
	switch {
	case h.model == nil:
		note("waiting for the MTLF to offer the artefact again")
		c.mu.Unlock()
		return
	case !h.valid.IsZero() && !now.Before(h.valid):
		note("its validity period ended %s: waiting for a renewal", h.valid.UTC().Format(time.RFC3339))
		c.mu.Unlock()
		return
	case c.models[h.key] != nil && c.uids[h.key] > h.uid:
		h.lastNote = time.Time{}
		note("a newer model (modelUniqueId %d) is active for %s: refused (approve again to retry)", c.uids[h.key], h.key)
		h.refused = s.At
		c.mu.Unlock()
		return
	}
	key, id, since := h.key, h.modelID, h.since
	c.mu.Unlock()
	ok, why := true, "no evidence rule configured"
	if c.o.Reinstatable != nil {
		ok, why = c.o.Reinstatable(key, id, since)
	}
	c.mu.Lock()
	h = c.held[s.SHA256]
	if h == nil || !ok {
		if h != nil {
			note("fresh shadow evidence since %s does not allow it yet: %s", since.UTC().Format(time.RFC3339), why)
		}
		c.mu.Unlock()
		return
	}
	delete(c.held, s.SHA256)
	c.gen++
	c.models[key], c.uids[key], c.gens[key], c.shas[key], c.valid[key] = h.model, h.uid, c.gen, s.SHA256, h.valid
	c.since[key] = now
	c.hwm[key] = max(c.hwm[key], h.uid)
	c.changed()
	c.queueState(store.ModelState{
		SHA256: s.SHA256, Key: key, ModelID: id, State: store.ModelReinstated,
		Reason: "approved by " + s.By + "; " + why, At: now, By: actorAnLF,
	}) // this AnLF's decision
	c.mu.Unlock()
	logger.ConsumerLog.Infof("ML model lifecycle: %s (%s) reinstated (approved by %s; %s)", id, key, s.By, why)
	if c.o.Recorder != nil {
		c.o.Recorder.ObserveMLModel(resultReinstated)
	}
	_ = ctx
}

// shadowCandidate fetches a requested candidate by its SHA-256 from the configured MTLF and
// evaluates it in shadow.
func (c *Client) shadowCandidate(ctx context.Context, s store.ModelState) {
	c.mu.RLock()
	_, isHeld := c.held[s.SHA256]
	_, dead := c.tomb[s.SHA256]
	active := false
	for _, sha := range c.shas {
		active = active || sha == s.SHA256
	}
	c.mu.RUnlock()
	if isHeld || dead || active {
		return
	}
	u := strings.TrimRight(c.o.APIRoot, "/") + "/models/" + s.SHA256 + ".json"
	resp, err := c.o.HTTP.Do(ctx, client.Request{Peer: peer, Operation: "MLModelFetch", Method: http.MethodGet, URL: u})
	if err == nil {
		err = resp.Err(peer, "MLModelFetch")
	}
	var m forecast.Model
	if err == nil {
		sum := sha256.Sum256(resp.Body)
		if got := hex.EncodeToString(sum[:]); got != s.SHA256 {
			err = fmt.Errorf("artefact digest %s", got)
		} else if pm, perr := forecast.ParseModel(resp.Body); perr != nil {
			err = perr
		} else if pm.Key() != s.Key {
			err = fmt.Errorf("artefact key %s, the request named %s", pm.Key(), s.Key)
		} else {
			m = pm
		}
	}
	if err != nil {
		logger.ConsumerLog.Warnf("ML model lifecycle: shadow candidate %s of %s: %v", s.SHA256[:12], s.Key, err)
		return
	}
	c.mu.Lock()
	if _, ok := c.held[s.SHA256]; !ok {
		c.held[s.SHA256] = &held{
			key: s.Key, modelID: m.ID(), model: m, since: c.o.Clock.Now(), candidate: true,
			reason: "shadow requested by " + s.By,
		}
	}
	c.mu.Unlock()
	logger.ConsumerLog.Infof("ML model lifecycle: %s (%s) evaluated in shadow (requested by %s)", m.ID(), s.Key, s.By)
}
