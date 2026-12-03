// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// A test double of AMF and SMF Event Exposure producers. It is not evidence of TossiCore
// behaviour: its core-like answers copy what the TossiCore AMF v3.3.2 and SMF v4.3.3 sources
// do (amf producer/event_exposure.go,
// eventexposure/api_individual_subscription_document.go; smf eventexposure/routers.go),
// its "spec" answers follow TS 29.518 / TS 29.508.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

type peerMode int

const (
	modeTossiCore peerMode = iota
	modeSpec
)

type recorded struct {
	Method, Path, ContentType string
	Body                      []byte
}

// Literals shared by the producer double and the manager tests.
const (
	evRegistration   = "REGISTRATION_STATE_REPORT"
	causeSubNotFound = "SUBSCRIPTION_NOT_FOUND"
	keyCause         = "cause"
	keyStatus        = "status"
)

type fakeProducer struct {
	t    *testing.T
	srv  *httptest.Server
	mode peerMode
	// smfFeatures is the SMF's supportedFeatures in spec mode ("" = attribute absent).
	smfFeatures string
	// reports are returned as the AMF's immediate reportList when non-empty.
	reports []gen.AmfEventReport
	// smfImmediate is returned as the eventNotifs of the SMF's 201 when non-empty (ImmeRep).
	smfImmediate []gen.NsmfEventNotification
	// grant, when set, is the AMF's options.expiry in its answers instead of the requested one.
	grant *time.Time
	// brokenCreated makes the AMF answer 201 with a Location and a body that does not decode.
	brokenCreated bool
	// hangDelete, when set, holds every DELETE until it is closed.
	hangDelete chan struct{}
	// moveOnPatch makes the AMF answer a PATCH with 308 to the same resource under /moved.
	moveOnPatch bool
	// staleRenewal makes the AMF answer a PATCH with the expiry the subscription was created
	// with, as the TossiCore AMF v3.3.2 does.
	staleRenewal bool
	created      map[string]time.Time // expiry at creation, by subscription ID
	// slowCreate delays the answer to the next AMF POST, after the subscription is created.
	slowCreate time.Duration
	// smfSubs are the SMF's subscriptions as answered, by ID (spec mode), for GET.
	smfSubs map[string]gen.NsmfEventExposure

	mu       sync.Mutex
	next     int
	subs     map[string]bool
	failNext []int // statuses for the next requests, before normal handling
	requests []recorded
}

func newFakeProducer(t *testing.T, mode peerMode) *fakeProducer {
	t.Helper()
	f := &fakeProducer{t: t, mode: mode, subs: map[string]bool{}, smfSubs: map[string]gen.NsmfEventExposure{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeProducer) URL() string { return f.srv.URL }

func (f *fakeProducer) fail(statuses ...int) {
	f.mu.Lock()
	f.failNext = append(f.failNext, statuses...)
	f.mu.Unlock()
}

func (f *fakeProducer) log() []recorded {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recorded(nil), f.requests...)
}

func (f *fakeProducer) count(method, prefix string) int {
	n := 0
	for _, r := range f.log() {
		if r.Method == method && strings.HasPrefix(r.Path, prefix) {
			n++
		}
	}
	return n
}

func (f *fakeProducer) live() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.subs)
}

func (f *fakeProducer) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		f.t.Errorf("fake producer: encode answer: %v", err)
	}
}

func (f *fakeProducer) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodDelete && f.hangDelete != nil {
		select {
		case <-f.hangDelete:
		case <-r.Context().Done():
			return
		}
	}
	if strings.HasPrefix(r.URL.Path, "/moved/") {
		// The resource after a 308: routed like the original, marked for the AMF handler.
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/moved")
		r.Header.Set(movedHeader, "1")
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		f.t.Errorf("fake producer: read request: %v", err)
	}
	f.mu.Lock()
	f.requests = append(f.requests, recorded{r.Method, r.URL.Path, r.Header.Get("Content-Type"), body})
	var fail int
	if len(f.failNext) > 0 {
		fail, f.failNext = f.failNext[0], f.failNext[1:]
	}
	f.mu.Unlock()
	if fail != 0 {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(fail)
		_, _ = fmt.Fprintf(w, `{keyStatus:%d,keyCause:"INJECTED"}`, fail)
		return
	}
	switch {
	case strings.HasPrefix(r.URL.Path, "/namf-evts/v1/subscriptions"):
		f.amf(w, r, body)
	case strings.HasPrefix(r.URL.Path, "/nsmf-event-exposure/v1/subscriptions"):
		f.smf(w, r, body)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeProducer) newID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	id := fmt.Sprint(f.next)
	f.subs[id] = true
	return id
}

func (f *fakeProducer) known(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.subs[id]
}

func (f *fakeProducer) drop(id string) {
	f.mu.Lock()
	delete(f.subs, id)
	f.mu.Unlock()
}

const (
	collAMF = "/namf-evts/v1/subscriptions"
	// movedHeader marks, inside the double, a request that reached the /moved resource.
	movedHeader = "X-Fake-Moved"
)

func (f *fakeProducer) amf(w http.ResponseWriter, r *http.Request, body []byte) {
	id := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, collAMF), "/")
	switch {
	case r.Method == http.MethodPost && id == "":
		var req gen.AmfCreateEventSubscription
		if json.Unmarshal(body, &req) != nil {
			f.writeJSON(w, http.StatusBadRequest, map[string]any{keyStatus: 400, keyCause: "INVALID_MSG_FORMAT"})
			return
		}
		sid := f.newID()
		if f.brokenCreated {
			w.Header().Set("Location", f.URL()+collAMF+"/"+sid)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			if _, err := io.WriteString(w, `{"subscription":`); err != nil {
				f.t.Errorf("fake AMF: write answer: %v", err)
			}
			return
		}
		if f.grant != nil {
			req.Subscription.Options.Expiry = f.grant
		}
		if req.Subscription.Options != nil && req.Subscription.Options.Expiry != nil {
			f.mu.Lock()
			if f.created == nil {
				f.created = map[string]time.Time{}
			}
			f.created[sid] = *req.Subscription.Options.Expiry
			f.mu.Unlock()
		}
		f.mu.Lock()
		slow := f.slowCreate
		f.slowCreate = 0
		f.mu.Unlock()
		if slow > 0 {
			time.Sleep(slow)
		}
		created := gen.AmfCreatedEventSubscription{Subscription: req.Subscription, SubscriptionId: sid}
		if len(f.reports) > 0 {
			reports := f.reports
			created.ReportList = &reports
		}
		if f.mode == modeSpec {
			uri := f.URL() + collAMF + "/" + sid
			created.SubscriptionId = uri
			w.Header().Set("Location", uri)
		}
		f.writeJSON(w, http.StatusCreated, created)
	case r.Method == http.MethodPatch && id != "" && f.moveOnPatch && r.Header.Get(movedHeader) == "":
		w.Header().Set("Location", f.URL()+"/moved"+collAMF+"/"+id)
		w.WriteHeader(http.StatusPermanentRedirect)
	case r.Method == http.MethodPatch && id != "":
		if !f.known(id) {
			f.writeJSON(w, http.StatusNotFound, map[string]any{keyStatus: 404, keyCause: causeSubNotFound})
			return
		}
		var items []gen.AmfUpdateEventOptionItem
		if err := json.Unmarshal(body, &items); err != nil {
			f.t.Errorf("fake AMF: update body %s: %v", body, err)
		}
		var expiry gen.DateTime
		f.mu.Lock()
		created, stale := f.created[id]
		f.mu.Unlock()
		if f.staleRenewal && stale {
			expiry = created
		} else if f.grant != nil {
			expiry = *f.grant
		} else if len(items) == 1 {
			if s, ok := items[0].Value.(string); ok {
				if err := expiry.UnmarshalText([]byte(s)); err != nil {
					f.t.Errorf("fake AMF: expiry %q: %v", s, err)
				}
			}
		}
		f.writeJSON(w, http.StatusOK, gen.AmfUpdatedEventSubscription{Subscription: gen.AmfEventSubscription{
			Options: &gen.AmfEventMode{Trigger: gen.AmfEventTriggerCONTINUOUS, Expiry: &expiry},
		}})
	case r.Method == http.MethodDelete && id != "":
		if !f.known(id) {
			f.writeJSON(w, http.StatusNotFound, map[string]any{keyStatus: 404, keyCause: causeSubNotFound})
			return
		}
		f.drop(id)
		if f.mode == modeTossiCore {
			f.writeJSON(w, http.StatusOK, map[string]any{}) // TossiCore: 200 {}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

const collSMF = "/nsmf-event-exposure/v1/subscriptions"

func (f *fakeProducer) smf(w http.ResponseWriter, r *http.Request, body []byte) {
	if f.mode == modeTossiCore {
		// TossiCore SMF: every operation 501, ProblemDetails as application/json.
		f.writeJSON(w, http.StatusNotImplemented, map[string]any{
			"title": "Not implemented", keyStatus: 501, "detail": "This API route is not implemented", keyCause: "NOT_IMPLEMENTED",
		})
		return
	}
	id := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, collSMF), "/")
	switch {
	case r.Method == http.MethodPost && id == "":
		var req gen.NsmfEventExposure
		if json.Unmarshal(body, &req) != nil {
			f.writeJSON(w, http.StatusBadRequest, map[string]any{keyStatus: 400, keyCause: "INVALID_MSG_FORMAT"})
			return
		}
		sid := f.seedSMF(req)
		w.Header().Set("Location", f.URL()+collSMF+"/"+sid)
		created := f.smfSub(sid)
		if len(f.smfImmediate) > 0 {
			created.EventNotifs = &f.smfImmediate
		}
		f.writeJSON(w, http.StatusCreated, created)
	case r.Method == http.MethodGet && id != "":
		if !f.known(id) {
			f.writeJSON(w, http.StatusNotFound, map[string]any{keyStatus: 404, keyCause: causeSubNotFound})
			return
		}
		f.writeJSON(w, http.StatusOK, f.smfSub(id))
	case r.Method == http.MethodPut && id != "":
		if !f.known(id) {
			f.writeJSON(w, http.StatusNotFound, map[string]any{keyStatus: 404, keyCause: causeSubNotFound})
			return
		}
		var req gen.NsmfEventExposure
		if err := json.Unmarshal(body, &req); err != nil {
			f.t.Errorf("fake SMF: replace body %s: %v", body, err)
		}
		f.mu.Lock()
		f.smfSubs[id] = req
		f.mu.Unlock()
		f.writeJSON(w, http.StatusOK, req)
	case r.Method == http.MethodDelete && id != "":
		if !f.known(id) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f.drop(id)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// seedSMF creates an SMF subscription as the SMF answers it (spec mode) and returns its ID.
func (f *fakeProducer) seedSMF(req gen.NsmfEventExposure) string {
	sid := f.newID()
	req.SubId = &sid
	req.SupportedFeatures = nil
	if f.smfFeatures != "" {
		sf := f.smfFeatures
		req.SupportedFeatures = &sf
	}
	f.mu.Lock()
	f.smfSubs[sid] = req
	f.mu.Unlock()
	return sid
}

func (f *fakeProducer) smfSub(id string) gen.NsmfEventExposure {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.smfSubs[id]
}
