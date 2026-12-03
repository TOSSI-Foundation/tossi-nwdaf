// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Logic tests of restart recovery, the store rules of the state machine and the state
// transitions not covered in manager_test.go. Like those, they run against the fakeProducer
// double and are not evidence of TossiCore behaviour.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Correlation IDs of the records a "previous run" left.
const (
	corrOld  = "old"
	corrGone = "gone"
)

// smfEvents are the SMF events start() configures.
var smfEvents = []gen.SmfEvent{gen.SmfEventPDUSESEST, gen.SmfEventPDUSESREL, gen.SmfEventUEIPCH, gen.SmfEventUPFINFO}

// fault is one injected store failure; apply makes the call take effect before it fails (an
// unknown outcome that landed).
type fault struct {
	err   error
	apply bool
}

// faultSubs injects failures into the subscriptions of a store, per operation.
type faultSubs struct {
	store.Subscriptions
	mu     sync.Mutex
	faults map[string][]fault
	calls  map[string]int
}

type faultStore struct {
	store.Store
	subs *faultSubs
}

func (f faultStore) Subscriptions() store.Subscriptions { return f.subs }

func withFaults(o *Options) *faultSubs {
	f := &faultSubs{Subscriptions: o.Store.Subscriptions(), faults: map[string][]fault{}, calls: map[string]int{}}
	o.Store = faultStore{o.Store, f}
	return f
}

func (f *faultSubs) inject(op string, faults ...fault) {
	f.mu.Lock()
	f.faults[op] = append(f.faults[op], faults...)
	f.mu.Unlock()
}

func (f *faultSubs) next(op string) (fault, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[op]++
	if len(f.faults[op]) == 0 {
		return fault{}, false
	}
	ft := f.faults[op][0]
	f.faults[op] = f.faults[op][1:]
	return ft, true
}

func (f *faultSubs) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[op]
}

func (f *faultSubs) Create(ctx context.Context, s store.Subscription) (store.Subscription, error) {
	if ft, ok := f.next("create"); ok {
		if ft.apply {
			if _, err := f.Subscriptions.Create(ctx, s); err != nil {
				return store.Subscription{}, err
			}
		}
		return store.Subscription{}, ft.err
	}
	return f.Subscriptions.Create(ctx, s)
}

func (f *faultSubs) Update(ctx context.Context, next store.Subscription, tx string) (store.Subscription, error) {
	if ft, ok := f.next("update"); ok {
		if ft.apply {
			if _, err := f.Subscriptions.Update(ctx, next, tx); err != nil {
				return store.Subscription{}, err
			}
		}
		return store.Subscription{}, ft.err
	}
	return f.Subscriptions.Update(ctx, next, tx)
}

func (f *faultSubs) Delete(ctx context.Context, corrID string, rev int64) error {
	if ft, ok := f.next("delete"); ok {
		if ft.apply {
			if err := f.Subscriptions.Delete(ctx, corrID, rev); err != nil {
				return err
			}
		}
		return ft.err
	}
	return f.Subscriptions.Delete(ctx, corrID, rev)
}

func (f *faultSubs) Get(ctx context.Context, corrID string) (store.Subscription, error) {
	if ft, ok := f.next("get"); ok {
		return store.Subscription{}, ft.err
	}
	return f.Subscriptions.Get(ctx, corrID)
}

func (f *faultSubs) List(ctx context.Context, states ...store.State) ([]store.Subscription, error) {
	if ft, ok := f.next("list"); ok {
		return nil, ft.err
	}
	return f.Subscriptions.List(ctx, states...)
}

var errDown = errors.New("injected: " + store.ErrUnavailable.Error())

func unavailable() fault { return fault{err: errors.Join(store.ErrUnavailable, errDown)} }

// seed stores a record of a previous run.
func (h *harness) seed(s store.Subscription) {
	h.t.Helper()
	s.Key = store.SubscriptionKey(s.Kind, s.ProducerNfInstanceID, "")
	s.ProducerNfType = consumer.PeerAMF
	if s.Kind == store.KindSMFEventExposure {
		s.ProducerNfType = consumer.PeerSMF
	}
	if s.CreatedAt.IsZero() {
		s.CreatedAt = t0.Add(-time.Hour)
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = s.CreatedAt
	}
	s.SchemaVersion = store.SchemaVersion
	if _, err := h.st.Subscriptions().Create(context.Background(), s); err != nil {
		h.t.Fatal(err)
	}
}

// seedSMF creates, at the SMF double and in the store, an ACTIVE subscription of a previous run
// as this NWDAF requests it (callback root, events, any UE), changed by edit.
func (h *harness) seedSMF(corrID string, expiry time.Time, edit func(*gen.NsmfEventExposure)) string {
	req := consumer.SmfSubscriptionRequest(consumer.SmfSubscriptionParams{
		Events: smfEvents, AnyUE: true, Expiry: expiry, NotifyURI: callbackRoot + "/smf-events/" + corrID,
		NotifID: corrID, NfID: nwdafID,
	})
	if edit != nil {
		edit(&req)
	}
	uri := h.smf.URL() + collSMF + "/" + h.smf.seedSMF(req)
	h.seed(store.Subscription{
		CorrID: corrID, Kind: store.KindSMFEventExposure, ProducerNfInstanceID: smfID, ProducerAPIRoot: h.smf.URL(),
		State: store.StateActive, ResourceURI: uri, Expiry: expiry,
	})
	return uri
}

func (h *harness) stored(corrID string) (store.Subscription, bool) {
	h.t.Helper()
	s, err := h.st.Subscriptions().Get(context.Background(), corrID)
	if errors.Is(err, store.ErrNotFound) {
		return s, false
	}
	if err != nil {
		h.t.Fatal(err)
	}
	return s, true
}

// requests counts the requests a producer double received, by method.
func requests(f *fakeProducer) map[string]int {
	out := map[string]int{}
	for _, r := range f.log() {
		out[r.Method]++
	}
	return out
}

// TestRestartKeepsSMFSubscription: an ACTIVE SMF subscription that the SMF still
// holds as requested (GET 200) is kept under its correlation ID: no DELETE, no POST, and the
// record is ACTIVE with the SMF's expiry. Its renewal then follows as usual.
func TestRestartKeepsSMFSubscription(t *testing.T) {
	expiry := t0.Add(2 * time.Hour)
	var uri string
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
		uri = h.seedSMF(corrOld, expiry, nil)
	}})
	h.eventually("kept", func() bool {
		s := h.sub(store.KindSMFEventExposure)
		return s.CorrID == corrOld && s.State == store.StateActive
	})
	s := h.sub(store.KindSMFEventExposure)
	if got := requests(h.smf); got[http.MethodGet] != 1 || got[http.MethodPost] != 0 || got[http.MethodDelete] != 0 {
		t.Errorf("requests %v, want one GET only", got)
	}
	if s.ResourceURI != uri || !s.Expiry.Equal(expiry) || h.smf.live() != 1 {
		t.Errorf("kept %+v, %d live at the SMF", s, h.smf.live())
	}
	if rec, ok := h.stored(corrOld); !ok || rec.State != store.StateActive || rec.Rev != s.Rev || rec.Rev < 2 {
		t.Errorf("record %+v (%t), entry revision %d", rec, ok, s.Rev)
	}
	// The kept subscription is renewed like any other: 10 % of its lifetime (taken from the
	// record's last update, an hour before t0) before expiry, at least a minute.
	for i := 0; i < 101; i++ {
		h.advance(time.Minute)
	}
	h.advance(time.Minute)
	h.eventually("renewed", func() bool { return h.smf.count(http.MethodPut, collSMF) == 1 })
	if h.smf.count(http.MethodPost, collSMF) != 0 {
		t.Error("a kept subscription was created again")
	}
}

// TestRestartKeptBeforeDiscovery: with AwaitDiscovery, a subscription kept
// at restart while the first discovery has not answered is not given up: no GONE, and when
// discovery then lists the SMF, no DELETE and no POST. Once SMF discovery has answered without
// it, the next pass makes it GONE.
func TestRestartKeptBeforeDiscovery(t *testing.T) {
	h := start(t, setup{
		smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) { o.AwaitDiscovery = true },
		before: func(h *harness) {
			h.seedSMF(corrOld, t0.Add(2*time.Hour), nil)
			h.inv.Remove(smfID) // the first discovery has not answered
		},
	})
	h.eventually("kept", func() bool {
		s := h.sub(store.KindSMFEventExposure)
		return s.CorrID == corrOld && s.State == store.StateActive
	})
	h.advance(time.Minute)
	h.advance(time.Minute)
	if s := h.sub(store.KindSMFEventExposure); s.CorrID != corrOld || s.State != store.StateActive {
		t.Fatalf("before discovery answered: %+v", s)
	}
	h.inv.Reconcile(consumer.PeerSMF, []nfctx.Producer{{NfInstanceID: smfID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery}})
	h.advance(time.Minute)
	if got := requests(h.smf); got[http.MethodGet] != 1 || got[http.MethodPost] != 0 || got[http.MethodDelete] != 0 || h.smf.live() != 1 {
		t.Errorf("requests %v, %d live; want one GET only", got, h.smf.live())
	}
	if s := h.sub(store.KindSMFEventExposure); s.CorrID != corrOld || s.State != store.StateActive {
		t.Errorf("after discovery: %+v", s)
	}
	for range nfctx.MissedReconcilesForGone {
		h.inv.Reconcile(consumer.PeerSMF, nil)
	}
	h.advance(time.Minute)
	h.eventually("GONE once discovery answered without the SMF", func() bool {
		return h.sub(store.KindSMFEventExposure).State == store.StateGone
	})
}

// TestRestartKeepsRenewingSMFSubscription: a record left in RENEWING (the PUT's outcome
// unknown to the previous run) is read back the same way and takes the SMF's expiry.
func TestRestartKeepsRenewingSMFSubscription(t *testing.T) {
	later := t0.Add(5 * time.Hour)
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
		uri := h.seedSMF(corrOld, later, nil) // the SMF applied the renewal
		if err := h.st.Subscriptions().Delete(context.Background(), corrOld, 1); err != nil {
			h.t.Fatal(err)
		}
		h.seed(store.Subscription{
			CorrID: corrOld, Kind: store.KindSMFEventExposure, ProducerNfInstanceID: smfID, ProducerAPIRoot: h.smf.URL(),
			State: store.StateRenewing, ResourceURI: uri, Expiry: t0.Add(time.Hour),
		})
	}})
	h.eventually("kept", func() bool {
		s := h.sub(store.KindSMFEventExposure)
		return s.CorrID == corrOld && s.State == store.StateActive
	})
	if s := h.sub(store.KindSMFEventExposure); !s.Expiry.Equal(later) || h.smf.count(http.MethodPost, collSMF) != 0 {
		t.Errorf("kept %+v; %d POSTs", s, h.smf.count(http.MethodPost, collSMF))
	}
}

// TestRestartSMFNotKept: a subscription the SMF no longer holds, or holds differently from
// what this NWDAF would request now, is deleted (best effort) and replaced by exactly one new
// subscription with a new correlation ID; the old record is removed.
func TestRestartSMFNotKept(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expiry  time.Duration
		edit    func(*gen.NsmfEventExposure)
		lose    bool // the SMF lost it (restart): GET 404
		deletes int
	}{
		{name: "lost by the SMF", expiry: time.Hour, lose: true, deletes: 1},
		{name: "expired", expiry: -time.Minute, deletes: 1},
		{name: "other events", expiry: time.Hour, deletes: 1, edit: func(r *gen.NsmfEventExposure) { r.EventSubs = r.EventSubs[:1] }},
		{name: "other callback root", expiry: time.Hour, deletes: 1, edit: func(r *gen.NsmfEventExposure) {
			r.NotifUri = "http://10.0.0.9:29520/nnwdaf-callback/v1/smf-events/old"
		}},
		{name: "not any UE", expiry: time.Hour, deletes: 1, edit: func(r *gen.NsmfEventExposure) {
			supi := "imsi-001010000000001"
			r.AnyUeInd, r.Supi = nil, &supi
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
				uri := h.seedSMF(corrOld, t0.Add(tc.expiry), tc.edit)
				if tc.lose {
					h.smf.drop(uri[len(uri)-1:])
				}
			}})
			h.eventually("replaced", func() bool {
				s := h.sub(store.KindSMFEventExposure)
				return s.State == store.StateActive && s.CorrID != corrOld
			})
			got := requests(h.smf)
			if got[http.MethodGet] != 1 || got[http.MethodDelete] != tc.deletes || got[http.MethodPost] != 1 || h.smf.live() != 1 {
				t.Errorf("requests %v, %d live; want GET, %d DELETE, one POST, one live", got, h.smf.live(), tc.deletes)
			}
			if _, ok := h.stored(corrOld); ok {
				t.Error("the old record is still stored")
			}
			corr := corrOld
			if pd := h.m.SmfNotification(context.Background(), corr, []byte(`{}`), gen.NsmfEventExposureNotification{
				NotifId: corr, EventNotifs: []gen.NsmfEventNotification{{Event: gen.SmfEventPDUSESEST, TimeStamp: t0}},
			}); pd == nil || *pd.Status != http.StatusNotFound {
				t.Errorf("notification for the old correlation ID: %+v, want 404", pd)
			}
		})
	}
}

// TestRestartSMFUnavailable: an SMF that does not answer the GET and the DELETE cannot be told
// whether it holds the old subscription: it is replaced all the same, and the old one, if the
// SMF still has it, is an orphan whose notifications are answered 404 SUBSCRIPTION_NOT_FOUND
// (the SMF then ends it). Best effort; no further DELETE is sent.
func TestRestartSMFUnavailable(t *testing.T) {
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
		h.seedSMF(corrOld, t0.Add(time.Hour), nil)
		h.smf.fail(http.StatusServiceUnavailable, http.StatusServiceUnavailable)
	}})
	h.eventually("replaced", func() bool {
		s := h.sub(store.KindSMFEventExposure)
		return s.State == store.StateActive && s.CorrID != corrOld
	})
	got := requests(h.smf)
	if got[http.MethodGet] != 1 || got[http.MethodDelete] != 1 || got[http.MethodPost] != 1 || h.smf.live() != 2 {
		t.Errorf("requests %v, %d live; want GET, DELETE (both 503), POST, and the orphan left", got, h.smf.live())
	}
	if _, ok := h.stored(corrOld); ok {
		t.Error("the old record is still stored")
	}
	corr := corrOld
	pd := h.m.SmfNotification(context.Background(), corr, []byte(`{}`), gen.NsmfEventExposureNotification{
		NotifId: corr, EventNotifs: []gen.NsmfEventNotification{{Event: gen.SmfEventPDUSESEST, TimeStamp: t0}},
	})
	if pd == nil || *pd.Status != http.StatusNotFound || *pd.Cause != causeSubNotFound {
		t.Errorf("orphan notification answered %+v, want 404 %s", pd, causeSubNotFound)
	}
}

// TestRestartSMFNotImplemented: against the TossiCore SMF v4.3.3 (501 to everything) the GET does
// not keep anything; the record is replaced and the new subscription is UNSUPPORTED.
func TestRestartSMFNotImplemented(t *testing.T) {
	h := start(t, setup{smfMode: modeTossiCore, smfEnabled: true, before: func(h *harness) {
		h.seed(store.Subscription{
			CorrID: corrOld, Kind: store.KindSMFEventExposure, ProducerNfInstanceID: smfID, ProducerAPIRoot: h.smf.URL(),
			State: store.StateActive, ResourceURI: h.smf.URL() + collSMF + "/1", Expiry: t0.Add(time.Hour),
		})
	}})
	h.eventually("UNSUPPORTED", func() bool { return h.state(store.KindSMFEventExposure) == store.StateUnsupported })
	if got := requests(h.smf); got[http.MethodGet] != 1 || got[http.MethodPost] != 1 {
		t.Errorf("requests %v", got)
	}
	if _, ok := h.stored(corrOld); ok {
		t.Error("the old record is still stored")
	}
}

// TestRestartSMFDisabled: with dataCollection.smf disabled the old subscription is deleted, not
// read back or kept.
func TestRestartSMFDisabled(t *testing.T) {
	h := start(t, setup{smfMode: modeSpec, amfMode: modeSpec, amfEnabled: true, before: func(h *harness) {
		h.seedSMF(corrOld, t0.Add(time.Hour), nil)
	}})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	h.eventually("SMF record removed", func() bool { _, ok := h.stored(corrOld); return !ok })
	if got := requests(h.smf); got[http.MethodGet] != 0 || got[http.MethodDelete] != 1 || h.smf.live() != 0 {
		t.Errorf("requests %v, %d live", got, h.smf.live())
	}
}

// TestRestartPendingRecords: PENDING (and every other state) without a resource
// URI: the record is deleted, nothing is sent for it, and one new subscription is created. For
// REJECTED this is also how a configuration change takes effect (there is no reload).
func TestRestartPendingRecords(t *testing.T) {
	for _, state := range []store.State{store.StatePending, store.StateRetryWait, store.StateUnsupported, store.StateRejected} {
		t.Run(string(state), func(t *testing.T) {
			h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) {
				h.seed(store.Subscription{
					CorrID: corrOld, Kind: store.KindAMFEventExposure, ProducerNfInstanceID: amfID, ProducerAPIRoot: h.amf.URL(),
					State: state, NextAttemptAt: t0.Add(time.Hour), FailureCount: 3, LastError: "earlier",
				})
			}})
			h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
			if got := requests(h.amf); got[http.MethodDelete] != 0 || got[http.MethodPost] != 1 {
				t.Errorf("requests %v", got)
			}
			if _, ok := h.stored(corrOld); ok {
				t.Error("the old record is still stored")
			}
		})
	}
}

// TestRestartGoneRetained: a GONE record stays for 24 h after it became GONE, also
// across a restart, and is never DELETEd at the producer.
func TestRestartGoneRetained(t *testing.T) {
	goneAt := t0.Add(-time.Hour)
	h := start(t, setup{amfMode: modeSpec, smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
		h.seed(store.Subscription{
			CorrID: corrGone, Kind: store.KindAMFEventExposure, ProducerNfInstanceID: "a2000000-0000-4000-8000-0000000000a2",
			ProducerAPIRoot: h.amf.URL(), State: store.StateGone, ResourceURI: h.amf.URL() + collAMF + "/7", UpdatedAt: goneAt,
		})
	}})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	if s := h.sub(store.KindAMFEventExposure); s.CorrID != corrGone || s.State != store.StateGone {
		t.Fatalf("GONE record not kept: %+v", s)
	}
	if _, ok := h.stored(corrGone); !ok {
		t.Fatal("GONE record removed at restart")
	}
	_, _ = h.clk.WaitForTimer(5 * time.Second)
	h.clk.Advance(23*time.Hour - time.Second) // 1 s before the 24 h
	h.m.Subscriptions()                       // the loop has run its pass
	if _, ok := h.stored(corrGone); !ok {
		t.Fatal("GONE record removed before its 24 h")
	}
	_, _ = h.clk.WaitForTimer(5 * time.Second)
	h.clk.Advance(2 * time.Second)
	h.eventually("GONE record removed after 24 h", func() bool { _, ok := h.stored(corrGone); return !ok })
	if n := h.amf.count(http.MethodDelete, collAMF); n != 0 {
		t.Errorf("%d DELETEs for a GONE subscription", n)
	}
}

// TestRestartGoneProducerBack: a GONE record whose producer is in the inventory again is
// replaced by a new subscription (the producer is back).
func TestRestartGoneProducerBack(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) {
		h.seed(store.Subscription{
			CorrID: corrGone, Kind: store.KindAMFEventExposure, ProducerNfInstanceID: amfID, ProducerAPIRoot: h.amf.URL(),
			State: store.StateGone, UpdatedAt: t0.Add(-time.Hour),
		})
	}})
	h.eventually("ACTIVE", func() bool { s := h.sub(store.KindAMFEventExposure); return s.State == store.StateActive })
	if _, ok := h.stored(corrGone); ok || h.amf.live() != 1 {
		t.Errorf("GONE record kept (%t) or %d live", ok, h.amf.live())
	}
}

// TestRestartOnePerProducer: a restart leaves exactly one active
// subscription per producer, and further passes send nothing more (idempotent
// reconciliation). The AMF one is replaced (no GET in Namf_EventExposure), the SMF one kept.
func TestRestartOnePerProducer(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, smfMode: modeSpec, amfEnabled: true, smfEnabled: true, before: func(h *harness) {
		id := h.amf.newID()
		h.seed(store.Subscription{
			CorrID: "old-amf", Kind: store.KindAMFEventExposure, ProducerNfInstanceID: amfID, ProducerAPIRoot: h.amf.URL(),
			State: store.StateActive, ResourceURI: h.amf.URL() + collAMF + "/" + id, Expiry: t0.Add(time.Hour),
		})
		h.seedSMF("old-smf", t0.Add(time.Hour), nil)
	}})
	h.eventually("both ACTIVE", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateActive
	})
	before := [2]map[string]int{requests(h.amf), requests(h.smf)}
	for i := 0; i < 5; i++ {
		h.advance(time.Minute)
	}
	h.m.Subscriptions() // the loop has finished the last pass
	if after := [2]map[string]int{requests(h.amf), requests(h.smf)}; !equalCounts(before[0], after[0]) || !equalCounts(before[1], after[1]) {
		t.Errorf("reconciliation sent more requests: %v → %v", before, after)
	}
	if h.amf.live() != 1 || h.smf.live() != 1 {
		t.Errorf("live: AMF %d, SMF %d, want one each", h.amf.live(), h.smf.live())
	}
	if before[0][http.MethodDelete] != 1 || before[0][http.MethodPost] != 1 || before[1][http.MethodPost] != 0 {
		t.Errorf("AMF %v, SMF %v", before[0], before[1])
	}
	recs, err := h.st.Subscriptions().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Errorf("%d records, want 2: %+v", len(recs), recs)
	}
}

func equalCounts(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// TestNotificationBeforeRecovery: until the previous run's records are recovered, a
// notification for a correlation ID the store holds is kept, not answered 404 (which would
// make the producer end a subscription that recovery keeps); an unknown one is still 404.
func TestNotificationBeforeRecovery(t *testing.T) {
	var early, unknown *gen.ProblemDetails
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
		h.seedSMF(corrOld, t0.Add(time.Hour), nil)
		corr, other := corrOld, "never"
		n := gen.NsmfEventExposureNotification{NotifId: corr, EventNotifs: []gen.NsmfEventNotification{{Event: gen.SmfEventPDUSESEST, TimeStamp: t0}}}
		early = h.m.SmfNotification(context.Background(), corr, []byte(`{"notifId":"old"}`), n)
		n.NotifId = other
		unknown = h.m.SmfNotification(context.Background(), other, []byte(`{"notifId":"never"}`), n)
	}})
	if early != nil {
		t.Errorf("notification before recovery answered %+v", early)
	}
	if unknown == nil || *unknown.Status != http.StatusNotFound {
		t.Errorf("unknown correlation ID answered %+v, want 404", unknown)
	}
	if n := h.accepted(store.KindSMFEventExposure); n != 1 {
		t.Errorf("%d notifications accepted for the kept subscription", n)
	}
	h.eventually("kept", func() bool { return h.sub(store.KindSMFEventExposure).CorrID == corrOld })
}

// TestNotificationBeforeStoreReady: before recovery, a notification whose correlation ID the
// store cannot look up (not connected yet) is answered 500 SYSTEM_FAILURE, not 404: a 404
// here would make the SMF end the subscription that recovery would have kept.
func TestNotificationBeforeStoreReady(t *testing.T) {
	var pd *gen.ProblemDetails
	start(t, setup{
		smfMode: modeSpec, smfEnabled: true,
		opts: func(o *Options) { withFaults(o).inject("get", unavailable()) },
		before: func(h *harness) {
			h.seedSMF(corrOld, t0.Add(time.Hour), nil)
			corr := corrOld
			pd = h.m.SmfNotification(context.Background(), corr, []byte(`{"notifId":"old"}`), gen.NsmfEventExposureNotification{
				NotifId: corr, EventNotifs: []gen.NsmfEventNotification{{Event: gen.SmfEventPDUSESEST, TimeStamp: t0}},
			})
		},
	})
	if pd == nil || *pd.Status != http.StatusInternalServerError || *pd.Cause != "SYSTEM_FAILURE" {
		t.Errorf("answered %+v, want 500 SYSTEM_FAILURE", pd)
	}
}

// TestRecoveryReadFailure: a failed read of the previous run's records is
// repeated, and the key such a record holds is adopted: the AMF one is deleted at the AMF and
// replaced, the SMF one kept; nothing is POSTed for the SMF, and no record is left behind.
func TestRecoveryReadFailure(t *testing.T) {
	var faults *faultSubs
	h := start(t, setup{
		amfMode: modeSpec, smfMode: modeSpec, amfEnabled: true, smfEnabled: true,
		opts: func(o *Options) {
			faults = withFaults(o)
			faults.inject("list", unavailable(), unavailable())
		},
		before: func(h *harness) {
			id := h.amf.newID()
			h.seed(store.Subscription{
				CorrID: "old-amf", Kind: store.KindAMFEventExposure, ProducerNfInstanceID: amfID, ProducerAPIRoot: h.amf.URL(),
				State: store.StateActive, ResourceURI: h.amf.URL() + collAMF + "/" + id, Expiry: t0.Add(time.Hour),
			})
			h.seedSMF("old-smf", t0.Add(time.Hour), nil)
		},
	})
	h.eventually("both ACTIVE", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateActive
	})
	if s := h.sub(store.KindSMFEventExposure); s.CorrID != "old-smf" || h.smf.count(http.MethodPost, collSMF) != 0 {
		t.Errorf("SMF subscription not adopted: %+v", s)
	}
	if h.amf.live() != 1 || h.amf.count(http.MethodDelete, collAMF) != 1 {
		t.Errorf("AMF: %d live, %d DELETEs", h.amf.live(), h.amf.count(http.MethodDelete, collAMF))
	}
	if _, ok := h.stored("old-amf"); ok {
		t.Error("old AMF record left")
	}
	// The read is repeated on later passes until it succeeds, and then finds nothing more to do.
	h.advance(time.Minute)
	h.advance(time.Minute)
	h.eventually("read repeated", func() bool { return h.m.recovered.Load() })
	if n := faults.count("list"); n != 3 {
		t.Errorf("%d reads, want 3", n)
	}
	if got := requests(h.amf); got[http.MethodPost] != 1 || got[http.MethodDelete] != 1 {
		t.Errorf("AMF requests after the read %v", got)
	}
}

// TestStoreCreateFailureNoPost: while the PENDING record cannot be
// stored no POST is sent and the subscription backs off (RETRY_WAIT); then it is stored first
// and created.
func TestStoreCreateFailureNoPost(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) {
		withFaults(o).inject("create", unavailable(), unavailable())
	}})
	h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
	if n := h.amf.count(http.MethodPost, collAMF); n != 0 {
		t.Fatalf("%d POSTs before the record was stored", n)
	}
	h.advance(10 * time.Second)
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	if rec, ok := h.stored(s.CorrID); !ok || rec.State != store.StateActive || rec.Rev != s.Rev {
		t.Errorf("record %+v (%t), entry %+v", rec, ok, s)
	}
	if n := h.amf.count(http.MethodPost, collAMF); n != 1 {
		t.Errorf("%d POSTs", n)
	}
}

// TestStoreCreateUnknownOutcome: a Create that landed but was reported as unknown is repeated
// with the same content before the POST, recognised (store.SameCreate), and the subscription
// goes on under the same correlation ID.
func TestStoreCreateUnknownOutcome(t *testing.T) {
	var faults *faultSubs
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) {
		faults = withFaults(o)
		faults.inject("create", fault{err: store.ErrUnknownOutcome, apply: true})
	}})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	if rec, ok := h.stored(s.CorrID); !ok || rec.State != store.StateActive || s.CorrID != firstCorrID || rec.Rev != s.Rev {
		t.Errorf("record %+v (%t), entry %+v", rec, ok, s)
	}
	if faults.count("create") != 2 || h.amf.count(http.MethodPost, collAMF) != 1 {
		t.Errorf("%d creates, %d POSTs; want 2 and 1", faults.count("create"), h.amf.count(http.MethodPost, collAMF))
	}
}

// TestStoreUpdateUnknownOutcome: an update whose outcome is unknown (here: it
// landed) is not repeated with an old revision; the stored revision is read back and the
// in-memory state written on a later pass.
func TestStoreUpdateUnknownOutcome(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) {
		withFaults(o).inject("update", fault{err: store.ErrUnknownOutcome, apply: true})
	}})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	// The ACTIVE update landed although reported unknown: the record is ACTIVE already, at a
	// revision the entry does not know yet.
	h.advance(time.Minute)
	h.eventually("written", func() bool {
		rec, ok := h.stored(s.CorrID)
		cur := h.sub(store.KindAMFEventExposure)
		return ok && rec.State == store.StateActive && rec.Rev == cur.Rev && rec.Rev == 3
	})
	// The next transition is stored too (no revision conflict).
	h.inv.Remove(amfID)
	h.eventually("GONE stored", func() bool { rec, ok := h.stored(s.CorrID); return ok && rec.State == store.StateGone })
}

// TestStoreUpdateFailureWrittenLater: an update that fails (store unavailable) is written on
// the next pass; nothing is lost in memory.
func TestStoreUpdateFailureWrittenLater(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) {
		withFaults(o).inject("update", unavailable())
	}})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	if rec, _ := h.stored(s.CorrID); rec.State != store.StatePending {
		t.Fatalf("record %s, want still PENDING after the failed update", rec.State)
	}
	h.advance(time.Minute)
	h.eventually("written", func() bool { rec, _ := h.stored(s.CorrID); return rec.State == store.StateActive })
}

// TestStoreDeleteRepeated: a record whose deletion failed is deleted on a later pass (here a
// GONE record at the end of its 24 h).
func TestStoreDeleteRepeated(t *testing.T) {
	var faults *faultSubs
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) { faults = withFaults(o) }})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	h.inv.Remove(amfID)
	h.eventually("GONE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateGone })
	faults.inject("delete", unavailable())
	_, _ = h.clk.WaitForTimer(5 * time.Second)
	h.clk.Advance(goneRetention)
	h.eventually("entry discarded", func() bool { return len(h.m.Subscriptions()) == 0 })
	if _, ok := h.stored(s.CorrID); !ok {
		t.Fatal("the injected delete failure did not leave the record")
	}
	h.advance(time.Minute)
	h.eventually("deleted on a later pass", func() bool { _, ok := h.stored(s.CorrID); return !ok })
}

// TestStoreDeleteFailedThenKeyTaken: a record left by a failed deletion that holds the key of
// the replacement is only removed from the store; its producer-side subscription, deleted
// already, gets no second DELETE.
func TestStoreDeleteFailedThenKeyTaken(t *testing.T) {
	var faults *faultSubs
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) { faults = withFaults(o) }})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	first := h.sub(store.KindAMFEventExposure)
	faults.inject("delete", unavailable())
	other := newFakeProducer(t, modeSpec)
	h.inv.Upsert(nfctx.Producer{NfInstanceID: amfID, NfType: consumer.PeerAMF, APIRoot: other.URL(), Source: nfctx.SourceNotification}, true)
	h.eventually("recreated", func() bool {
		s := h.sub(store.KindAMFEventExposure)
		return s.ProducerAPIRoot == other.URL() && s.State == store.StateActive
	})
	if _, ok := h.stored(first.CorrID); ok {
		t.Error("the old record still holds the key")
	}
	if n := h.amf.count(http.MethodDelete, collAMF); n != 1 {
		t.Errorf("%d DELETEs at the old producer, want 1", n)
	}
}

// TestTransitionsOnProducerChange: UNSUPPORTED and REJECTED leave on NF_PROFILE_CHANGED (back
// to PENDING, then the outcome of a new attempt); REJECTED is otherwise attempted again only
// after retry.unsupportedRetry; RETRY_WAIT becomes GONE when the producer leaves.
func TestTransitionsOnProducerChange(t *testing.T) {
	t.Run("UNSUPPORTED", func(t *testing.T) {
		h := start(t, setup{smfMode: modeTossiCore, smfEnabled: true})
		h.eventually("UNSUPPORTED", func() bool { return h.state(store.KindSMFEventExposure) == store.StateUnsupported })
		spec := newFakeProducer(t, modeSpec)
		h.inv.Upsert(nfctx.Producer{NfInstanceID: smfID, NfType: consumer.PeerSMF, APIRoot: spec.URL(), Source: nfctx.SourceNotification}, true)
		h.eventually("ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	})
	t.Run("REJECTED", func(t *testing.T) {
		h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) { h.amf.fail(http.StatusForbidden) }})
		h.eventually("REJECTED", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRejected })
		for i := 0; i < 3; i++ {
			h.advance(time.Minute)
		}
		if n := h.amf.count(http.MethodPost, collAMF); n != 1 {
			t.Fatalf("%d POSTs while REJECTED, want 1", n)
		}
		h.inv.Upsert(nfctx.Producer{NfInstanceID: amfID, NfType: consumer.PeerAMF, APIRoot: h.amf.URL(), Source: nfctx.SourceNotification}, true)
		h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	})
	t.Run("REJECTED retried after unsupportedRetry", func(t *testing.T) {
		h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) { h.amf.fail(http.StatusForbidden) }})
		h.eventually("REJECTED", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRejected })
		for range 29 {
			h.advance(time.Minute)
		}
		if n := h.amf.count(http.MethodPost, collAMF); n != 1 {
			t.Fatalf("%d POSTs within 29 min of the rejection, want 1", n)
		}
		h.advance(time.Minute)
		h.eventually("ACTIVE after the timed attempt", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
		if n := h.amf.count(http.MethodPost, collAMF); n != 2 || h.amf.live() != 1 {
			t.Fatalf("%d POSTs, %d live; want 2 and 1", n, h.amf.live())
		}
	})
	t.Run("REJECTED persistently: one POST per unsupportedRetry", func(t *testing.T) {
		h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) {
			h.amf.fail(slices.Repeat([]int{http.StatusBadRequest}, 10)...) // each status answers one request
		}})
		h.eventually("REJECTED", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRejected })
		for range 2 * 60 {
			h.advance(time.Minute)
		}
		// At 0, 30, 60, 90 and 120 min: no back-off reset, no hot loop.
		h.eventually("the attempt at 120 min", func() bool { return h.amf.count(http.MethodPost, collAMF) >= 5 })
		for range 29 {
			h.advance(time.Minute)
		}
		if n := h.amf.count(http.MethodPost, collAMF); n != 5 {
			t.Fatalf("%d POSTs in 2 h 29 min of rejections, want 5", n)
		}
		if st := h.state(store.KindAMFEventExposure); st != store.StateRejected {
			t.Fatalf("state %s, want REJECTED", st)
		}
	})
	t.Run("RETRY_WAIT to GONE", func(t *testing.T) {
		h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) { h.amf.fail(http.StatusServiceUnavailable) }})
		h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
		h.inv.Remove(amfID)
		h.eventually("GONE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateGone })
		h.advance(10 * time.Second)
		if n := h.amf.count(http.MethodPost, collAMF); n != 1 {
			t.Errorf("%d POSTs to a producer that left", n)
		}
	})
}

// step lets the loop run until it sleeps, then moves the clock to its wake-up.
func (h *harness) step() {
	h.t.Helper()
	d, ok := h.clk.WaitForTimer(5 * time.Second)
	if !ok {
		h.t.Fatal("the manager does not sleep")
	}
	h.clk.Advance(d)
}

const smfRestartedID = "52000000-0000-4000-8000-0000000000b2"

// TestSMFRestartNewInstanceID: the TossiCore SMF v4.3.3 takes a new random NF
// instance ID at every start (smf/context/context.go:30) and keeps its address, so after a
// restart discovery lists the new SMF next to the old profile until the NRF expires it. The
// address gets one subscription: the new SMF's POST finds the old subscription gone (GET 404)
// and goes ahead; the old entry, whose subscription the restart lost, defers to the new one
// instead of subscribing again; when the old profile leaves discovery it is GONE, with nothing
// to delete.
func TestSMFRestartNewInstanceID(t *testing.T) {
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) { o.SMF.RequestedExpiry = 10 * time.Minute }})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	old := h.sub(store.KindSMFEventExposure)
	h.smf.drop(old.ResourceURI[len(h.smf.URL()+collSMF+"/"):]) // the SMF restarted: its subscriptions are gone
	both := []nfctx.Producer{
		{NfInstanceID: smfID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery},
		{NfInstanceID: smfRestartedID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery},
	}
	h.inv.Reconcile(consumer.PeerSMF, both)
	h.eventually("the new instance subscribed", func() bool { return h.smf.live() == 1 && h.smf.count(http.MethodPost, collSMF) == 2 })
	for range 20 { // about 20 minutes: the old entry's renewal time and several of its retries
		h.step()
		h.inv.Reconcile(consumer.PeerSMF, both) // the old profile is still listed
	}
	h.m.Subscriptions()
	if n, posts := h.smf.live(), h.smf.count(http.MethodPost, collSMF); n != 1 || posts != 2 {
		t.Fatalf("SMF holds %d subscriptions after %d POSTs, want 1 and 2", n, posts)
	}
	for _, s := range h.m.Subscriptions() {
		if s.ProducerNfInstanceID == smfID && (s.State != store.StateRetryWait || !strings.Contains(s.LastError, smfRestartedID)) {
			t.Errorf("old entry %s %q, want RETRY_WAIT deferring to %s", s.State, s.LastError, smfRestartedID)
		}
	}
	// The old profile expires: GONE after two missed discoveries, nothing to delete.
	for range 2 {
		h.inv.Reconcile(consumer.PeerSMF, both[1:])
	}
	h.eventually("GONE", func() bool {
		for _, s := range h.m.Subscriptions() {
			if s.ProducerNfInstanceID == smfID {
				return s.State == store.StateGone
			}
		}
		return false
	})
	if n, dels := h.smf.live(), h.smf.count(http.MethodDelete, collSMF); n != 1 || dels != 0 {
		t.Errorf("SMF holds %d, %d DELETEs; want 1 and 0", n, dels)
	}
}

// TestSharedAddressHolderLeaves: two SMF profiles at one address from the start; one
// subscription. When the profile that holds it leaves discovery while the address still serves
// the other, the subscription is deleted (the address answers, so it may hold it) and the other
// subscribes at once.
func TestSharedAddressHolderLeaves(t *testing.T) {
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
		h.inv.Upsert(nfctx.Producer{NfInstanceID: smfRestartedID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery}, false)
	}})
	var holder store.Subscription
	h.eventually("one ACTIVE, one deferred", func() bool {
		var active, deferred int
		for _, s := range h.m.Subscriptions() {
			switch s.State {
			case store.StateActive:
				active++
				holder = s
			case store.StateRetryWait:
				deferred++
			}
		}
		return active == 1 && deferred == 1
	})
	if n := h.smf.live(); n != 1 {
		t.Fatalf("SMF holds %d subscriptions, want 1", n)
	}
	h.inv.Remove(holder.ProducerNfInstanceID)
	h.eventually("the other subscribed", func() bool {
		for _, s := range h.m.Subscriptions() {
			if s.ProducerNfInstanceID != holder.ProducerNfInstanceID && s.State == store.StateActive {
				return true
			}
		}
		return false
	})
	if n, dels := h.smf.live(), h.smf.count(http.MethodDelete, collSMF); n != 1 || dels != 1 {
		t.Errorf("SMF holds %d, %d DELETEs; want 1 and 1", n, dels)
	}
}

// TestSharedAddressRefusalRetriedWhenOtherLeaves: two SMF profiles at one address while the
// address still reaches the old SMF, which refuses (a stock SMF answers 501 when the SMF is
// upgraded in the same release as the NWDAF). Both entries wait retry.unsupportedRetry. When the
// old profile leaves discovery the refusal may have been its own, so the other entry tries again
// at once instead of after 30 minutes.
func TestSharedAddressRefusalRetriedWhenOtherLeaves(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		state  store.State
	}{
		{"unsupported", http.StatusNotImplemented, store.StateUnsupported},
		{"rejected", http.StatusForbidden, store.StateRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) {
				h.smf.fail(tc.status, tc.status)
				h.inv.Upsert(nfctx.Producer{NfInstanceID: smfRestartedID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery}, false)
			}})
			h.eventually("both refused", func() bool {
				n := 0
				for _, s := range h.m.Subscriptions() {
					if s.State == tc.state {
						n++
					}
				}
				return n == 2
			})
			h.inv.Remove(smfID)
			h.eventually("the remaining instance subscribed without waiting", func() bool {
				for _, s := range h.m.Subscriptions() {
					if s.ProducerNfInstanceID == smfRestartedID && s.State == store.StateActive {
						return true
					}
				}
				return false
			})
			if n, posts := h.smf.live(), h.smf.count(http.MethodPost, collSMF); n != 1 || posts != 3 {
				t.Errorf("SMF holds %d subscriptions after %d POSTs, want 1 and 3", n, posts)
			}
		})
	}
}

// TestHeartbeatDuringSlowPass: producers that do not answer slow a pass down, but the loop
// still reports between entries, so the watchdog does not take an outage for a stall. Each step
// is bounded by OperationTimeout.
func TestHeartbeatDuringSlowPass(t *testing.T) {
	var (
		mu    sync.Mutex
		beats []time.Time
	)
	hang := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read the body: only then does the server notice a client that gave up.
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return
		}
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(stalled.Close)
	t.Cleanup(func() { close(hang) }) // before Close (cleanups run last first), which waits for the handlers
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) {
		o.OperationTimeout = 300 * time.Millisecond
		o.Heartbeat = func(time.Duration) {
			mu.Lock()
			beats = append(beats, time.Now())
			mu.Unlock()
		}
	}, before: func(h *harness) {
		for i := range 5 {
			h.inv.Upsert(nfctx.Producer{
				NfInstanceID: fmt.Sprintf("a300000%d-0000-4000-8000-000000000000", i), NfType: consumer.PeerAMF,
				APIRoot: stalled.URL, Source: nfctx.SourceDiscovery,
			}, false)
		}
	}})
	h.eventually("the stalled producers tried", func() bool {
		n := 0
		for _, s := range h.m.Subscriptions() {
			if s.State == store.StateRetryWait {
				n++
			}
		}
		return n == 5
	})
	mu.Lock()
	defer mu.Unlock()
	first, last := beats[0], beats[len(beats)-1]
	var gap time.Duration
	for i := 1; i < len(beats); i++ {
		gap = max(gap, beats[i].Sub(beats[i-1]))
	}
	if last.Sub(first) < 1400*time.Millisecond || gap > time.Second {
		t.Errorf("pass of %s with %d beats, longest gap %s; want the pass longer than 1.4 s with no gap over 1 s",
			last.Sub(first), len(beats), gap)
	}
}

// TestNotificationForGoneSubscription: a notification for a GONE
// subscription is answered 404 SUBSCRIPTION_NOT_FOUND and not accepted, as before recovery
// (storedSubscription), so that a producer that still holds it ends it.
func TestNotificationForGoneSubscription(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	corr := h.sub(store.KindAMFEventExposure).CorrID
	before := h.accepted(store.KindAMFEventExposure)
	h.inv.Remove(amfID)
	h.eventually("GONE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateGone })
	raw := `{"notifyCorrelationId":"` + corr + `","reportList":[{"type":"` + evRegistration + `","state":{"active":true},` +
		`"timeStamp":"2026-10-19T12:00:05Z","anyUe":true,"supi":"imsi-001010000000002"}]}`
	var n gen.AmfEventNotification
	if err := json.Unmarshal([]byte(raw), &n); err != nil {
		t.Fatal(err)
	}
	pd := h.m.AmfNotification(context.Background(), corr, []byte(raw), n)
	if pd == nil || *pd.Status != http.StatusNotFound {
		t.Fatalf("notification for a GONE subscription answered %+v, want 404", pd)
	}
	if got := h.accepted(store.KindAMFEventExposure); got != before {
		t.Errorf("%d notifications accepted, want %d", got, before)
	}
}

// TestRecoveryKeepsOnePerAddress: the first read of the previous run's
// records fails, and the SMF's new NF instance ID subscribes meanwhile. When the old record is
// recovered later, it is not kept beside the new one at the same address: it is deleted.
func TestRecoveryKeepsOnePerAddress(t *testing.T) {
	h := start(t, setup{
		smfMode: modeSpec, smfEnabled: true,
		opts: func(o *Options) { withFaults(o).inject("list", unavailable()) },
		before: func(h *harness) {
			h.seedSMF(corrOld, t0.Add(2*time.Hour), nil)
			h.inv.Remove(smfID)
			h.inv.Upsert(nfctx.Producer{NfInstanceID: smfRestartedID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery}, false)
		},
	})
	h.eventually("the new instance ACTIVE", func() bool {
		s := h.sub(store.KindSMFEventExposure)
		return s.ProducerNfInstanceID == smfRestartedID && s.State == store.StateActive
	})
	h.advance(time.Minute)
	h.eventually("the old record removed", func() bool { _, ok := h.stored(corrOld); return !ok })
	if n, dels := h.smf.live(), h.smf.count(http.MethodDelete, collSMF); n != 1 || dels != 1 {
		t.Errorf("SMF holds %d subscriptions after %d DELETEs; want 1 and 1", n, dels)
	}
}
