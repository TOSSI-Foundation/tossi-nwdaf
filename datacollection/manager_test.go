// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Logic tests of the manager against the fakeProducer test double (producer_test.go).
// They are not evidence of interoperability with the TossiCore AMF or SMF.

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

const (
	nwdafID      = "72874f82-aeb4-5e55-82b9-4707e6c33e61"
	callbackRoot = "http://nwdaf.example.org:29520/nnwdaf-callback/v1"
	amfID        = "a1000000-0000-4000-8000-0000000000a1"
	smfID        = "51000000-0000-4000-8000-0000000000b1"
	// firstCorrID is the first correlation ID start's NewID hands out.
	firstCorrID = "corr-1"
)

var t0 = time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)

// rec is a Recorder for tests.
type rec struct {
	mu                              sync.Mutex
	devs, attempts, notifs, reports map[string]int
	gauge                           map[string]int
	states                          map[string]int
}

func newRec() *rec {
	return &rec{devs: map[string]int{}, attempts: map[string]int{}, notifs: map[string]int{}, reports: map[string]int{}, gauge: map[string]int{}, states: map[string]int{}}
}

func (r *rec) ObservePeerDeviation(peer, kind string) { r.inc(r.devs, peer+"/"+kind) }
func (r *rec) ObserveEESubscribe(kind, result string) { r.inc(r.attempts, kind+"/"+result) }
func (r *rec) ObserveEENotification(kind, result string) {
	r.inc(r.notifs, kind+"/"+result)
}
func (r *rec) ObserveEEReport(kind, event string) { r.inc(r.reports, kind+"/"+event) }

// ObserveEEReportState makes rec a StateRecorder.
func (r *rec) ObserveEEReportState(kind, event, access, state, source string) {
	r.inc(r.states, kind+"/"+event+"/"+access+"/"+state+"/"+source)
}

func (r *rec) SetEESubscriptions(kind, state string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauge[kind+"/"+state] = n
}

func (r *rec) inc(m map[string]int, k string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m[k]++
}

func (r *rec) get(m map[string]int) map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(m)
}

type harness struct {
	t    *testing.T
	m    *Manager
	inv  *nfctx.Inventory
	st   store.Store
	clk  *clock.Manual
	rec  *rec
	amf  *fakeProducer
	smf  *fakeProducer
	stop context.CancelFunc
	ids  int
}

type setup struct {
	amfMode, smfMode peerMode
	amfEnabled       bool
	smfEnabled       bool
	opts             func(*Options)
	before           func(*harness) // runs before Run (e.g. to seed the store)
}

func start(t *testing.T, s setup) *harness {
	t.Helper()
	h := &harness{t: t, inv: nfctx.NewInventory(), clk: clock.NewManual(t0), rec: newRec()}
	h.st = memory.New(memory.Options{Clock: h.clk})
	h.amf, h.smf = newFakeProducer(t, s.amfMode), newFakeProducer(t, s.smfMode)
	c, err := client.New(client.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Store: h.st, Inventory: h.inv, EE: consumer.NewEventExposure(c), NfInstanceID: nwdafID,
		CallbackRoot: callbackRoot,
		AMF: AMFConfig{
			Enabled: s.amfEnabled, AnyUE: true, Trigger: gen.AmfEventTriggerCONTINUOUS, RequestedExpiry: 24 * time.Hour,
			Events: []gen.AmfEvent{{Type: evRegistration, ImmediateFlag: ptr(true)}, {Type: "CONNECTIVITY_STATE_REPORT", ImmediateFlag: ptr(true)}},
		},
		SMF: SMFConfig{
			Enabled: s.smfEnabled, AnyUE: true, RequestedExpiry: 24 * time.Hour,
			Events: []gen.SmfEvent{gen.SmfEventPDUSESEST, gen.SmfEventPDUSESREL, gen.SmfEventUEIPCH, gen.SmfEventUPFINFO},
		},
		RenewBeforeFraction: 0.1, UnsubscribeOnShutdown: true, Clock: h.clk, Recorder: h.rec,
		Jitter: func(d time.Duration) time.Duration { return d },
		NewID: func() string {
			h.ids++
			return fmt.Sprintf("corr-%d", h.ids)
		},
	}
	if s.opts != nil {
		s.opts(&opts)
	}
	h.m = New(opts)
	if s.amfEnabled {
		h.inv.Upsert(nfctx.Producer{NfInstanceID: amfID, NfType: consumer.PeerAMF, APIRoot: h.amf.URL(), Source: nfctx.SourceDiscovery}, false)
	}
	if s.smfEnabled {
		h.inv.Upsert(nfctx.Producer{NfInstanceID: smfID, NfType: consumer.PeerSMF, APIRoot: h.smf.URL(), Source: nfctx.SourceDiscovery}, false)
	}
	if s.before != nil {
		s.before(h)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.stop = cancel
	go h.m.Run(ctx)
	t.Cleanup(func() { cancel(); <-h.m.Done() })
	return h
}

func ptr[T any](v T) *T { return &v }

func (h *harness) eventually(what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s; subscriptions %+v", what, h.m.Subscriptions())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// sub returns the subscription of a kind, or the zero value (there is at most one per producer
// here).
func (h *harness) sub(kind store.Kind) store.Subscription {
	for _, s := range h.m.Subscriptions() {
		if s.Kind == kind {
			return s
		}
	}
	return store.Subscription{}
}

func (h *harness) state(kind store.Kind) store.State {
	s := h.sub(kind)
	return s.State
}

// advance waits until the loop sleeps, checks the sleep and moves the clock.
func (h *harness) advance(want time.Duration) {
	h.t.Helper()
	d, ok := h.clk.WaitForTimer(5 * time.Second)
	if !ok || d != want {
		h.t.Fatalf("manager sleeps %s (%t), want %s", d, ok, want)
	}
	h.clk.Advance(d)
}

// accepted is the number of notifications of kind accepted (D-ALL-7 P1: processed in memory,
// not stored; the recorder's count is what remains of them).
func (h *harness) accepted(kind store.Kind) int {
	return h.rec.get(h.rec.notifs)[string(kind)+"/accepted"]
}

// TestAMFSubscribeTossiCoreQuirks: the request the NWDAF sends; the TossiCore AMF's 201 without
// Location and with a bare ID; immediate reports kept with source "immediate".
func TestAMFSubscribeTossiCoreQuirks(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true, before: func(h *harness) {
		h.amf.reports = []gen.AmfEventReport{{
			Type: evRegistration, State: gen.AmfEventState{Active: true}, TimeStamp: t0.Add(-time.Minute),
			Supi: ptr("imsi-001010000000001"), AnyUe: ptr(true),
			RmInfoList: &[]gen.RmInfo{{RmState: "REGISTERED", AccessType: "3GPP_ACCESS"}},
		}}
	}})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	if want := h.amf.URL() + "/namf-evts/v1/subscriptions/1"; s.ResourceURI != want || s.ProducerSubscriptionID != "1" {
		t.Errorf("resource %q id %q, want %q and 1", s.ResourceURI, s.ProducerSubscriptionID, want)
	}
	if !s.Expiry.Equal(t0.Add(24 * time.Hour)) {
		t.Errorf("expiry %v, want the echoed request expiry %v", s.Expiry, t0.Add(24*time.Hour))
	}

	post := h.amf.log()[0]
	var req gen.AmfCreateEventSubscription
	if err := json.Unmarshal(post.Body, &req); err != nil {
		t.Fatal(err)
	}
	sub := req.Subscription
	if sub.NotifyCorrelationId != s.CorrID || sub.EventNotifyUri != callbackRoot+"/amf-events/"+s.CorrID || sub.NfId != nwdafID ||
		sub.AnyUE == nil || !*sub.AnyUE || sub.Options == nil || sub.Options.Trigger != gen.AmfEventTriggerCONTINUOUS ||
		sub.SourceNfType == nil || *sub.SourceNfType != gen.NFTypeNWDAF || len(sub.EventList) != 2 ||
		req.SupportedFeatures == nil || *req.SupportedFeatures != "8" {
		t.Errorf("request %s", post.Body)
	}

	if got := h.rec.get(h.rec.devs); got["AMF/missing-location"] != 1 || got["AMF/relative-resource-id"] != 1 {
		t.Errorf("deviations %v", got)
	}
	// The immediate report is counted as a report, not as a notification.
	if got := h.rec.get(h.rec.notifs); len(got) != 0 {
		t.Errorf("notification counts %v, want none for an immediate report", got)
	}
	if got := h.rec.get(h.rec.reports); got["AMF_EE/REGISTRATION_STATE_REPORT"] != 1 {
		t.Errorf("reports %v", got)
	}
	if got := h.rec.get(h.rec.gauge); got["AMF_EE/ACTIVE"] != 1 || got["AMF_EE/PENDING"] != 0 {
		t.Errorf("gauge %v", got)
	}
}

// TestAMFSubscribeSpec: a conformant AMF (Location, absolute ID) shows no deviation.
func TestAMFSubscribeSpec(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	if got := h.rec.get(h.rec.devs); len(got) != 0 {
		t.Errorf("deviations %v", got)
	}
}

// TestAMFNotifications: the callback rules of AmfNotification.
func TestAMFNotifications(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	body := func(corr string, typ string) ([]byte, gen.AmfEventNotification) {
		raw := fmt.Sprintf(`{"notifyCorrelationId":%q,"reportList":[{"type":%q,"state":{"active":true},`+
			`"timeStamp":"2026-10-19T12:00:05Z","anyUe":true,"supi":"imsi-001010000000002",`+
			`"rmInfoList":[{"rmState":"DEREGISTERED","accessType":"3GPP_ACCESS"}]}]}`, corr, typ)
		var n gen.AmfEventNotification
		if err := json.Unmarshal([]byte(raw), &n); err != nil {
			t.Fatal(err)
		}
		return []byte(raw), n
	}
	ctx := context.Background()
	raw, n := body(s.CorrID, evRegistration)
	if pd := h.m.AmfNotification(ctx, s.CorrID, raw, n); pd != nil {
		t.Fatalf("valid notification: %+v", pd)
	}
	if pd := h.m.AmfNotification(ctx, s.CorrID, raw, n); pd != nil {
		t.Fatalf("repeated notification: %+v", pd)
	}
	if got := h.accepted(store.KindAMFEventExposure); got != 1 {
		t.Errorf("%d notifications accepted, want 1 (the repeat is the same notification)", got)
	}
	cases := []struct {
		name, path string
		raw        []byte
		n          gen.AmfEventNotification
		status     int
		cause      string
	}{
		{"unknown correlation ID", "nope", raw, n, 404, causeSubNotFound},
		{
			"mismatch", s.CorrID, func() []byte { r, _ := body("other", evRegistration); return r }(),
			func() gen.AmfEventNotification { _, x := body("other", evRegistration); return x }(), 400, "MANDATORY_IE_INCORRECT",
		},
		{"missing correlation ID", s.CorrID, []byte(`{}`), gen.AmfEventNotification{}, 400, "MANDATORY_IE_MISSING"},
	}
	for _, tc := range cases {
		pd := h.m.AmfNotification(ctx, tc.path, tc.raw, tc.n)
		if pd == nil || *pd.Status != tc.status || *pd.Cause != tc.cause {
			t.Errorf("%s: %+v, want %d %s", tc.name, pd, tc.status, tc.cause)
		}
	}
	if pd := h.m.SmfNotification(ctx, s.CorrID, []byte(`{}`), gen.NsmfEventExposureNotification{NotifId: s.CorrID, EventNotifs: []gen.NsmfEventNotification{}}); pd == nil || *pd.Status != 404 {
		t.Errorf("SMF notification for an AMF subscription: %+v, want 404", pd)
	}
	raw, n = body(s.CorrID, "LOCATION_REPORT")
	if pd := h.m.AmfNotification(ctx, s.CorrID, raw, n); pd != nil {
		t.Fatalf("unexpected event: %+v", pd)
	}
	if got := h.rec.get(h.rec.notifs); got["AMF_EE/accepted"] != 2 || got["AMF_EE/duplicate"] != 1 ||
		got["AMF_EE/unknown_subscription"] != 1 || got["AMF_EE/invalid"] != 2 || got["AMF_EE/unexpected_event"] != 1 {
		t.Errorf("notification counts %v", got)
	}
}

// TestAMFRenewal: PATCH replace /options/expiry 10% of the lifetime (at least a minute)
// before expiry; a 404 at renewal subscribes again with the same correlation ID.
func TestAMFRenewal(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true, opts: func(o *Options) { o.AMF.RequestedExpiry = 10 * time.Minute }})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	first := h.sub(store.KindAMFEventExposure)
	// The loop wakes every minute (inventory check); the renewal is due 9 min after the
	// subscription: 10 min expiry minus max(10% of 10 min, 1 min).
	for i := 0; i < 9; i++ {
		h.advance(time.Minute)
	}
	h.eventually("renewal", func() bool { return h.amf.count(http.MethodPatch, collAMF) == 1 })
	patch := h.amf.log()[1]
	var items []map[string]any
	if err := json.Unmarshal(patch.Body, &items); err != nil || patch.ContentType != "application/json-patch+json" ||
		len(items) != 1 || items[0]["op"] != "replace" || items[0]["path"] != "/options/expiry" ||
		items[0]["value"] != t0.Add(19*time.Minute).Format(time.RFC3339) {
		t.Fatalf("PATCH %s %s: %v", patch.ContentType, patch.Body, err)
	}
	h.eventually("renewed expiry", func() bool {
		s := h.sub(store.KindAMFEventExposure)
		return s.State == store.StateActive && s.Expiry.Equal(t0.Add(19*time.Minute))
	})

	h.amf.drop("1") // the AMF lost the subscription
	for i := 0; i < 9; i++ {
		h.advance(time.Minute)
	}
	h.eventually("re-subscription", func() bool { return h.amf.count(http.MethodPost, collAMF) == 2 })
	h.eventually("ACTIVE again", func() bool {
		s := h.sub(store.KindAMFEventExposure)
		return s.State == store.StateActive && s.ProducerSubscriptionID == "2" && s.CorrID == first.CorrID
	})
}

// TestRetryBackoff: a 503 is retried after retry.initial (jitter off here).
func TestRetryBackoff(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true, before: func(h *harness) { h.amf.fail(503) }})
	h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
	h.advance(10 * time.Second)
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	if got := h.rec.get(h.rec.attempts); got["AMF_EE/retryable"] != 1 || got["AMF_EE/success"] != 1 {
		t.Errorf("attempts %v", got)
	}
}

// TestSMFNotImplemented: the TossiCore SMF's 501 makes the subscription UNSUPPORTED, tried
// again after retry.unsupportedRetry only; the application/json ProblemDetails
// is a counted deviation.
func TestSMFNotImplemented(t *testing.T) {
	h := start(t, setup{smfMode: modeTossiCore, smfEnabled: true})
	h.eventually("UNSUPPORTED", func() bool { return h.state(store.KindSMFEventExposure) == store.StateUnsupported })
	s := h.sub(store.KindSMFEventExposure)
	if !s.NextAttemptAt.Equal(t0.Add(30*time.Minute)) || !strings.Contains(s.LastError, "501") {
		t.Errorf("next attempt %v, last error %q", s.NextAttemptAt, s.LastError)
	}
	for i := 0; i < 29; i++ {
		h.advance(time.Minute)
	}
	if n := h.smf.count(http.MethodPost, collSMF); n != 1 {
		t.Fatalf("%d attempts within 29 min, want 1", n)
	}
	h.advance(time.Minute)
	h.eventually("second attempt", func() bool { return h.smf.count(http.MethodPost, collSMF) == 2 })
	h.eventually("both 501 bodies counted as deviations", func() bool {
		return h.rec.get(h.rec.devs)["SMF/problem-media-type"] == 2
	})
}

// TestSMFFeatureNegotiation: supportedFeatures carries ES3XX (6) and the features the events
// need (PduSessionStatus 3, ServiceExperience 17, DnPerformance 18 → "30024"); an SMF that
// negotiates only PduSessionStatus serves PDU_SES_EST and PDU_SES_REL, not UPF_INFO.
func TestSMFFeatureNegotiation(t *testing.T) {
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, before: func(h *harness) { h.smf.smfFeatures = "4" }})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	var req gen.NsmfEventExposure
	if err := json.Unmarshal(h.smf.log()[0].Body, &req); err != nil {
		t.Fatal(err)
	}
	s := h.sub(store.KindSMFEventExposure)
	if req.SupportedFeatures == nil || *req.SupportedFeatures != "30024" || req.NotifId != s.CorrID ||
		req.NotifUri != callbackRoot+"/smf-events/"+s.CorrID || req.AnyUeInd == nil || !*req.AnyUeInd ||
		req.NotifMethod == nil || *req.NotifMethod != gen.NsmfNotificationMethodONEVENTDETECTION || len(req.EventSubs) != 4 {
		t.Errorf("request %s", h.smf.log()[0].Body)
	}
	if want := h.smf.URL() + collSMF + "/1"; s.ResourceURI != want {
		t.Errorf("resource %q, want %q", s.ResourceURI, want)
	}
	created, err := consumer.NewEventExposure(mustClient(t)).SmfSubscribe(context.Background(), h.smf.URL(), req)
	if err != nil || !slices.Equal(created.Unserved, []gen.SmfEvent{gen.SmfEventUPFINFO}) {
		t.Errorf("unserved %v %v, want [UPF_INFO]", created.Unserved, err)
	}

	raw := []byte(`{"notifId":"` + s.CorrID + `","eventNotifs":[{"event":"PDU_SES_EST","timeStamp":"2026-10-19T12:00:05Z","supi":"imsi-001010000000003","pduSeId":5}]}`)
	var n gen.NsmfEventExposureNotification
	if err := json.Unmarshal(raw, &n); err != nil {
		t.Fatal(err)
	}
	if pd := h.m.SmfNotification(context.Background(), s.CorrID, raw, n); pd != nil {
		t.Fatalf("notification: %+v", pd)
	}
	if pd := h.m.SmfNotification(context.Background(), s.CorrID, []byte(`{"notifId":"x"}`), gen.NsmfEventExposureNotification{NotifId: s.CorrID}); pd == nil || *pd.Cause != "MANDATORY_IE_MISSING" {
		t.Errorf("without eventNotifs: %+v", pd)
	}
	if got := h.rec.get(h.rec.reports); h.accepted(store.KindSMFEventExposure) != 1 || got["SMF_EE/PDU_SES_EST"] != 1 {
		t.Errorf("accepted %d, reports %v; want 1 notification with a PDU_SES_EST report", h.accepted(store.KindSMFEventExposure), got)
	}
}

func mustClient(t *testing.T) *client.Client {
	c, err := client.New(client.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestProducerChanges: a new API root recreates (best-effort DELETE, new correlation ID);
// a producer that leaves is GONE without DELETE.
func TestProducerChanges(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	first := h.sub(store.KindAMFEventExposure)

	other := newFakeProducer(t, modeSpec)
	h.inv.Upsert(nfctx.Producer{NfInstanceID: amfID, NfType: consumer.PeerAMF, APIRoot: other.URL(), Source: nfctx.SourceNotification}, true)
	h.eventually("recreated", func() bool {
		s := h.sub(store.KindAMFEventExposure)
		return s.State == store.StateActive && s.ProducerAPIRoot == other.URL()
	})
	second := h.sub(store.KindAMFEventExposure)
	if second.CorrID == first.CorrID || h.amf.count(http.MethodDelete, collAMF) != 1 || h.amf.live() != 0 {
		t.Errorf("old subscription not deleted or correlation ID reused: %q → %q", first.CorrID, second.CorrID)
	}

	h.inv.Remove(amfID)
	h.eventually("GONE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateGone })
	if other.count(http.MethodDelete, collAMF) != 0 {
		t.Error("a DELETE was sent to a producer that is gone")
	}
}

// TestShutdownUnsubscribe: at shutdown, the AMF's 200 {} and the SMF's 204 both delete.
func TestShutdownUnsubscribe(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, smfMode: modeSpec, amfEnabled: true, smfEnabled: true})
	h.eventually("both ACTIVE", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateActive
	})
	h.stop()
	<-h.m.Done()
	if err := h.m.Unsubscribe(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.amf.live() != 0 || h.smf.live() != 0 {
		t.Errorf("subscriptions left: AMF %d, SMF %d", h.amf.live(), h.smf.live())
	}
	left, err := h.st.Subscriptions().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("records left: %+v", left)
	}
	if got := h.rec.get(h.rec.devs); got["AMF/unexpected-success-code"] != 1 {
		t.Errorf("deviations %v", got)
	}
}

// TestRecoverStoredSubscriptions: a subscription left in the store by a previous run is
// deleted at its producer and created anew (restart recovery of AMF subscriptions).
func TestRecoverStoredSubscriptions(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) {
		id := h.amf.newID() // "1", known to the producer
		_, err := h.st.Subscriptions().Create(context.Background(), store.Subscription{
			CorrID: corrOld, Key: store.SubscriptionKey(store.KindAMFEventExposure, amfID, ""), Kind: store.KindAMFEventExposure,
			ProducerNfType: consumer.PeerAMF, ProducerNfInstanceID: amfID, ProducerAPIRoot: h.amf.URL(), State: store.StateActive,
			ResourceURI: h.amf.URL() + collAMF + "/" + id, CreatedAt: t0, UpdatedAt: t0, SchemaVersion: store.SchemaVersion,
		})
		if err != nil {
			h.t.Fatal(err)
		}
	}})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	if s.CorrID == corrOld || h.amf.count(http.MethodDelete, collAMF+"/1") != 1 || h.amf.live() != 1 {
		t.Errorf("old subscription not replaced: %+v, %d live", s, h.amf.live())
	}
	if _, err := h.st.Subscriptions().Get(context.Background(), corrOld); err == nil {
		t.Error("the old record is still stored")
	}
}

// TestRedirectFollowed: a 307 is followed once (ES3XX, mandatory for consumers).
func TestRedirectFollowed(t *testing.T) {
	var target *fakeProducer
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL()+r.URL.Path)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)
	target = newFakeProducer(t, modeSpec)
	c := consumer.NewEventExposure(mustClient(t))
	created, err := c.AmfSubscribe(context.Background(), redirect.URL, consumer.AmfSubscriptionRequest(consumer.AmfSubscriptionParams{
		Events: []gen.AmfEvent{{Type: evRegistration}}, AnyUE: true, Trigger: gen.AmfEventTriggerCONTINUOUS,
		NotifyURI: callbackRoot + "/amf-events/x", CorrelationID: "x", NfID: nwdafID,
	}))
	if err != nil || !strings.HasPrefix(created.URI, target.URL()) || target.count(http.MethodPost, collAMF) != 1 {
		t.Fatalf("%+v %v", created, err)
	}
}

// TestShortGrantedLifetime: an AMF that grants 30 s is renewed at half its lifetime, not in a
// loop (renewAt: at most half the lifetime before expiry).
func TestShortGrantedLifetime(t *testing.T) {
	grant := t0.Add(30 * time.Second)
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true, before: func(h *harness) { h.amf.grant = &grant }})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	h.advance(15 * time.Second)
	h.eventually("one renewal", func() bool { return h.amf.count(http.MethodPatch, collAMF) == 1 })
	if got := h.amf.count(http.MethodPatch, collAMF); got != 1 {
		t.Fatalf("%d renewals, want 1", got)
	}
}

// TestPastExpiryRetried: a subscription granted with an expiry already past is deleted and
// retried with back-off, not replaced at once in a loop.
func TestPastExpiryRetried(t *testing.T) {
	grant := t0.Add(-time.Second)
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true, before: func(h *harness) { h.amf.grant = &grant }})
	h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
	h.eventually("the unusable subscription deleted", func() bool { return h.amf.live() == 0 })
	if got := h.amf.count(http.MethodPost, collAMF); got != 1 {
		t.Fatalf("%d POSTs before the back-off, want 1", got)
	}
}

// TestUnusableCreatedDeleted: a 201 whose body does not decode still created a subscription;
// it is deleted at its Location before the retry, so retries leave none behind.
func TestUnusableCreatedDeleted(t *testing.T) {
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, before: func(h *harness) { h.amf.brokenCreated = true }})
	h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
	h.eventually("DELETE of the created subscription", func() bool { return h.amf.count(http.MethodDelete, collAMF+"/1") == 1 })
	if h.amf.live() != 0 {
		t.Errorf("%d subscriptions left at the AMF", h.amf.live())
	}
}

// TestShutdownUnsubscribeParallel: a producer that does not answer DELETE does not use up the
// shutdown deadline of the others.
func TestShutdownUnsubscribeParallel(t *testing.T) {
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	h := start(t, setup{
		amfMode: modeTossiCore, smfMode: modeSpec, amfEnabled: true, smfEnabled: true,
		before: func(h *harness) { h.amf.hangDelete = hang },
	})
	h.eventually("both ACTIVE", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateActive
	})
	h.stop()
	<-h.m.Done()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := h.m.Unsubscribe(ctx); err == nil {
		t.Error("no error for the AMF that did not answer")
	}
	if h.smf.live() != 0 {
		t.Error("the SMF subscription was not deleted: the AMF used up the deadline")
	}
}

// TestRenewalMovedPermanently: a 308 to a renewal gives the subscription a new resource URI,
// used from then on (TS 29.500 §6.5.3.3 steps 5 and 6).
func TestRenewalMovedPermanently(t *testing.T) {
	h := start(t, setup{
		amfMode: modeTossiCore, amfEnabled: true, opts: func(o *Options) { o.AMF.RequestedExpiry = 10 * time.Minute },
		before: func(h *harness) { h.amf.moveOnPatch = true },
	})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	for range 9 {
		h.advance(time.Minute)
	}
	want := h.amf.URL() + "/moved" + collAMF + "/1"
	h.eventually("the moved URI", func() bool { return h.sub(store.KindAMFEventExposure).ResourceURI == want })
	h.stop()
	<-h.m.Done()
	if err := h.m.Unsubscribe(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.amf.live() != 0 {
		t.Error("DELETE did not reach the subscription")
	}
}

// TestRedirectedCreateBareID: after a redirect, a bare subscriptionId without Location (the
// TossiCore AMF's answer) is resolved against the collection that answered, and a relative
// Location is followed.
func TestRedirectedCreateBareID(t *testing.T) {
	target := newFakeProducer(t, modeTossiCore)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL()+r.URL.Path)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)
	relative := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/old/") {
			w.Header().Set("Location", strings.TrimPrefix(r.URL.Path, "/old"))
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		target.serve(w, r)
	}))
	t.Cleanup(relative.Close)
	c := consumer.NewEventExposure(mustClient(t))
	request := consumer.AmfSubscriptionRequest(consumer.AmfSubscriptionParams{
		Events: []gen.AmfEvent{{Type: evRegistration}}, AnyUE: true, Trigger: gen.AmfEventTriggerCONTINUOUS,
		NotifyURI: callbackRoot + "/amf-events/x", CorrelationID: "x", NfID: nwdafID,
	})
	created, err := c.AmfSubscribe(context.Background(), redirect.URL, request)
	if err != nil || created.URI != target.URL()+collAMF+"/1" {
		t.Fatalf("redirected: %+v %v, want the target's resource", created, err)
	}
	created, err = c.AmfSubscribe(context.Background(), relative.URL+"/old", request)
	if err != nil || created.URI != relative.URL+collAMF+"/2" {
		t.Fatalf("relative Location: %+v %v", created, err)
	}
}

// TestReportLabelBounded: the event label of nwdaf_ee_reports_total is one of the subscribed
// events or "other", whatever the producer sends.
func TestReportLabelBounded(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	s := h.sub(store.KindAMFEventExposure)
	n := gen.AmfEventNotification{NotifyCorrelationId: &s.CorrID, ReportList: &[]gen.AmfEventReport{{
		Type: "INVENTED_EVENT_TYPE", State: gen.AmfEventState{Active: true}, TimeStamp: t0,
	}}}
	raw, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if pd := h.m.AmfNotification(context.Background(), s.CorrID, raw, n); pd != nil {
		t.Fatalf("%+v", pd)
	}
	got := h.rec.get(h.rec.reports)
	if got["AMF_EE/other"] != 1 || got["AMF_EE/INVENTED_EVENT_TYPE"] != 0 {
		t.Errorf("report labels %v", got)
	}
}

// TestRenewalNotExtended: a producer that answers a renewal with the expiry it had (the TossiCore
// AMF v3.3.2 does) is not renewed in a loop; at expiry the old subscription is deleted before
// the new one, so the producer is left holding one.
func TestRenewalNotExtended(t *testing.T) {
	h := start(t, setup{
		amfMode: modeTossiCore, amfEnabled: true, opts: func(o *Options) { o.AMF.RequestedExpiry = 10 * time.Minute },
		before: func(h *harness) { h.amf.staleRenewal = true },
	})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	for h.clk.Now().Before(t0.Add(10*time.Minute + 30*time.Second)) {
		d, ok := h.clk.WaitForTimer(5 * time.Second)
		if !ok {
			t.Fatal("the manager does not sleep")
		}
		h.clk.Advance(d)
	}
	h.eventually("a new subscription", func() bool { return h.amf.count(http.MethodPost, collAMF) == 2 })
	h.eventually("ACTIVE again", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	if patches := h.amf.count(http.MethodPatch, collAMF); patches > 6 {
		t.Errorf("%d renewals in the last minute of the lifetime: a loop", patches)
	}
	if h.amf.count(http.MethodDelete, collAMF+"/1") != 1 || h.amf.live() != 1 {
		t.Errorf("the old subscription was not deleted before the new one: DELETEs %d, live %d",
			h.amf.count(http.MethodDelete, collAMF+"/1"), h.amf.live())
	}
}

// TestCreateTimeoutRotatesCorrID: a create whose answer does not come in time may have created
// the subscription anyway. The retry uses a new correlation ID, so the orphan's notifications
// get 404 and the producer ends it (TS 29.518 §5.3.2.4.1), instead of their duplicates being
// stored until it expires.
func TestCreateTimeoutRotatesCorrID(t *testing.T) {
	h := start(t, setup{
		amfMode: modeTossiCore, amfEnabled: true, opts: func(o *Options) { o.OperationTimeout = 300 * time.Millisecond },
		before: func(h *harness) { h.amf.slowCreate = time.Second },
	})
	h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
	orphan := firstCorrID
	h.eventually("a new correlation ID", func() bool { return h.sub(store.KindAMFEventExposure).CorrID != orphan })
	h.advance(10 * time.Second)
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	if h.amf.live() != 2 {
		t.Fatalf("%d subscriptions at the AMF, want the orphan and the new one", h.amf.live())
	}
	n := gen.AmfEventNotification{NotifyCorrelationId: &orphan, ReportList: &[]gen.AmfEventReport{{
		Type: evRegistration, State: gen.AmfEventState{Active: true}, TimeStamp: t0,
	}}}
	raw, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if pd := h.m.AmfNotification(context.Background(), orphan, raw, n); pd == nil || *pd.Status != http.StatusNotFound ||
		*pd.Cause != causeSubNotFound {
		t.Errorf("notification for the orphan: %+v, want 404 %s", pd, causeSubNotFound)
	}
}

// TestExpiredDeleteFailsRotatesCorrID: at expiry the old subscription is
// deleted before the new one; when that DELETE fails, the producer may still hold it, so the
// new one takes a new correlation ID and the old one's notifications are answered 404.
func TestExpiredDeleteFailsRotatesCorrID(t *testing.T) {
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	h := start(t, setup{
		amfMode: modeTossiCore, amfEnabled: true, opts: func(o *Options) {
			o.AMF.RequestedExpiry = 10 * time.Minute
			o.OperationTimeout = time.Second
		},
		before: func(h *harness) { h.amf.staleRenewal, h.amf.hangDelete = true, hang },
	})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	old := h.sub(store.KindAMFEventExposure).CorrID
	for h.clk.Now().Before(t0.Add(10*time.Minute + 30*time.Second)) {
		d, ok := h.clk.WaitForTimer(5 * time.Second)
		if !ok {
			t.Fatal("the manager does not sleep")
		}
		h.clk.Advance(d)
	}
	// A POST that also times out on this host rotates again: any new ID will do.
	h.eventually("ACTIVE again under a new correlation ID", func() bool {
		s := h.sub(store.KindAMFEventExposure)
		return s.State == store.StateActive && s.CorrID != old && h.amf.count(http.MethodPost, collAMF) >= 2
	})
	n := gen.AmfEventNotification{NotifyCorrelationId: &old, ReportList: &[]gen.AmfEventReport{{
		Type: evRegistration, State: gen.AmfEventState{Active: true}, TimeStamp: t0,
	}}}
	raw, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if pd := h.m.AmfNotification(context.Background(), old, raw, n); pd == nil || *pd.Status != http.StatusNotFound {
		t.Errorf("notification of the old subscription answered %+v, want 404", pd)
	}
}

// TestUnusableCreatedDeleteFailsRotatesCorrID: when the DELETE of an
// unusable 201 fails, the retry takes a new correlation ID, so the subscription left behind is
// ended by the 404 its notifications get.
func TestUnusableCreatedDeleteFailsRotatesCorrID(t *testing.T) {
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	h := start(t, setup{
		amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) { o.OperationTimeout = 300 * time.Millisecond },
		before: func(h *harness) { h.amf.brokenCreated, h.amf.hangDelete = true, hang },
	})
	h.eventually("RETRY_WAIT", func() bool { return h.state(store.KindAMFEventExposure) == store.StateRetryWait })
	h.eventually("a new correlation ID", func() bool { return h.sub(store.KindAMFEventExposure).CorrID != firstCorrID })
}
