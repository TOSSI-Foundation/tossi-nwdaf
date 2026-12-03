// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Characterisation tests for all-NF stage 2 (the producer-kind registry): what the manager
// does today for the AMF and SMF kinds, as seen from outside, pinned before the refactor so
// that it can be shown not to change. Against the fakeProducer test double; not evidence of
// interoperability with the TossiCore AMF or SMF.
//
// What is compared, and how:
//   - requests: method, path, Content-Type, Accept, and the body as decoded JSON (attribute
//     order and spacing are not part of the contract);
//   - stored notifications: the body byte for byte (it is kept exactly as received, and its ID
//     is derived from it), the other fields by value, looked up by ID (never by list order:
//     notifications received in the same millisecond list in ID order);
//   - metrics: maps from series to value, with no exposition order;
//   - answers to notifications: the whole ProblemDetails, as decoded JSON.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/metrics"
)

const (
	acceptJSON  = "application/json, application/problem+json"
	contentJSON = "application/json"
	// rmRegistered is TS 29.518 RmState REGISTERED.
	rmRegistered = "REGISTERED"
)

// acceptLog records the Accept header of every request a fakeProducer receives (the double
// itself records the other parts).
type acceptLog struct {
	mu  sync.Mutex
	got []string
}

func (a *acceptLog) all() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.got)
}

// tappedProducer is newFakeProducer(t, modeSpec) with the Accept header of each request
// recorded.
func tappedProducer(t *testing.T) (*fakeProducer, *acceptLog) {
	t.Helper()
	f := &fakeProducer{t: t, mode: modeSpec, subs: map[string]bool{}, smfSubs: map[string]gen.NsmfEventExposure{}}
	a := &acceptLog{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		a.got = append(a.got, r.Header.Get("Accept"))
		a.mu.Unlock()
		f.serve(w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f, a
}

// wantRequest is one expected request; body "" means no body.
type wantRequest struct {
	method, path, contentType, body string
}

// checkWire compares the requests a producer received with want, in order.
func checkWire(t *testing.T, peer string, got []recorded, accept []string, want []wantRequest) {
	t.Helper()
	if len(got) != len(want) {
		for _, r := range got {
			t.Logf("%s got %s %s %q %s", peer, r.Method, r.Path, r.ContentType, r.Body)
		}
		t.Fatalf("%s: %d requests, want %d", peer, len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.Method != w.method || g.Path != w.path || g.ContentType != w.contentType || accept[i] != acceptJSON {
			t.Errorf("%s request %d: %s %s Content-Type %q Accept %q, want %s %s %q %q", peer, i,
				g.Method, g.Path, g.ContentType, accept[i], w.method, w.path, w.contentType, acceptJSON)
		}
		switch {
		case w.body == "" && len(g.Body) != 0:
			t.Errorf("%s request %d: body %s, want none", peer, i, g.Body)
		case w.body != "":
			jsonEqual(t, fmt.Sprintf("%s request %d body", peer, i), g.Body, []byte(w.body))
		}
	}
}

// jsonEqual compares two JSON documents by value.
func jsonEqual(t *testing.T, what string, got, want []byte) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Errorf("%s: %v in %s", what, err, got)
		return
	}
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatalf("%s: the expected JSON: %v", what, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("%s:\n got  %s\n want %s", what, got, want)
	}
}

// problemEqual compares a ProblemDetails with the expected one as JSON.
func problemEqual(t *testing.T, what string, pd *gen.ProblemDetails, want string) {
	t.Helper()
	if pd == nil {
		t.Errorf("%s: no problem, want %s", what, want)
		return
	}
	b, err := json.Marshal(pd)
	if err != nil {
		t.Fatal(err)
	}
	jsonEqual(t, what, b, []byte(want))
}

func mapsEqual(t *testing.T, what string, got, want map[string]int) {
	t.Helper()
	// Zero counts are absent in rec's maps; an expected zero is compared as absent.
	for k, v := range want {
		if v == 0 {
			delete(want, k)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got  %v\n want %v", what, sorted(got), sorted(want))
	}
}

func sorted(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, fmt.Sprintf("%s=%d", k, v))
	}
	sort.Strings(out)
	return out
}

// TestCharacteriseAMFWire: every request of an AMF subscription's life, a conformant AMF:
// Subscribe, the renewal 9 minutes into a 10-minute expiry, and Unsubscribe at shutdown.
func TestCharacteriseAMFWire(t *testing.T) {
	var (
		amf    *fakeProducer
		accept *acceptLog
	)
	h := start(t, setup{
		opts: func(o *Options) { o.AMF.Enabled, o.AMF.RequestedExpiry = true, 10*time.Minute },
		before: func(h *harness) {
			amf, accept = tappedProducer(t)
			h.amf = amf
			h.inv.Upsert(nfctx.Producer{NfInstanceID: amfID, NfType: consumer.PeerAMF, APIRoot: amf.URL(), Source: nfctx.SourceDiscovery}, false)
		},
	})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	for i := 0; i < 9; i++ {
		h.advance(time.Minute)
	}
	h.eventually("renewed", func() bool {
		s := h.sub(store.KindAMFEventExposure)
		return s.State == store.StateActive && s.Expiry.Equal(t0.Add(19*time.Minute))
	})
	h.stop()
	<-h.m.Done()
	if err := h.m.Unsubscribe(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkWire(t, "AMF", amf.log(), accept.all(), []wantRequest{
		{http.MethodPost, collAMF, contentJSON, `{
			"subscription": {
				"eventList": [
					{"type": "REGISTRATION_STATE_REPORT", "immediateFlag": true},
					{"type": "CONNECTIVITY_STATE_REPORT", "immediateFlag": true}
				],
				"eventNotifyUri": "` + callbackRoot + `/amf-events/corr-1",
				"notifyCorrelationId": "corr-1",
				"nfId": "` + nwdafID + `",
				"anyUE": true,
				"options": {"trigger": "CONTINUOUS", "expiry": "2026-10-19T12:10:00Z"},
				"sourceNfType": "NWDAF"
			},
			"supportedFeatures": "8"
		}`},
		{http.MethodPatch, collAMF + "/1", "application/json-patch+json", `[{"op": "replace", "path": "/options/expiry", "value": "2026-10-19T12:19:00Z"}]`},
		{http.MethodDelete, collAMF + "/1", "", ""},
	})
}

// smfRequest is the NsmfEventExposure the NWDAF sends to the SMF with the harness's options,
// for correlation ID corr and the given expiry.
func smfRequest(corr, expiry string) string {
	return `{
		"notifId": "` + corr + `",
		"notifUri": "` + callbackRoot + `/smf-events/` + corr + `",
		"notifMethod": "ON_EVENT_DETECTION",
		"eventSubs": [{"event": "PDU_SES_EST"}, {"event": "PDU_SES_REL"}, {"event": "UE_IP_CH"}, {"event": "UPF_INFO"}],
		"anyUeInd": true,
		"expiry": "` + expiry + `",
		"nfId": "` + nwdafID + `",
		"supportedFeatures": "30024"
	}`
}

// TestCharacteriseSMFWire: every request of an SMF subscription's life, a conformant SMF that
// negotiates every requested feature: Subscribe, the renewal (PUT of the whole subscription with
// the later expiry), and Unsubscribe at shutdown.
func TestCharacteriseSMFWire(t *testing.T) {
	var (
		smf    *fakeProducer
		accept *acceptLog
	)
	h := start(t, setup{
		opts: func(o *Options) { o.SMF.Enabled, o.SMF.RequestedExpiry = true, 10*time.Minute },
		before: func(h *harness) {
			smf, accept = tappedProducer(t)
			smf.smfFeatures = "30024"
			h.smf = smf
			h.inv.Upsert(nfctx.Producer{NfInstanceID: smfID, NfType: consumer.PeerSMF, APIRoot: smf.URL(), Source: nfctx.SourceDiscovery}, false)
		},
	})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	for i := 0; i < 9; i++ {
		h.advance(time.Minute)
	}
	h.eventually("renewed", func() bool {
		s := h.sub(store.KindSMFEventExposure)
		return s.State == store.StateActive && s.Expiry.Equal(t0.Add(19*time.Minute))
	})
	h.stop()
	<-h.m.Done()
	if err := h.m.Unsubscribe(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkWire(t, "SMF", smf.log(), accept.all(), []wantRequest{
		{http.MethodPost, collSMF, contentJSON, smfRequest("corr-1", "2026-10-19T12:10:00Z")},
		{http.MethodPut, collSMF + "/1", contentJSON, smfRequest("corr-1", "2026-10-19T12:19:00Z")},
		{http.MethodDelete, collSMF + "/1", "", ""},
	})
}

// TestCharacteriseRestartRecovery: a second manager on the same store, after the first stopped
// without unsubscribing. The SMF subscription is read back (GET), matches, and is kept under its
// correlation ID; the AMF one (Namf_EventExposure has no GET) is deleted at the AMF and created
// anew under a new correlation ID.
func TestCharacteriseRestartRecovery(t *testing.T) {
	var (
		amf, smf             *fakeProducer
		amfAccept, smfAccept *acceptLog
	)
	h := start(t, setup{
		opts: func(o *Options) { o.AMF.Enabled, o.SMF.Enabled = true, true },
		before: func(h *harness) {
			amf, amfAccept = tappedProducer(t)
			smf, smfAccept = tappedProducer(t)
			smf.smfFeatures = "30024"
			h.amf, h.smf = amf, smf
			h.inv.Upsert(nfctx.Producer{NfInstanceID: amfID, NfType: consumer.PeerAMF, APIRoot: amf.URL(), Source: nfctx.SourceDiscovery}, false)
			h.inv.Upsert(nfctx.Producer{NfInstanceID: smfID, NfType: consumer.PeerSMF, APIRoot: smf.URL(), Source: nfctx.SourceDiscovery}, false)
		},
	})
	h.eventually("both ACTIVE", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateActive
	})
	before := map[store.Kind]string{
		store.KindAMFEventExposure: h.sub(store.KindAMFEventExposure).CorrID,
		store.KindSMFEventExposure: h.sub(store.KindSMFEventExposure).CorrID,
	}
	h.stop()
	<-h.m.Done()

	m2 := New(h.m.opts)
	ctx, cancel := context.WithCancel(context.Background())
	go m2.Run(ctx)
	t.Cleanup(func() { cancel(); <-m2.Done() })
	sub := func(k store.Kind) store.Subscription {
		for _, s := range m2.Subscriptions() {
			if s.Kind == k {
				return s
			}
		}
		return store.Subscription{}
	}
	h.eventually("both ACTIVE after the restart", func() bool {
		a, s := sub(store.KindAMFEventExposure), sub(store.KindSMFEventExposure)
		return a.State == store.StateActive && a.CorrID != before[store.KindAMFEventExposure] && s.State == store.StateActive
	})
	if got := sub(store.KindSMFEventExposure).CorrID; got != before[store.KindSMFEventExposure] {
		t.Errorf("SMF subscription %s after the restart, want %s kept", got, before[store.KindSMFEventExposure])
	}
	newAMF := sub(store.KindAMFEventExposure).CorrID
	amfCreate := func(corr string) string {
		return `{"subscription": {
			"eventList": [
				{"type": "REGISTRATION_STATE_REPORT", "immediateFlag": true},
				{"type": "CONNECTIVITY_STATE_REPORT", "immediateFlag": true}
			],
			"eventNotifyUri": "` + callbackRoot + `/amf-events/` + corr + `",
			"notifyCorrelationId": "` + corr + `",
			"nfId": "` + nwdafID + `",
			"anyUE": true,
			"options": {"trigger": "CONTINUOUS", "expiry": "2026-10-20T12:00:00Z"},
			"sourceNfType": "NWDAF"
		}, "supportedFeatures": "8"}`
	}
	checkWire(t, "AMF", amf.log(), amfAccept.all(), []wantRequest{
		{http.MethodPost, collAMF, contentJSON, amfCreate(before[store.KindAMFEventExposure])},
		{http.MethodDelete, collAMF + "/1", "", ""},
		{http.MethodPost, collAMF, contentJSON, amfCreate(newAMF)},
	})
	checkWire(t, "SMF", smf.log(), smfAccept.all(), []wantRequest{
		{http.MethodPost, collSMF, contentJSON, smfRequest(before[store.KindSMFEventExposure], "2026-10-20T12:00:00Z")},
		{http.MethodGet, collSMF + "/1", "", ""},
	})
}

// notification decodes raw into a value of type V for the manager's handlers.
func notification[V any](t *testing.T, raw string) V {
	t.Helper()
	var v V
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// TestCharacteriseNotificationAccounting: what is answered and counted for AMF and SMF
// notifications and the AMF's immediate reports. Since D-ALL-7 P1 (2026-10-30) nothing of them is
// stored: the stored-record checks of stage 2 are gone, and the result "stored" is "accepted".
func TestCharacteriseNotificationAccounting(t *testing.T) {
	h := start(t, setup{
		amfMode: modeTossiCore, smfMode: modeSpec, amfEnabled: true, smfEnabled: true,
		before: func(h *harness) {
			h.smf.smfFeatures = "30024"
			h.amf.reports = []gen.AmfEventReport{{
				Type: evRegistration, State: gen.AmfEventState{Active: true}, TimeStamp: t0.Add(-time.Minute), AnyUe: ptr(true),
				RmInfoList: &[]gen.RmInfo{{RmState: rmRegistered, AccessType: access3GPP}, {RmState: "DEREGISTERED", AccessType: "NON_3GPP_ACCESS"}},
			}}
		},
	})
	h.eventually("both ACTIVE", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateActive
	})
	ctx := context.Background()
	amfCorr, smfCorr := h.sub(store.KindAMFEventExposure).CorrID, h.sub(store.KindSMFEventExposure).CorrID

	// The bodies have unusual spacing on purpose: the duplicate check uses their canonical form.
	amf1 := `{ "notifyCorrelationId" : "` + amfCorr + `", "reportList": [
		{"type": "REGISTRATION_STATE_REPORT", "state": {"active": true}, "timeStamp": "2026-10-19T12:00:05Z", "anyUe": true,
		 "rmInfoList": [{"rmState": "REGISTERED", "accessType": "3GPP_ACCESS"}]},
		{"type": "CONNECTIVITY_STATE_REPORT", "state": {"active": true}, "timeStamp": "2026-10-19T12:00:06Z", "anyUe": true,
		 "cmInfoList": [{"cmState": "CONNECTED", "accessType": "3GPP_ACCESS"}, {"cmState": "IDLE", "accessType": "WEIRD_ACCESS"}]}]}`
	amf2 := `{"notifyCorrelationId":"` + amfCorr + `","reportList":[
		{"type":"LOCATION_REPORT","state":{"active":true},"timeStamp":"2026-10-19T12:00:07Z","anyUe":true,
		 "rmInfoList":[{"rmState":"REGISTERED","accessType":"3GPP_ACCESS"}]},
		{"type":"REGISTRATION_STATE_REPORT","state":{"active":true},"timeStamp":"2026-10-19T12:00:08Z","anyUe":true,
		 "rmInfoList":[{"rmState":"SOMETHING","accessType":"3GPP_ACCESS"}]}]}`
	smf1 := `{"notifId": "` + smfCorr + `", "eventNotifs": [
		{"event": "PDU_SES_EST", "timeStamp": "2026-10-19T12:00:09Z", "pduSeId": 5},
		{"event": "PDU_SES_REL", "timeStamp": "2026-10-19T12:00:10Z", "pduSeId": 5}]}`
	smf2 := `{"notifId":"` + smfCorr + `","eventNotifs":[{"event":"QOS_MON","timeStamp":"2026-10-19T12:00:11Z"}]}`

	amfN := func(raw string) *gen.ProblemDetails {
		return h.m.AmfNotification(ctx, amfCorr, []byte(raw), notification[gen.AmfEventNotification](t, raw))
	}
	smfN := func(corr, raw string) *gen.ProblemDetails {
		return h.m.SmfNotification(ctx, corr, []byte(raw), notification[gen.NsmfEventExposureNotification](t, raw))
	}
	for name, pd := range map[string]*gen.ProblemDetails{
		"AMF first": amfN(amf1), "AMF repeated": amfN(amf1), "AMF unexpected event": amfN(amf2),
		"SMF first": smfN(smfCorr, smf1), "SMF repeated": smfN(smfCorr, smf1), "SMF unexpected event": smfN(smfCorr, smf2),
	} {
		if pd != nil {
			t.Errorf("%s: %+v, want 204", name, pd)
		}
	}

	const (
		notFound   = `{"status": 404, "title": "Not Found", "cause": "SUBSCRIPTION_NOT_FOUND", "detail": "no such subscription"}`
		missingFmt = `{"status": 400, "title": "Bad Request", "cause": "MANDATORY_IE_MISSING", "detail": %q,
			"invalidParams": [{"param": %q, "reason": "missing"}]}`
		mismatchFmt = `{"status": 400, "title": "Bad Request", "cause": "MANDATORY_IE_INCORRECT",
			"detail": "the correlation identifier does not match the notification URI",
			"invalidParams": [{"param": %q, "reason": "does not match the URI"}]}`
	)
	amfOther := `{"notifyCorrelationId":"other"}`
	problemEqual(t, "AMF unknown correlation ID",
		h.m.AmfNotification(ctx, "unknown", []byte(amf1), notification[gen.AmfEventNotification](t, amf1)), notFound)
	problemEqual(t, "AMF correlation ID differs from the path",
		h.m.AmfNotification(ctx, amfCorr, []byte(amfOther), notification[gen.AmfEventNotification](t, amfOther)),
		fmt.Sprintf(mismatchFmt, "/notifyCorrelationId"))
	problemEqual(t, "AMF correlation ID missing", h.m.AmfNotification(ctx, amfCorr, []byte(`{}`), gen.AmfEventNotification{}),
		fmt.Sprintf(missingFmt, "the correlation identifier is missing", "/notifyCorrelationId"))
	problemEqual(t, "SMF notification at an AMF correlation ID", smfN(amfCorr, smf1), notFound)
	// eventNotifs is checked before the correlation ID is looked up: 400, not 404.
	problemEqual(t, "SMF eventNotifs missing, unknown correlation ID", smfN("unknown", `{"notifId":"unknown"}`),
		fmt.Sprintf(missingFmt, "eventNotifs is missing", "/eventNotifs"))
	problemEqual(t, "SMF notifId missing", smfN(smfCorr, `{"eventNotifs":[]}`),
		fmt.Sprintf(missingFmt, "the correlation identifier is missing", "/notifId"))
	smfOther := `{"notifId":"other","eventNotifs":[]}`
	problemEqual(t, "SMF notifId differs from the path", smfN(smfCorr, smfOther), fmt.Sprintf(mismatchFmt, "/notifId"))

	mapsEqual(t, "nwdaf_ee_notifications_total", h.rec.get(h.rec.notifs), map[string]int{
		"AMF_EE/accepted": 2, "AMF_EE/duplicate": 1, "AMF_EE/unexpected_event": 1, "AMF_EE/unknown_subscription": 1, "AMF_EE/invalid": 2,
		"SMF_EE/accepted": 2, "SMF_EE/duplicate": 1, "SMF_EE/unexpected_event": 1, "SMF_EE/unknown_subscription": 1, "SMF_EE/invalid": 3,
	})
	mapsEqual(t, "nwdaf_ee_reports_total", h.rec.get(h.rec.reports), map[string]int{
		// The immediate report, amf1 (two events) and amf2 (LOCATION_REPORT was not subscribed).
		"AMF_EE/REGISTRATION_STATE_REPORT": 3, "AMF_EE/CONNECTIVITY_STATE_REPORT": 1, "AMF_EE/other": 1,
		"SMF_EE/PDU_SES_EST": 1, "SMF_EE/PDU_SES_REL": 1, "SMF_EE/other": 1,
	})
	mapsEqual(t, "nwdaf_ee_report_states_total", h.rec.get(h.rec.states), map[string]int{
		"AMF_EE/REGISTRATION_STATE_REPORT/3GPP_ACCESS/REGISTERED/immediate":       1,
		"AMF_EE/REGISTRATION_STATE_REPORT/NON_3GPP_ACCESS/DEREGISTERED/immediate": 1,
		"AMF_EE/REGISTRATION_STATE_REPORT/3GPP_ACCESS/REGISTERED/notify":          1,
		"AMF_EE/CONNECTIVITY_STATE_REPORT/3GPP_ACCESS/CONNECTED/notify":           1,
		"AMF_EE/CONNECTIVITY_STATE_REPORT/other/IDLE/notify":                      1,
		"AMF_EE/REGISTRATION_STATE_REPORT/3GPP_ACCESS/other/notify":               1,
		// Not counted: the states of a report of an event that was not subscribed (amf2).
	})
}

// TestCharacteriseGauges: nwdaf_ee_subscriptions is set for every kind and every state, also
// for a kind that is not enabled.
func TestCharacteriseGauges(t *testing.T) {
	h := start(t, setup{amfMode: modeTossiCore, amfEnabled: true})
	h.eventually("ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	want := map[string]int{}
	for _, k := range []string{"AMF_EE", "SMF_EE", "UPF_EE"} {
		for _, s := range []string{"PENDING", "ACTIVE", "RENEWING", "RECREATING", "RETRY_WAIT", "UNSUPPORTED", "REJECTED", "GONE"} {
			want[k+"/"+s] = 0
		}
	}
	want["AMF_EE/ACTIVE"] = 1
	if got := h.rec.get(h.rec.gauge); !reflect.DeepEqual(got, want) {
		t.Errorf("gauges:\n got  %v\n want %v", sorted(got), sorted(want))
	}
}

// series returns the samples of the metric families whose names start with one of prefixes,
// as "name{label="value",...}" (labels sorted) → value.
func series(t *testing.T, m *metrics.Metrics, prefixes ...string) map[string]float64 {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range families {
		if !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(f.GetName(), p) }) {
			continue
		}
		for _, s := range f.GetMetric() {
			var labels []string
			for _, l := range s.GetLabel() {
				labels = append(labels, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
			}
			sort.Strings(labels)
			v := s.GetCounter().GetValue() + s.GetGauge().GetValue()
			out[f.GetName()+"{"+strings.Join(labels, ",")+"}"] = v
		}
	}
	return out
}

// TestCharacteriseMetricSeries: the Event Exposure series /metrics exposes (names, label names
// and values, and the peer label of deviations), with the real metrics implementation: an
// TossiCore-like AMF with an immediate report and one notification sent twice, and an TossiCore
// SMF that answers 501.
func TestCharacteriseMetricSeries(t *testing.T) {
	reg := metrics.New("test")
	h := start(t, setup{
		amfMode: modeTossiCore, smfMode: modeTossiCore, amfEnabled: true, smfEnabled: true,
		opts: func(o *Options) { o.Recorder = reg },
		before: func(h *harness) {
			h.amf.reports = []gen.AmfEventReport{{
				Type: evRegistration, State: gen.AmfEventState{Active: true}, TimeStamp: t0, AnyUe: ptr(true),
				RmInfoList: &[]gen.RmInfo{{RmState: rmRegistered, AccessType: access3GPP}},
			}}
		},
	})
	h.eventually("AMF ACTIVE, SMF UNSUPPORTED", func() bool {
		return h.state(store.KindAMFEventExposure) == store.StateActive && h.state(store.KindSMFEventExposure) == store.StateUnsupported
	})
	corr := h.sub(store.KindAMFEventExposure).CorrID
	raw := `{"notifyCorrelationId":"` + corr + `","reportList":[{"type":"REGISTRATION_STATE_REPORT","state":{"active":true},` +
		`"timeStamp":"2026-10-19T12:00:05Z","anyUe":true,"rmInfoList":[{"rmState":"DEREGISTERED","accessType":"3GPP_ACCESS"}]}]}`
	for i := 0; i < 2; i++ {
		if pd := h.m.AmfNotification(context.Background(), corr, []byte(raw), notification[gen.AmfEventNotification](t, raw)); pd != nil {
			t.Fatal(pd)
		}
	}
	want := map[string]float64{
		`nwdaf_ee_subscribe_attempts_total{kind="AMF_EE",result="success"}`:                                                                        1,
		`nwdaf_ee_subscribe_attempts_total{kind="SMF_EE",result="unsupported"}`:                                                                    1,
		`nwdaf_ee_notifications_total{kind="AMF_EE",result="accepted"}`:                                                                            1,
		`nwdaf_ee_notifications_total{kind="AMF_EE",result="duplicate"}`:                                                                           1,
		`nwdaf_ee_reports_total{event="REGISTRATION_STATE_REPORT",kind="AMF_EE"}`:                                                                  2,
		`nwdaf_ee_report_states_total{access="3GPP_ACCESS",event="REGISTRATION_STATE_REPORT",kind="AMF_EE",source="immediate",state="REGISTERED"}`: 1,
		`nwdaf_ee_report_states_total{access="3GPP_ACCESS",event="REGISTRATION_STATE_REPORT",kind="AMF_EE",source="notify",state="DEREGISTERED"}`:  1,
		// The TossiCore AMF's 201 has no Location and a bare ID; the TossiCore SMF's 501 is application/json.
		`nwdaf_sbi_peer_deviation_total{kind="missing-location",peer="AMF"}`:     1,
		`nwdaf_sbi_peer_deviation_total{kind="relative-resource-id",peer="AMF"}`: 1,
		`nwdaf_sbi_peer_deviation_total{kind="problem-media-type",peer="SMF"}`:   1,
	}
	for _, k := range []string{"AMF_EE", "SMF_EE", "UPF_EE"} {
		for _, s := range []string{"PENDING", "ACTIVE", "RENEWING", "RECREATING", "RETRY_WAIT", "UNSUPPORTED", "REJECTED", "GONE"} {
			want[fmt.Sprintf(`nwdaf_ee_subscriptions{kind=%q,state=%q}`, k, s)] = 0
		}
	}
	want[`nwdaf_ee_subscriptions{kind="AMF_EE",state="ACTIVE"}`] = 1
	want[`nwdaf_ee_subscriptions{kind="SMF_EE",state="UNSUPPORTED"}`] = 1
	got := series(t, reg, "nwdaf_ee_", "nwdaf_sbi_peer_deviation_total")
	if !reflect.DeepEqual(got, want) {
		var g, w []string
		for k, v := range got {
			g = append(g, fmt.Sprintf("%s %v", k, v))
		}
		for k, v := range want {
			w = append(w, fmt.Sprintf("%s %v", k, v))
		}
		sort.Strings(g)
		sort.Strings(w)
		t.Errorf("series:\n got\n  %s\n want\n  %s", strings.Join(g, "\n  "), strings.Join(w, "\n  "))
	}
}
