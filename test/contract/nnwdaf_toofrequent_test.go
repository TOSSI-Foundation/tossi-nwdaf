// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// The limited TOO_FREQUENT_SERVICE_ACCESS: subscriptions
// only, successful PDU session establishments per DNN against the consumer's periodicTime, one T
// per DNN, k = 5, released only for attested complete windows. Requests and the notification are
// checked against the Rel-18 YAML; no SUPI appears in any body.

package contract

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/abnormal"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/gin-gonic/gin"
)

type tooFrequentFixture struct {
	nfLoadFixture
	freq *ueprivate.Frequency
}

// tooFrequentEngine: the clock starts at 14:58, two minutes before the window [15:00, 15:15).
func tooFrequentEngine(t *testing.T) *tooFrequentFixture { return tooFrequentEngineWith(t, nil) }

// tooFrequentEngineWith uses src instead of the real ueprivate.Frequency when given.
func tooFrequentEngineWith(t *testing.T, src abnormal.FrequencySource) *tooFrequentFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0.Add(-2 * time.Minute))
	freq := ueprivate.NewFrequency(ueprivate.FrequencyOptions{Window: 15 * time.Minute, Grace: 2 * time.Minute, Now: clk.Now})
	if src == nil {
		src = freq
	}
	pings := ueprivate.New(ueprivate.Options{Now: clk.Now})
	engines := analytics.NewSet(abnormal.New(pings).WithFrequency(src))
	sent := &capture{arrived: make(chan struct{}, 16)}
	var n atomic.Int64
	mgr := subscriptions.New(subscriptions.Options{
		Store: memory.New(memory.Options{}).NBSubscriptions(), Engines: engines, Notifier: sent, Clock: clk,
		NewID:              func() string { return fmt.Sprintf("6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e%02d", n.Add(1)) },
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: 2 * time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 3,
	})
	p := producer.NewWithEngines(producer.Options{
		Engines: engines, Subscriptions: mgr, Clock: clk,
		SubscriptionsURI: "http://nwdaf.example.org:29520" + evRoot + subscriptionsTemplate,
	})
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{
		{Name: eventssubscription.API, Versions: []string{eventssubscription.Version}},
		{Name: analyticsinfo.API, Versions: []string{analyticsinfo.Version}},
	}})
	eventssubscription.AddRoutes(sbi.Group(e, eventssubscription.API, eventssubscription.Version), p)
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, analyticsinfo.Version), p)
	return &tooFrequentFixture{nfLoadFixture: nfLoadFixture{e: e, clk: clk, mgr: mgr, sent: sent}, freq: freq}
}

const tfEvent = `"event": "ABNORMAL_BEHAVIOUR", "notificationMethod": "PERIODIC", "repetitionPeriod": 1800, ` +
	`"tgtUe": {"anyUe": true}, "excepRequs": [{"excepId": "TOO_FREQUENT_SERVICE_ACCESS"}]`

var tfPdu = 5

// tfEst is a PDU_SES_EST of the test SMF and subscription.
func tfEst(supi string, at time.Time) ueprivate.Establishment {
	return ueprivate.Establishment{Subscription: "corr-1", Producer: "smf-1", SUPI: supi, DNN: "internet", PDUSessionID: &tfPdu, At: at}
}

func tfBody(extra string) string {
	return `{"eventSubscriptions": [{` + tfEvent + extra + `}], "notificationURI": "` + notifyTo + `", "notifCorrId": "tf1", "supportedFeatures": "10"}`
}

func (f *tooFrequentFixture) post(t *testing.T, body string) (int, []byte) {
	t.Helper()
	collection := evRoot + subscriptionsTemplate
	w := f.serve(t, http.MethodPost, collection, body)
	in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Fatalf("response does not conform: %v\n%s", err, w.Body)
	}
	return w.Code, w.Body.Bytes()
}

func TestTooFrequentSubscriptionRequests(t *testing.T) {
	const e0 = "/eventSubscriptions/0/"
	internet := `, "dnns": ["internet"]`
	for _, tc := range []struct {
		name, extra  string
		status       int
		cause, param string
	}{
		{"valid", internet + `, "exptUeBehav": {"periodicTime": 600}`, 201, "", ""},
		// No event accepted: 400 UNSPECIFIED_MSG_FAILURE (TS 29.500 Table 5.2.7.2-1 NOTE 2).
		{"no periodicTime: UNAVAILABLE_DATA, the only event: refused", internet, 400, problem.UnspecifiedMsgFailure, ""},
		{"periodicTime longer than the window: UNAVAILABLE_DATA, refused", internet + `, "exptUeBehav": {"periodicTime": 3600}`, 400, problem.UnspecifiedMsgFailure, ""},
		{"periodicTime not positive", internet + `, "exptUeBehav": {"periodicTime": 0}`, 400, problem.OptionalIEIncorrect, e0 + "exptUeBehav/periodicTime"},
		{"periodicTime wrong type", internet + `, "exptUeBehav": {"periodicTime": "600"}`, 400, problem.InvalidMsgFormat, ""},
		{"other expected behaviour", internet + `, "exptUeBehav": {"periodicTime": 600, "stationaryIndication": "STATIONARY"}`, 400, problem.OptionalIEIncorrect, e0 + "exptUeBehav/stationaryIndication"},
		{"no dnns: capability restriction", `, "exptUeBehav": {"periodicTime": 600}`, 400, problem.MandatoryIEMissing, e0 + "dnns"},
		{"S-NSSAI refused, not broadened", internet + `, "exptUeBehav": {"periodicTime": 600}, "snssaia": [{"sst": 1}]`, 400, problem.OptionalIEIncorrect, e0 + "snssaia"},
		{"area refused", internet + `, "exptUeBehav": {"periodicTime": 600}, "networkArea": {"tais": [` + abTai + `]}`, 400, problem.OptionalIEIncorrect, e0 + "networkArea"},
		{"appIds refused", internet + `, "exptUeBehav": {"periodicTime": 600}, "appIds": ["app1"]`, 400, problem.OptionalIEIncorrect, e0 + "appIds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := tooFrequentEngine(t)
			code, body := f.post(t, tfBody(tc.extra))
			if code != tc.status {
				t.Fatalf("status %d, want %d: %s", code, tc.status, body)
			}
			if tc.cause == "" {
				return
			}
			cause, params := invalidParams(t, body)
			if cause != tc.cause || (tc.param != "" && !params[tc.param]) {
				t.Errorf("cause %q params %v, want %s %s: %s", cause, params, tc.cause, tc.param, body)
			}
		})
	}
	t.Run("mobility and communication together", func(t *testing.T) {
		f := tooFrequentEngine(t)
		body := strings.Replace(tfBody(internet+`, "exptUeBehav": {"periodicTime": 600}`), `[{"excepId": "TOO_FREQUENT_SERVICE_ACCESS"}]`,
			`[{"excepId": "TOO_FREQUENT_SERVICE_ACCESS"}, {"excepId": "PING_PONG_ACROSS_CELLS"}]`, 1)
		code, out := f.post(t, body)
		if cause, params := invalidParams(t, out); code != 400 || cause != problem.MandatoryIEIncorrect || !params[e0+"excepRequs/1/excepId"] {
			t.Errorf("%d %s", code, out)
		}
	})
}

func TestTooFrequentOnePeriodicTimePerDNN(t *testing.T) {
	f := tooFrequentEngine(t)
	ten := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)
	if code, out := f.post(t, ten); code != 201 {
		t.Fatalf("first: %d %s", code, out)
	}
	code, out := f.post(t, ten) // the same T shares the state
	if code != 201 {
		t.Fatalf("same T: %d %s", code, out)
	}
	twenty := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 900}`)
	code, out = f.post(t, twenty)
	if cause, params := invalidParams(t, out); code != 400 || cause != problem.OptionalIEIncorrect || !params["/eventSubscriptions/0/exptUeBehav/periodicTime"] {
		t.Fatalf("a different T on the same DNN: %d %s", code, out)
	}
	if code, out := f.post(t, tfBody(`, "dnns": ["ims"], "exptUeBehav": {"periodicTime": 900}`)); code != 201 {
		t.Fatalf("another DNN may use another T: %d %s", code, out)
	}
	// Deleting both users of T = 600 frees the DNN for another T.
	for _, id := range []string{"6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e01", "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e02"} {
		if w := f.serve(t, http.MethodDelete, evRoot+"/subscriptions/"+id, ""); w.Code != http.StatusNoContent {
			t.Fatalf("delete %s: %d %s", id, w.Code, w.Body)
		}
	}
	if code, out := f.post(t, twenty); code != 201 {
		t.Fatalf("after release: %d %s", code, out)
	}
}

// TestTooFrequentFailsClosed: with the real state, the SMF collection complete throughout and the
// SMF's count matching the establishments received, nothing is released: the reconciliation is not
// trusted until the event/counter lifecycle equivalence is established.
func TestTooFrequentFailsClosed(t *testing.T) {
	f := tooFrequentEngine(t)
	f.freq.CollectionState(true, p3t0.Add(-3*time.Minute))
	go f.mgr.Run(t.Context())
	t.Cleanup(func() { <-f.mgr.Done() })
	if code, out := f.post(t, tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)); code != 201 {
		t.Fatalf("create: %d %s", code, out)
	}
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	f.clk.Advance(9 * time.Minute) // 15:07
	var supis []string
	for i := range 12 {
		s := testids.SUPI(100 + i)
		supis = append(supis, s)
		f.freq.ObserveEstablishment(tfEst(s, p3t0.Add(time.Minute)))
		if i < 6 {
			f.freq.ObserveEstablishment(tfEst(s, p3t0.Add(5*time.Minute)))
		}
	}
	f.clk.Advance(11 * time.Minute) // 15:18: closed
	if !f.freq.Reconcile("internet", p3t0, 18) {
		t.Fatal("window not found")
	}
	if c := f.freq.Released("internet", 10*time.Minute, p3t0, p3t0.Add(time.Hour)); c.Windows != 0 || c.Reasons["reconciliation-unverified"] != 1 {
		t.Fatalf("released or withheld for another reason: %+v", c)
	}
	f.clk.Advance(11 * time.Minute) // 15:29: the first periodic report is due
	select {
	case <-f.sent.arrived:
		f.sent.mu.Lock()
		note := f.sent.bodies[0]
		f.sent.mu.Unlock()
		if strings.Contains(string(note), "TOO_FREQUENT_SERVICE_ACCESS") {
			t.Fatalf("an unverified window was released: %s", note)
		}
		for _, s := range supis {
			if strings.Contains(string(note), s[len("imsi-"):]) {
				t.Fatal("a SUPI in a notification body (not printed)")
			}
		}
	case <-time.After(2 * time.Second): // nothing reported: also fail-closed
	}
}

// fakeFrequency stands in for a window that met every condition (the real state never releases
// while the reconciliation is unverified): 6 of 12 UEs affected in [15:00, 15:15).
type fakeFrequency struct{}

func (fakeFrequency) Activate(string, time.Duration) (func(), error) { return func() {}, nil }
func (fakeFrequency) Step() time.Duration                            { return 15 * time.Minute }
func (fakeFrequency) Released(_ string, _ time.Duration, from, to time.Time) ueprivate.FrequencyCounts {
	if !p3t0.Add(15*time.Minute).After(from) || p3t0.Add(15*time.Minute).After(to) {
		return ueprivate.FrequencyCounts{}
	}
	return ueprivate.FrequencyCounts{Counts: ueprivate.Counts{Affected: 6, Observed: 12, Windows: 1, Start: p3t0, End: p3t0.Add(15 * time.Minute)}}
}

// countingFrequency is fakeFrequency counting the evaluations.
type countingFrequency struct {
	fakeFrequency
	calls *atomic.Int64
}

func (c countingFrequency) Released(dnn string, t time.Duration, from, to time.Time) ueprivate.FrequencyCounts {
	c.calls.Add(1)
	return c.fakeFrequency.Released(dnn, t, from, to)
}

// TestTooFrequentWithheldWithoutVolume: a window that passes every
// release check still gives no notification, because the mandatory circumstance vol (TS 29.520
// V18.15.0 Table 5.1.6.2.29-1) has no valid source. The subscription itself is accepted as before.
func TestTooFrequentWithheldWithoutVolume(t *testing.T) {
	calls := &atomic.Int64{}
	f := tooFrequentEngineWith(t, countingFrequency{calls: calls})
	go f.mgr.Run(t.Context())
	t.Cleanup(func() { <-f.mgr.Done() })
	if code, out := f.post(t, tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)); code != 201 {
		t.Fatalf("create: %d %s", code, out)
	}
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	f.clk.Advance(31 * time.Minute) // 15:29: the period holding the released window [15:00, 15:15) ends
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the window was never evaluated")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok { // the evaluation is over
		t.Fatal("the scheduler did not wait again")
	}
	f.sent.mu.Lock()
	n := len(f.sent.bodies)
	f.sent.mu.Unlock()
	if n != 0 {
		t.Fatalf("FINDING: %d notification(s) for TOO_FREQUENT_SERVICE_ACCESS without a volume source", n)
	}
}

func TestTooFrequentUpdateKeepsOrRestoresTheState(t *testing.T) {
	f := tooFrequentEngine(t)
	const id1, id2 = "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e01", "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e02"
	ten := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)
	fifteen := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 900}`)
	for range 2 {
		if code, out := f.post(t, ten); code != 201 {
			t.Fatalf("create: %d %s", code, out)
		}
	}
	put := func(id, body string) int {
		t.Helper()
		return f.serve(t, http.MethodPut, evRoot+"/subscriptions/"+id, body).Code
	}
	// id1 cannot move to 900 while id2 holds 600; its 600 is kept (id2 still alone would block 900).
	if code := put(id1, fifteen); code != http.StatusBadRequest {
		t.Fatalf("conflicting update: %d", code)
	}
	if w := f.serve(t, http.MethodDelete, evRoot+"/subscriptions/"+id2, ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", w.Code)
	}
	if code, out := f.post(t, fifteen); code != http.StatusBadRequest {
		t.Fatalf("id1's 600 was not restored after the refused update: %d %s", code, out)
	}
	// Now id1 is the only user: its update to 900 succeeds and frees 600.
	if code := put(id1, fifteen); code != http.StatusOK {
		t.Fatalf("update by the only user: %d", code)
	}
	if code, out := f.post(t, fifteen); code != 201 {
		t.Fatalf("the same new T is shared: %d %s", code, out)
	}
	if code, out := f.post(t, ten); code != http.StatusBadRequest {
		t.Fatalf("600 after the update: %d %s", code, out)
	}
}

// TestTooFrequentRefusalDetail: a request whose only event is too-frequent without a usable
// periodicTime, alone or next to another refused event, is refused with 400
// UNSPECIFIED_MSG_FAILURE (no event accepted) and creates no resource.
func TestTooFrequentRefusalDetail(t *testing.T) {
	collection := evRoot + subscriptionsTemplate
	noT := `{` + tfEvent + `, "dnns": ["internet"]}`
	okT := `{` + tfEvent + `, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}}`
	for name, events := range map[string][]string{
		"no usable periodicTime":    {noT},
		"with an unsupported event": {noT, ueMobilityEvent},
	} {
		t.Run(name, func(t *testing.T) {
			f := tooFrequentEngine(t)
			assertRefused(t, sendChecked(t, &f.nfLoadFixture, http.MethodPost, collection, subscriptionBody(events...)))
			// No subscription exists: the next accepted one gets the first ID.
			if r := sendChecked(t, &f.nfLoadFixture, http.MethodPost, collection, subscriptionBody(okT)); r.code != http.StatusCreated ||
				!strings.HasSuffix(r.header.Get("Location"), "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e01") {
				t.Fatalf("after the refusal: %d %q", r.code, r.header.Get("Location"))
			}
		})
	}
}
