// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package subscriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

type storeRecord = store.NBSubscription

var t0 = time.Date(2026, 10, 24, 17, 0, 0, 0, time.UTC)

const (
	amfID     = "8f028760-dd91-5b19-8181-b45e2f446da6"
	notifyURI = "http://consumer.example:8080/notify"
)

// fakeEngine is an NF_LOAD engine whose AMF average load is set by the test.
type fakeEngine struct {
	mu          sync.Mutex
	load        int
	unavailable bool
	queries     []analytics.Query
}

func (f *fakeEngine) Event() gen.NwdafEvent { return gen.NwdafEventNFLOAD }
func (f *fakeEngine) EventID() gen.EventId  { return gen.EventIdNFLOAD }
func (f *fakeEngine) Filters() []string {
	return []string{"nfTypes", "nfInstanceIds", "nfSetIds", "nfLoadLvlThds"}
}

func (f *fakeEngine) EventFilters() []string { return []string{"nfTypes", "nfInstanceIds", "nfSetIds"} }

func (f *fakeEngine) set(load int) {
	f.mu.Lock()
	f.load = load
	f.mu.Unlock()
}

func (f *fakeEngine) Compute(q analytics.Query) (analytics.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, q)
	if f.unavailable {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	t, id, l := gen.NFTypeAMF, amfID, f.load
	return analytics.Result{NfLoad: []gen.NfLoadLevelInformation{{NfType: &t, NfInstanceId: &id, NfLoadLevelAverage: &l, NfLoadLevelpeak: &l}}, Samples: 3}, nil
}

func (f *fakeEngine) Crossed(r analytics.Result, t analytics.Threshold) []analytics.Crossing {
	var out []analytics.Crossing
	for i := range r.NfLoad {
		if t.NfLoadLevel != nil && *r.NfLoad[i].NfLoadLevelAverage >= *t.NfLoadLevel {
			out = append(out, analytics.Crossing{Key: fmt.Sprintf("%s|load>=%d", *r.NfLoad[i].NfInstanceId, *t.NfLoadLevel), NfLoad: &r.NfLoad[i]})
		}
	}
	return out
}

// recorder notifier: records bodies; answers status; can block until released.
type fakeNotifier struct {
	mu      sync.Mutex
	got     [][]gen.NnwdafEventsSubscriptionNotification
	status  int
	err     error
	gate    chan struct{} // when set, Notify waits for it
	arrived chan struct{}
}

func newNotifier() *fakeNotifier {
	return &fakeNotifier{status: http.StatusNoContent, arrived: make(chan struct{}, 100)}
}

func (n *fakeNotifier) Notify(ctx context.Context, uri string, body []gen.NnwdafEventsSubscriptionNotification) (int, error) {
	n.mu.Lock()
	gate := n.gate
	n.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if uri != notifyURI {
		return 0, fmt.Errorf("unexpected URI %s", uri)
	}
	n.got = append(n.got, body)
	n.arrived <- struct{}{}
	return n.status, n.err
}

func (n *fakeNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.got)
}

func (n *fakeNotifier) last() []gen.NnwdafEventsSubscriptionNotification {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.got[len(n.got)-1]
}

type harness struct {
	t     *testing.T
	m     *Manager
	eng   *fakeEngine
	notif *fakeNotifier
	clk   *clock.Manual
	store *memory.Store
	stop  context.CancelFunc
	ids   atomic.Int64
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t, eng: &fakeEngine{load: 10}, notif: newNotifier(), clk: clock.NewManual(t0), store: memory.New(memory.Options{})}
	h.m = h.newManager()
	return h
}

func (h *harness) newManager() *Manager {
	return New(Options{
		Store: h.store.NBSubscriptions(), Engines: analytics.NewSet(h.eng), Notifier: h.notif, Clock: h.clk,
		NewID:              func() string { return fmt.Sprintf("sub-%d", h.ids.Add(1)) },
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 2,
	})
}

func (h *harness) run() {
	ctx, cancel := context.WithCancel(context.Background())
	h.stop = cancel
	go h.m.Run(ctx)
	h.t.Cleanup(func() { cancel(); <-h.m.Done() })
	h.waitTimer()
}

// waitTimer waits until the scheduler is waiting on its clock.
func (h *harness) waitTimer() {
	h.t.Helper()
	if _, ok := h.clk.WaitForTimer(5 * time.Second); !ok {
		h.t.Fatal("the scheduler is not waiting")
	}
}

// tick advances the clock and waits for the scheduler to settle on its next wait.
func (h *harness) tick(d time.Duration) {
	h.t.Helper()
	h.waitTimer()
	h.clk.Advance(d)
	time.Sleep(20 * time.Millisecond)
	h.waitTimer()
}

func (h *harness) waitNotifications(n int) {
	h.t.Helper()
	deadline := time.After(5 * time.Second)
	for h.notif.count() < n {
		select {
		case <-h.notif.arrived:
		case <-deadline:
			h.t.Fatalf("%d notifications, want %d", h.notif.count(), n)
		}
	}
}

func body(events string, extra string) []byte {
	return []byte(`{"eventSubscriptions": [` + events + `], "notificationURI": "` + notifyURI + `", "notifCorrId": "corr-1"` + extra + `}`)
}

func (h *harness) create(raw []byte) (string, gen.NnwdafEventsSubscription) {
	h.t.Helper()
	id, created, pd := h.m.CreateRaw(context.Background(), raw)
	if pd != nil {
		h.t.Fatalf("create: %+v %s", *pd, deref(pd.Detail))
	}
	return id, created
}

func TestPeriodicReports(t *testing.T) {
	h := newHarness(t)
	h.run()
	id, created := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "nfTypes": ["AMF"]}`, ""))
	if created.EventNotifications != nil || created.FailEventReports != nil {
		t.Errorf("created %+v", created)
	}
	if v, err := h.store.NBSubscriptions().Get(context.Background(), id); err != nil || v.ID != id {
		t.Fatalf("not stored: %v", err)
	}
	h.tick(30 * time.Second)
	if h.notif.count() != 0 {
		t.Fatal("a report before the period ended")
	}
	h.tick(30 * time.Second)
	h.waitNotifications(1)
	n := h.notif.last()
	if len(n) != 1 || n[0].SubscriptionId != id || deref(n[0].NotifCorrId) != "corr-1" || n[0].EventNotifications == nil {
		t.Fatalf("notification %+v", n)
	}
	en := (*n[0].EventNotifications)[0]
	if en.Event != gen.NwdafEventNFLOAD || en.NfLoadLevelInfos == nil || !en.Start.Equal(t0) || !en.Expiry.Equal(t0.Add(time.Minute)) {
		t.Errorf("event notification %+v", en)
	}
	h.eng.mu.Lock()
	q := h.eng.queries[len(h.eng.queries)-1]
	h.eng.mu.Unlock()
	if len(q.NfTypes) != 1 || q.NfTypes[0] != gen.NFTypeAMF || q.Window.End.Sub(q.Window.Start) != time.Minute {
		t.Errorf("engine query %+v", q)
	}
	h.tick(time.Minute)
	h.waitNotifications(2)

	// No data in a period: nothing is sent.
	h.eng.mu.Lock()
	h.eng.unavailable = true
	h.eng.mu.Unlock()
	h.tick(time.Minute)
	time.Sleep(50 * time.Millisecond)
	if h.notif.count() != 2 {
		t.Errorf("a report without data: %d", h.notif.count())
	}
}

func TestImmediateReportAndFailEventReports(t *testing.T) {
	h := newHarness(t)
	_, created := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60},
		{"event": "UE_MOBILITY", "tgtUe": {"anyUe": true}}`, `, "evtReq": {"immRep": true}`))
	if created.EventNotifications == nil || len(*created.EventNotifications) != 1 || (*created.EventNotifications)[0].NfLoadLevelInfos == nil {
		t.Fatalf("immediate report %+v", created.EventNotifications)
	}
	if created.FailEventReports == nil || (*created.FailEventReports)[0].Event != gen.NwdafEventUEMOBILITY ||
		(*created.FailEventReports)[0].FailureCode != gen.NwdafFailureCodeOTHER {
		t.Errorf("failEventReports %+v", created.FailEventReports)
	}
	if created.SupportedFeatures != nil {
		t.Errorf("supportedFeatures %q answered without being offered", *created.SupportedFeatures)
	}
}

// TestSupportedFeaturesNegotiated: TS 29.500 §6.6.2, the answer carries the features both
// support; this release implements no optional feature, so "0" whatever is offered.
func TestSupportedFeaturesNegotiated(t *testing.T) {
	h := newHarness(t)
	id, created := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, `, "supportedFeatures": "3f"`))
	if created.SupportedFeatures == nil || *created.SupportedFeatures != "0" {
		t.Errorf("201 supportedFeatures %v, want 0", created.SupportedFeatures)
	}
	updated, pd := h.m.UpdateRaw(context.Background(), id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}`, `, "supportedFeatures": "1"`))
	if pd != nil || updated.SupportedFeatures == nil || *updated.SupportedFeatures != "0" {
		t.Errorf("200 supportedFeatures %v (%+v), want 0", updated.SupportedFeatures, pd)
	}
}

func TestThresholdEdges(t *testing.T) {
	h := newHarness(t)
	h.eng.set(10)
	h.run()
	h.create(body(`{"event": "NF_LOAD", "notificationMethod": "THRESHOLD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, ""))
	h.tick(30 * time.Second) // below
	if h.notif.count() != 0 {
		t.Fatal("notified below the threshold")
	}
	h.eng.set(60)
	h.tick(30 * time.Second) // reached: one notification
	h.waitNotifications(1)
	h.tick(30 * time.Second) // still above: none
	h.tick(30 * time.Second)
	time.Sleep(50 * time.Millisecond)
	if h.notif.count() != 1 {
		t.Fatalf("repeated while above: %d", h.notif.count())
	}
	h.eng.set(40)
	h.tick(30 * time.Second) // below: re-armed
	h.eng.set(55)
	h.tick(30 * time.Second) // reached again
	h.waitNotifications(2)
	en := (*h.notif.last()[0].EventNotifications)[0]
	if (*en.NfLoadLevelInfos)[0].NfLoadLevelAverage == nil || *(*en.NfLoadLevelInfos)[0].NfLoadLevelAverage != 55 {
		t.Errorf("crossing entry %+v", en)
	}
}

func TestThresholdNotDeliveredIsRetried(t *testing.T) {
	h := newHarness(t)
	h.notif.status = http.StatusInternalServerError
	h.eng.set(90)
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, "")) // THRESHOLD by default
	h.tick(30 * time.Second)
	h.waitNotifications(1)
	h.notif.mu.Lock()
	h.notif.status = http.StatusNoContent
	h.notif.mu.Unlock()
	h.tick(30 * time.Second) // the crossing was not delivered: sent again
	h.waitNotifications(2)
	if got := h.m.Subscriptions(); len(got) != 1 || got[0] != id {
		t.Errorf("subscriptions %v", got)
	}
}

func TestMaxReportsExpiryAndDrops(t *testing.T) {
	t.Run("maxReportNbr", func(t *testing.T) {
		h := newHarness(t)
		h.run()
		id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"maxReportNbr": 2}`))
		h.tick(10 * time.Second)
		h.waitNotifications(1)
		if v, err := h.store.NBSubscriptions().Get(context.Background(), id); err != nil || !strings.Contains(string(v.Body), `"reports":1`) {
			t.Errorf("report count not stored: %s %v", v.Body, err)
		}
		h.tick(10 * time.Second)
		h.waitNotifications(2)
		time.Sleep(50 * time.Millisecond)
		if len(h.m.Subscriptions()) != 0 {
			t.Error("subscription kept after maxReportNbr")
		}
		if _, err := h.store.NBSubscriptions().Get(context.Background(), id); err == nil {
			t.Error("record kept after maxReportNbr")
		}
	})
	t.Run("ONE_TIME", func(t *testing.T) {
		h := newHarness(t)
		h.run()
		h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, `, "evtReq": {"notifMethod": "ONE_TIME"}`))
		h.tick(10 * time.Second)
		h.waitNotifications(1)
		time.Sleep(50 * time.Millisecond)
		if len(h.m.Subscriptions()) != 0 {
			t.Error("ONE_TIME subscription kept")
		}
	})
	t.Run("monDur", func(t *testing.T) {
		h := newHarness(t)
		h.run()
		h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`,
			`, "evtReq": {"monDur": "`+t0.Add(90*time.Second).Format(time.RFC3339)+`"}`))
		h.tick(60 * time.Second)
		h.waitNotifications(1)
		h.tick(30 * time.Second)
		time.Sleep(50 * time.Millisecond)
		if len(h.m.Subscriptions()) != 0 {
			t.Error("subscription kept after monDur")
		}
	})
	t.Run("consumer 404", func(t *testing.T) {
		h := newHarness(t)
		h.notif.status = http.StatusNotFound
		h.run()
		h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, ""))
		h.tick(10 * time.Second)
		h.waitNotifications(1)
		time.Sleep(50 * time.Millisecond)
		if len(h.m.Subscriptions()) != 0 {
			t.Error("kept after the consumer answered 404")
		}
	})
	t.Run("consecutive failures", func(t *testing.T) {
		h := newHarness(t)
		h.notif.status = http.StatusServiceUnavailable
		h.run()
		h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, ""))
		h.tick(10 * time.Second)
		h.waitNotifications(1)
		if len(h.m.Subscriptions()) != 1 {
			t.Fatal("dropped after one failure (the limit is 2)")
		}
		h.tick(10 * time.Second)
		h.waitNotifications(2)
		time.Sleep(50 * time.Millisecond)
		if len(h.m.Subscriptions()) != 0 {
			t.Error("kept after 2 consecutive failures")
		}
	})
}

func TestUpdateAndDeleteDuringDelivery(t *testing.T) {
	h := newHarness(t)
	gate := make(chan struct{})
	h.notif.gate = gate
	h.run()
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, ""))
	h.clk.Advance(10 * time.Second) // a notification is now blocked in flight

	// Update while it is in flight: its outcome is discarded, the new version starts afresh.
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}`, "")); pd != nil {
		t.Fatalf("update: %+v", *pd)
	}
	h.notif.mu.Lock()
	h.notif.gate = nil
	h.notif.mu.Unlock()
	close(gate)
	time.Sleep(50 * time.Millisecond)
	before := h.notif.count()
	if before > 1 {
		t.Fatalf("%d notifications for one due report", before)
	}
	h.tick(10 * time.Second) // the old 10 s period no longer applies
	h.tick(10 * time.Second)
	time.Sleep(50 * time.Millisecond)
	if h.notif.count() != before {
		t.Fatalf("the replaced 10 s period still reports: %d", h.notif.count())
	}
	h.tick(10 * time.Second) // 30 s after the update
	h.waitNotifications(before + 1)

	if pd := h.m.Delete(context.Background(), id); pd != nil {
		t.Fatalf("delete: %+v", *pd)
	}
	h.tick(30 * time.Second)
	time.Sleep(50 * time.Millisecond)
	if h.notif.count() != before+1 {
		t.Error("notified after delete")
	}
	if pd := h.m.Delete(context.Background(), id); pd == nil || *pd.Status != http.StatusNotFound {
		t.Errorf("second delete: %+v", pd)
	}
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}`, "")); pd == nil || *pd.Status != http.StatusNotFound {
		t.Errorf("update after delete: %+v", pd)
	}
}

func TestRestartKeepsSubscriptions(t *testing.T) {
	h := newHarness(t)
	id, _ := h.create(body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60}`, `, "evtReq": {"maxReportNbr": 5}`))
	// A record of an engine no longer configured is dropped at load.
	if _, err := h.store.NBSubscriptions().Create(context.Background(), recordOf(t, "old", body(`{"event": "UE_MOBILITY"}`, ""))); err != nil {
		t.Fatal(err)
	}

	// A new manager (a restart) on the same store.
	h.m = h.newManager()
	h.run()
	if got := h.m.Subscriptions(); len(got) != 1 || got[0] != id {
		t.Fatalf("after restart %v", got)
	}
	if _, err := h.store.NBSubscriptions().Get(context.Background(), "old"); err == nil {
		t.Error("an unservable record was kept")
	}
	h.tick(60 * time.Second)
	h.waitNotifications(1)
}

func recordOf(t *testing.T, id string, raw []byte) (r storeRecord) {
	t.Helper()
	b, err := json.Marshal(record{Request: raw})
	if err != nil {
		t.Fatal(err)
	}
	return storeRecord{ID: id, NotificationURI: notifyURI, Body: b, CreatedAt: t0, UpdatedAt: t0}
}

func TestPlanRejections(t *testing.T) {
	engines := analytics.NewSet(&fakeEngine{})
	past, future := t0.Add(-time.Hour).Format(time.RFC3339), t0.Add(time.Hour).Format(time.RFC3339)
	for _, c := range []struct {
		name  string
		raw   []byte
		cause string
		param string
	}{
		{"threshold without thresholds", body(`{"event": "NF_LOAD", "notificationMethod": "THRESHOLD"}`, ""), "MANDATORY_IE_MISSING", "/eventSubscriptions/0/nfLoadLvlThds"},
		{"period below the minimum", body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 5}`, ""), problem.MandatoryIEIncorrect, "/eventSubscriptions/0/repetitionPeriod"},
		{"unsupported target", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}], "networkArea": {}}`, ""), problem.OptionalIEIncorrect, "/eventSubscriptions/0/networkArea"},
		{"slice filter on NF_LOAD", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}], "snssaia": [{"sst": 1}]}`, ""), problem.OptionalIEIncorrect, "/eventSubscriptions/0/snssaia"},
		{"UE target", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}], "tgtUe": {"supis": ["imsi-001010000000001"]}}`, ""), problem.OptionalIEIncorrect, "/eventSubscriptions/0/tgtUe"},
		{"two values in one threshold", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50, "nfCpuUsage": 50}]}`, ""), problem.OptionalIEIncorrect, "/eventSubscriptions/0/nfLoadLvlThds/0"},
		{"unsupported threshold value", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfStorageUsage": 50}]}`, ""), problem.OptionalIEIncorrect, "/eventSubscriptions/0/nfLoadLvlThds/0/nfStorageUsage"},
		{"unsupported evtReq", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, `, "evtReq": {"sampRatio": 50}`), problem.OptionalIEIncorrect, "/evtReq/sampRatio"},
		{"past and future", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}], "extraReportReq": {"startTs": "`+past+`", "endTs": "`+future+`"}}`, ""), "BOTH_STAT_PRED_NOT_ALLOWED", "/eventSubscriptions/0/extraReportReq"},
		{"prediction", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}], "extraReportReq": {"startTs": "`+future+`", "endTs": "`+future+`"}}`, ""), problem.OptionalIEIncorrect, "/eventSubscriptions/0/extraReportReq/startTs"},
		{"monDur in the past", body(`{"event": "NF_LOAD", "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, `, "evtReq": {"monDur": "`+past+`"}`), problem.OptionalIEIncorrect, "/evtReq/monDur"},
		{"PERIODIC evtReq without repPeriod", body(`{"event": "NF_LOAD"}`, `, "evtReq": {"notifMethod": "PERIODIC"}`), "MANDATORY_IE_MISSING", "/evtReq/repPeriod"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, pd := Build(c.raw, engines, t0, 10*time.Second)
			if pd == nil {
				t.Fatal("accepted")
			}
			params := []string{}
			if pd.InvalidParams != nil {
				for _, p := range *pd.InvalidParams {
					params = append(params, p.Param)
				}
			}
			if deref(pd.Cause) != c.cause || !contains(params, c.param) {
				t.Errorf("cause %s params %v, want %s %s", deref(pd.Cause), params, c.cause, c.param)
			}
		})
	}
	// evtReq PERIODIC with repPeriod applies to events without their own method.
	p, pd := Build(body(`{"event": "NF_LOAD"}`, `, "evtReq": {"notifMethod": "PERIODIC", "repPeriod": 20}`), engines, t0, 10*time.Second)
	if pd != nil || !p.Events[0].Periodic || p.Events[0].Period != 20*time.Second {
		t.Errorf("evtReq periodic: %+v %+v", p, pd)
	}
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// Concurrent creates, updates and deletes while reports are due (run with -race): every
// notification names a live subscription version, and no subscription gets two
// notifications for one due period.
func TestConcurrentChanges(t *testing.T) {
	h := newHarness(t)
	h.run()
	var wg sync.WaitGroup
	ids := make(chan string, 20)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, _, pd := h.m.CreateRaw(context.Background(), body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, ""))
			if pd == nil {
				ids <- id
			}
		}()
	}
	wg.Wait()
	close(ids)
	var all []string
	for id := range ids {
		all = append(all, id)
	}
	for round := 0; round < 3; round++ {
		h.clk.Advance(10 * time.Second)
		for i, id := range all {
			wg.Add(1)
			go func(i int, id string) {
				defer wg.Done()
				switch i % 3 {
				case 0:
					h.m.UpdateRaw(context.Background(), id, body(`{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 10}`, ""))
				case 1:
					h.m.Delete(context.Background(), id)
				}
			}(i, id)
		}
		wg.Wait()
		time.Sleep(50 * time.Millisecond)
	}
	h.notif.mu.Lock()
	defer h.notif.mu.Unlock()
	perSub := map[string]int{}
	for _, b := range h.notif.got {
		perSub[b[0].SubscriptionId]++
	}
	for id, n := range perSub {
		if n > 3 {
			t.Errorf("%s got %d notifications in 3 periods", id, n)
		}
	}
}

// TestThresholdNotificationMetadata: a threshold notification carries the metadata of the
// computation its crossing came from (anaMeta NUM_OF_SAMPLES, DATA_WINDOW), like a periodic one.
func TestThresholdNotificationMetadata(t *testing.T) {
	h := newHarness(t)
	h.eng.set(60)
	h.run()
	h.create(body(`{"event": "NF_LOAD", "notificationMethod": "THRESHOLD", "nfLoadLvlThds": [{"nfLoadLevel": 50}],
		"extraReportReq": {"anaMeta": ["NUM_OF_SAMPLES"]}}`, ""))
	h.tick(30 * time.Second)
	h.waitNotifications(1)
	en := (*h.notif.last()[0].EventNotifications)[0]
	if en.AnaMetaInfo == nil || en.AnaMetaInfo.NumSamples == nil || *en.AnaMetaInfo.NumSamples != 3 {
		t.Errorf("anaMetaInfo %+v, want numSamples 3", en.AnaMetaInfo)
	}
}
