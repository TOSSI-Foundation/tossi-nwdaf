// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodel"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodelmonitor"
)

// Model lifecycle safety: a model the MTLF retires must stop answering at once, not only at the
// NWDAF's next resubscription.

const (
	lcKey   = "NF_LOAD/AMF/load_mean"
	lcSub   = "s1" // the fake MTLF's subscription ID
	lcModel = "m-amf-lc-1"
	lcNF    = "AMF"
)

// evidence is the accuracy outcomes a Judge reads: (key, model) -> evaluated, correct.
type evidence struct {
	mu sync.Mutex
	m  map[string][2]int
}

func (e *evidence) set(evaluated, correct int) { // of lcModel
	e.mu.Lock()
	defer e.mu.Unlock()
	e.m[lcKey+"|"+lcModel] = [2]int{evaluated, correct}
}

// judge is a stand-in rule that drives the lifecycle state machine from set counts
// (accuracy.Insufficient with MinEvaluated 30 and threshold 50 %). It is not the runtime's
// rule: that is accuracy.Assess through service.localJudge, tested on judged predictions in
// service/judge_test.go and analytics/accuracy/lifecycle_evidence_test.go.
func (e *evidence) judge(key, model string) (bool, string) {
	e.mu.Lock()
	v := e.m[key+"|"+model]
	e.mu.Unlock()
	if accuracy.Insufficient(v[0], v[1], 30, 50) {
		return true, "accuracy below 50 %"
	}
	return false, ""
}

type lifecycle struct {
	// states persists across restart() (a shared memory store); reinst is the reinstatement
	// evidence rule; log captures the recorded predictions (shadow ones included).
	states store.ModelStates
	reinst func(key, modelID string, since time.Time) (bool, string)
	log    *captureLog
	t      *testing.T
	f      *fakeMTLF
	clk    *clock.Manual
	c      *mlmodel.Client
	rec    *countRecorder
	ev     *evidence
	pred   *forecast.Predictor
	stop   context.CancelFunc
}

// newLifecycle starts a client whose MTLF offers notifs; Resubscribe 30m as deployed.
func newLifecycle(t *testing.T) *lifecycle {
	t.Helper()
	f := newFakeMTLF(t)
	l := &lifecycle{
		t: t, f: f, clk: clock.NewManual(time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)),
		rec: &countRecorder{n: map[string]int{}}, ev: &evidence{m: map[string][2]int{}},
	}
	l.start(false)
	return l
}

func (l *lifecycle) start(judge bool) {
	l.t.Helper()
	hc, err := client.New(client.Options{Timeout: 5 * time.Second})
	if err != nil {
		l.t.Fatal(err)
	}
	o := mlmodel.Options{
		APIRoot: l.f.srv.URL, HTTP: hc, NotifURI: "http://nwdaf.example.org/notify", NFTypes: []gen.NFType{gen.NFTypeAMF},
		Resubscribe: 30 * time.Minute, Clock: l.clk, Recorder: l.rec,
	}
	if judge {
		o.Judge = l.ev.judge
	}
	o.States, o.Reinstatable = l.states, l.reinst
	l.c = mlmodel.New(o)
	ctx, cancel := context.WithCancel(context.Background())
	l.stop = cancel
	l.t.Cleanup(cancel)
	go l.c.Run(ctx)
	if _, ok := l.clk.WaitForTimer(5 * time.Second); !ok {
		l.t.Fatal("no first subscription")
	}
	mem := memory.New(memory.Options{Clock: l.clk})
	var pts []store.HistoryPoint
	for i := 1; i <= 3*1440; i++ {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: lcNF, store.SubjectNFInstanceID: "913a2f38-d92d-428b-8af2-15cba6eb8d7e"},
			Start: l.clk.Now().Add(-time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{loadMean: 20},
		})
	}
	if err := mem.History().Put(context.Background(), pts); err != nil {
		l.t.Fatal(err)
	}
	if l.log == nil {
		l.log = &captureLog{}
	}
	l.pred = forecast.New(forecast.Options{History: mem.History(), Clock: l.clk, Models: l.c, Log: l.log})
}

// restart is an NWDAF restart: a new client (no in-memory state), the same MTLF.
func (l *lifecycle) restart(judge bool) {
	l.t.Helper()
	l.stop()
	l.start(judge)
}

func (l *lifecycle) set(fn func()) {
	l.f.mu.Lock()
	defer l.f.mu.Unlock()
	fn()
}

// resubscribe fires the pending resubscription (as TestMLModelReconcile).
func (l *lifecycle) resubscribe() {
	l.t.Helper()
	d, ok := l.clk.WaitForTimer(5 * time.Second)
	if !ok {
		l.t.Fatal("Run is not waiting")
	}
	l.clk.Advance(d)
	if _, ok = l.clk.WaitForTimer(5 * time.Second); !ok {
		l.t.Fatal("Run did not come back")
	}
}

// advance moves the clock without reaching the pending resubscription.
func (l *lifecycle) advance(d time.Duration) { l.clk.Advance(d) }

func (l *lifecycle) notify(n ...mlmodel.MLEventNotif) {
	l.c.Notify(context.Background(), mlmodel.NwdafMLModelProvNotif{SubscriptionID: lcSub, EventNotifs: n})
}

// answers is the model the predictor answers lcKey with.
func (l *lifecycle) answers() string {
	l.t.Helper()
	out, err := l.pred.Predict(context.Background(), forecast.Request{
		Key: lcKey, Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: lcNF}, Value: loadMean,
		Window: analytics.Window{Start: l.clk.Now().Add(10 * time.Minute), End: l.clk.Now().Add(time.Hour)},
	})
	if err != nil {
		l.t.Fatal(err)
	}
	return out.Model
}

func (l *lifecycle) want(model string, why string) {
	l.t.Helper()
	if got := l.answers(); got != model {
		l.t.Fatalf("%s: answered with %s, want %s", why, got, model)
	}
}

// valid is n with validityPeriod [from, to].
func valid(n mlmodel.MLEventNotif, from, to time.Time) mlmodel.MLEventNotif {
	n.ValidityPeriod = &gen.TimeWindow{StartTime: from, StopTime: to}
	return n
}

// revocation is n as the MTLF revokes it: an empty validityPeriod (stopTime = startTime).
func revocation(n mlmodel.MLEventNotif, promoted time.Time) mlmodel.MLEventNotif {
	return valid(n, promoted, promoted)
}

func (l *lifecycle) model(id string, uid int) mlmodel.MLEventNotif {
	return withUID(l.f.add(goldenArtefact(l.t, lcKey, id), lcNF, "load_mean", ""), uid)
}

// TestStaleModelAfterRetirement shows the behaviour with an older MTLF (no validityPeriod, no
// revocation): after the retirement the model keeps answering until the next resubscription,
// 15 minutes later here (up to Resubscribe). With an MTLF that sends validityPeriod the revocation
// stops it at once, and when the revocation is lost the lease stops it at its end.
func TestStaleModelAfterRetirement(t *testing.T) {
	t.Run("old MTLF: stale until the next resubscription", func(t *testing.T) {
		l := newLifecycle(t)
		m := l.model(lcModel, 1)
		l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{m} })
		l.resubscribe()
		l.want(lcModel, "installed")
		// The MTLF retires it; it sends nothing (an older MTLF) and offers none.
		l.set(func() { l.f.notifs = nil })
		l.advance(15 * time.Minute)
		l.want(lcModel, "15 minutes after the retirement (reproduced)")
		l.resubscribe()
		l.want(forecast.ModelSeasonalNaive, "after the next resubscription")
	})
	t.Run("fixed: revocation stops it at once", func(t *testing.T) {
		l := newLifecycle(t)
		now := l.clk.Now()
		m := valid(l.model(lcModel, 1), now, now.Add(time.Hour))
		l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{m} })
		l.resubscribe()
		l.want(lcModel, "installed")
		l.set(func() { l.f.notifs = nil })
		l.notify(revocation(m, now)) // the MTLF's revocation: the same artefact, an empty validity period
		l.want(forecast.ModelSeasonalNaive, "right after the revocation")
		if l.rec.count("revoked") != 1 || len(l.c.Installed()) != 0 {
			t.Fatalf("revoked %d, installed %v", l.rec.count("revoked"), l.c.Installed())
		}
	})
	t.Run("fixed: revocation lost, the lease ends it", func(t *testing.T) {
		l := newLifecycle(t)
		now := l.clk.Now()
		m := valid(l.model(lcModel, 1), now, now.Add(40*time.Minute))
		l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{m} })
		l.resubscribe() // now + 30m: the 201 renews nothing (same lease end)
		l.set(func() { l.f.notifs = nil })
		// The revocation is lost; and the MTLF cannot be reached for the next resubscription.
		l.set(func() { l.f.status = 503 })
		l.advance(9 * time.Minute) // 39 min: still valid
		l.want(lcModel, "inside its validity period")
		l.advance(time.Minute) // 40 min: the lease ends, no resubscription has succeeded
		l.want(forecast.ModelSeasonalNaive, "at the end of the lease, MTLF unreachable")
		l.c.Enforce()
		if len(l.c.Installed()) != 0 || l.rec.count("expired") != 1 {
			t.Fatalf("after Enforce: installed %v, expired %d", l.c.Installed(), l.rec.count("expired"))
		}
	})
}

// TestModelRevocationIdempotent: duplicate revocations, a revocation of a model not installed,
// a renewal that arrives after the revocation (out of order) and a 201 that still offers the
// revoked artefact do not bring it back; a replacement is not touched by the old revocation.
func TestModelRevocationIdempotent(t *testing.T) {
	l := newLifecycle(t)
	now := l.clk.Now()
	m1 := l.model(lcModel, 1)
	renewal := valid(m1, now, now.Add(2*time.Hour)) // sent before the revocation, delivered after
	revocation := revocation(m1, now)
	l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{valid(m1, now, now.Add(time.Hour))} })
	l.resubscribe()
	l.want(lcModel, "installed")
	l.advance(time.Minute)
	l.notify(revocation)
	l.notify(revocation) // duplicate (retry)
	l.want(forecast.ModelSeasonalNaive, "revoked")
	l.notify(renewal) // older, out of order
	l.want(forecast.ModelSeasonalNaive, "renewal after the revocation")
	l.resubscribe() // an MTLF that still offers it (its index not updated yet)
	l.want(forecast.ModelSeasonalNaive, "201 offering the revoked artefact")
	// The replacement (a new artefact, higher modelUniqueId) installs; the old revocation,
	// delivered once more, does not touch it.
	m2 := valid(l.model("m-amf-lc-2", 2), l.clk.Now(), l.clk.Now().Add(time.Hour))
	l.notify(m2)
	l.want("m-amf-lc-2", "replacement")
	l.notify(revocation)
	l.want("m-amf-lc-2", "old revocation after the replacement")
	// An old notification (lower modelUniqueId, another artefact) after the newer activation.
	m0 := valid(l.model("m-amf-lc-0", 1), l.clk.Now(), l.clk.Now().Add(time.Hour))
	l.notify(m0)
	l.want("m-amf-lc-2", "older model notified after the newer one")
}

// captureLog records the predictions the predictor logs.
type captureLog struct {
	mu sync.Mutex
	rs []forecast.Record
}

func (c *captureLog) Record(r forecast.Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rs = append(c.rs, r)
}

func (c *captureLog) shadowOf(model string) (n int, paired bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	paired = true
	for _, r := range c.rs {
		if r.Shadow && r.Model == model {
			n++
			paired = paired && r.Base != nil
		}
	}
	return n, paired
}

func shaOfNotif(n mlmodel.MLEventNotif) string {
	u := *n.MLFileAddr.MLModelURL
	return u[len(u)-len(".json")-64 : len(u)-len(".json")]
}

func (l *lifecycle) stored(sha string) string {
	l.t.Helper()
	all, err := l.states.All(context.Background())
	if err != nil {
		l.t.Fatal(err)
	}
	for _, st := range all { // this AnLF's decision (not the operator's request)
		if st.SHA256 == sha && (st.By == "anlf" || st.By == "mtlf") {
			return st.State
		}
	}
	return ""
}

func (l *lifecycle) operator(sha, state string) {
	l.t.Helper()
	if err := l.states.Put(context.Background(), store.ModelState{SHA256: sha, Key: lcKey, State: state, At: l.clk.Now(), By: "ops-1"}); err != nil {
		l.t.Fatal(err)
	}
}

// newStatefulLifecycle: a client with a persisted state store and a controllable reinstatement
// rule (ok holds what the "fresh evidence" says).
func newStatefulLifecycle(t *testing.T, ok *bool) *lifecycle {
	t.Helper()
	f := newFakeMTLF(t)
	l := &lifecycle{
		t: t, f: f, clk: clock.NewManual(time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)),
		rec: &countRecorder{n: map[string]int{}}, ev: &evidence{m: map[string][2]int{}},
		states: memory.New(memory.Options{}).ModelStates(),
	}
	l.reinst = func(string, string, time.Time) (bool, string) { return *ok, "fresh evidence (test)" }
	l.start(true)
	return l
}

// TestSuspensionIsReversibleAndNeverReactivatedByNotifications: ACTIVE -> SUSPENDED on the
// AnLF's own evidence (the baseline answers at once, the artefact is kept and evaluated in shadow,
// paired with the baseline); 201s, renewals and duplicate notifications of it do not reactivate
// it; the suspension survives an NWDAF restart; an operator approval reinstates it only with fresh
// evidence and never over a newer active model.
func TestSuspensionIsReversibleAndNeverReactivatedByNotifications(t *testing.T) {
	ok := false
	l := newStatefulLifecycle(t, &ok)
	now := l.clk.Now()
	m := valid(l.model(lcModel, 1), now, now.Add(24*time.Hour))
	sha := shaOfNotif(m)
	l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{m} })
	l.resubscribe()
	l.want(lcModel, "installed")
	l.ev.set(30, 3)
	l.c.Enforce()
	l.want(forecast.ModelSeasonalNaive, "suspended: the baseline answers at once")
	if l.c.Held()[sha] != store.ModelSuspended || l.c.Shadow(lcKey) == nil {
		t.Fatalf("held %v", l.c.Held())
	}
	if n, paired := l.log.shadowOf(lcModel); n == 0 || !paired {
		t.Fatalf("shadow predictions %d, paired %v", n, paired)
	}
	l.c.SyncStates(context.Background())
	if l.stored(sha) != store.ModelSuspended {
		t.Fatalf("stored %q", l.stored(sha))
	}
	// Stale activations: a 201, a renewal, a duplicate.
	l.ev.set(0, 0) // the judge would not suspend now: still no reactivation
	l.resubscribe()
	l.notify(valid(m, now, now.Add(48*time.Hour)))
	l.notify(m)
	l.want(forecast.ModelSeasonalNaive, "re-offered while suspended")
	// NWDAF restart: the suspension is read back before the first 201.
	l.restart(true)
	l.want(forecast.ModelSeasonalNaive, "after a restart")
	if l.c.Held()[sha] != store.ModelSuspended || l.c.Shadow(lcKey) == nil {
		t.Fatalf("after a restart: held %v (the 201 brings the artefact back for shadow)", l.c.Held())
	}
	// Operator approval without sufficient fresh evidence: stays suspended.
	l.operator(sha, store.ModelReinstateApproved)
	l.c.SyncStates(context.Background())
	l.want(forecast.ModelSeasonalNaive, "approved, evidence not sufficient")
	// With fresh evidence: reinstated, and recorded.
	ok = true
	l.c.SyncStates(context.Background())
	l.want(lcModel, "approved with fresh evidence")
	l.c.SyncStates(context.Background())
	if l.stored(sha) != store.ModelReinstated || l.rec.count("reinstated") != 1 {
		t.Fatalf("stored %q, reinstated %d", l.stored(sha), l.rec.count("reinstated"))
	}
	// After a restart the reinstated model is served again (not held), once the MTLF offers it.
	l.restart(true)
	l.want(lcModel, "reinstated, after a restart")
	// A later suspension is not undone by the old approval.
	l.ev.set(30, 3)
	l.advance(2 * time.Hour)
	l.c.Enforce()
	l.c.SyncStates(context.Background())
	l.want(forecast.ModelSeasonalNaive, "suspended again; the earlier approval does not apply")
}

// TestReplacementWhileSuspendedAndOperatorRevocation: a replacement (another artefact, a higher
// modelUniqueId) becomes ACTIVE while the old one is suspended; an approval of the old one then
// does not replace the newer model; an operator revocation tombstones an artefact permanently,
// also across a restart; an MTLF revocation of a suspended artefact removes it.
func TestReplacementWhileSuspendedAndOperatorRevocation(t *testing.T) {
	ok := true
	l := newStatefulLifecycle(t, &ok)
	now := l.clk.Now()
	m1 := valid(l.model(lcModel, 1), now, now.Add(24*time.Hour))
	l.notify(m1)
	l.ev.set(30, 3)
	l.c.Enforce()
	m2 := valid(l.model("m-amf-lc-2", 2), now, now.Add(24*time.Hour))
	l.notify(m2)
	l.want("m-amf-lc-2", "replacement while the old one is suspended")
	l.operator(shaOfNotif(m1), store.ModelReinstateApproved)
	l.c.SyncStates(context.Background())
	l.want("m-amf-lc-2", "the old one approved: a newer model is active")
	// Operator revocation of the active replacement: dropped, the baseline answers; permanent.
	l.operator(shaOfNotif(m2), store.ModelRevoked)
	l.c.SyncStates(context.Background())
	l.want(forecast.ModelSeasonalNaive, "revoked by the operator")
	l.restart(true)
	l.notify(m2)
	l.want(forecast.ModelSeasonalNaive, "a revoked artefact after a restart")
	// The MTLF revokes the suspended one: it is no longer held.
	l.notify(revocation(m1, now))
	if _, held := l.c.Held()[shaOfNotif(m1)]; held {
		t.Fatal("a revoked artefact still held")
	}
}

// TestShadowCandidate: the operator asks for a candidate (validated at the MTLF, not promoted) to
// be evaluated in shadow: it is fetched by its SHA-256, predicted and recorded (paired) but not
// served; it becomes ACTIVE only when the MTLF offers it (a promotion there).
func TestShadowCandidate(t *testing.T) {
	ok := false
	l := newStatefulLifecycle(t, &ok)
	cand := withUID(l.f.add(goldenArtefact(t, lcKey, "m-amf-cand"), lcNF, "load_mean", ""), 7)
	l.operator(shaOfNotif(cand), store.ModelShadowRequested)
	l.c.SyncStates(context.Background())
	if l.c.Held()[shaOfNotif(cand)] != "SHADOW" {
		t.Fatalf("held %v", l.c.Held())
	}
	l.want(forecast.ModelSeasonalNaive, "a shadow candidate is not served")
	if n, paired := l.log.shadowOf("m-amf-cand"); n == 0 || !paired {
		t.Fatalf("shadow predictions %d paired %v", n, paired)
	}
	l.notify(valid(cand, l.clk.Now(), l.clk.Now().Add(time.Hour)))
	l.want("m-amf-cand", "offered by the MTLF (promoted there)")
}

// TestMTLFRestartRenewsLease: an MTLF restart while a model is active: its next 201 offers the
// same artefact with a new validity period; the model is kept (not reinstalled) and lives on to
// the renewed end.
func TestMTLFRestartRenewsLease(t *testing.T) {
	l := newLifecycle(t)
	now := l.clk.Now()
	m := l.model(lcModel, 1)
	l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{valid(m, now, now.Add(time.Hour))} })
	l.resubscribe() // +30m
	installs := l.rec.count("installed")
	l.set(func() { l.f.notifs = []mlmodel.MLEventNotif{valid(m, now, l.clk.Now().Add(2*time.Hour))} })
	l.resubscribe() // +60m: the old lease would end now; the renewed one has not
	if l.rec.count("installed") != installs || l.rec.count("unchanged") == 0 {
		t.Fatalf("installed %d (was %d), unchanged %d", l.rec.count("installed"), installs, l.rec.count("unchanged"))
	}
	l.want(lcModel, "after the renewed lease")
}

func (r *countRecorder) count(result string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n[result]
}

// ivAccuracy implements mlmodelmonitor.IntervalAccuracy: 40 judged (10 correct) and 123 inferences.
type ivAccuracy struct{}

func (ivAccuracy) TallyModel(string, string) (int, int, time.Time) { return 0, 0, time.Time{} }
func (ivAccuracy) TallyModelBetween(string, string, time.Time, time.Time) (int, int) {
	return 40, 10
}
func (ivAccuracy) Inferences(string, string) uint64 { return 123 }

type ivModels struct{ since time.Time }

func (m ivModels) InstalledByUID() map[int]mlmodelmonitor.InstalledModel {
	return map[int]mlmodelmonitor.InstalledModel{3: {Key: lcKey, ModelID: lcModel, Since: m.since}}
}

// TestLifecycleBodiesConformToRel18: the model lifecycle bodies validate against the Rel-18
// YAMLs: the AnLF's MLModelMonitorReg, an MLEventNotif with validityPeriod (the lease and the
// revocation), and an MLModelMonitorNotify with inferenceNum over the interval.
func TestLifecycleBodiesConformToRel18(t *testing.T) {
	reg, err := json.Marshal(mlmodel.MLModelMonitorReg{ConsumerID: "5a1c0b5e-1d2c-4f3a-9b8e-7d6c5b4a3f21", ModelID: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err = validate(schemaFor(t, mlMonFile, "MLModelMonitorReg"), reg); err != nil {
		t.Errorf("MLModelMonitorReg: %v\n%s", err, reg)
	}
	f := newFakeMTLF(t)
	now := time.Date(2026, 11, 28, 2, 48, 4, 0, time.UTC)
	n := valid(f.add(goldenArtefact(t, lcKey, lcModel), lcNF, "load_mean", ""), now.Add(-3*time.Hour), now)
	b, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if err = validate(schemaFor(t, mlProvFile, mlEventNotif), b); err != nil {
		t.Errorf("MLEventNotif with validityPeriod: %v\n%s", err, b)
	}
	out := &monSink{}
	clk := clock.NewManual(now)
	s := mlmodelmonitor.New(mlmodelmonitor.Options{
		Models: ivModels{since: now.Add(-time.Hour)}, Accuracy: ivAccuracy{},
		Notifier: out, Clock: clk, Root: "https://nwdaf.example.org:29520/nnwdaf-mlmodelmonitor/v1",
	})
	if _, _, _, pd := s.Create([]byte(`{"modelIds": [3], "notificationUri": "http://nwdaf-mtlf:8080/mlmodelmonitor-notify",
		"notifCorrId": "mtlf-1", "modelMetric": "ACCURACY", "accuThreshold": 50}`)); pd != nil {
		t.Fatalf("create: %+v", pd)
	}
	s.Check(context.Background(), clk.Now())
	if len(out.got) != 1 || out.got[0].ModelAccuInfos[0].InferenceNum == nil || *out.got[0].ModelAccuInfos[0].InferenceNum != 123 {
		t.Fatalf("notifications %+v", out.got)
	}
	if b, err = json.Marshal(out.got[0]); err != nil {
		t.Fatal(err)
	}
	if err = validate(schemaFor(t, mlMonFile, "MLModelMonitorNotify"), b); err != nil {
		t.Errorf("MLModelMonitorNotify: %v\n%s", err, b)
	}
}

// TestStaleNotificationsAfterTheKeyEmptied: uid 1 is replaced by uid 2, its
// revocation lost; uid 2 is revoked; a delayed notification of uid 1 (not tombstoned) arrives:
// it is older than uid 2, which the key has seen, and is not installed.
func TestStaleNotificationsAfterTheKeyEmptied(t *testing.T) {
	l := newLifecycle(t)
	now := l.clk.Now()
	m1 := valid(l.model(lcModel, 1), now, now.Add(time.Hour))
	m2 := valid(l.model("m-amf-lc-2", 2), now, now.Add(time.Hour))
	l.notify(m1)
	l.notify(m2)
	l.want("m-amf-lc-2", "replacement")
	l.notify(revocation(m2, now))
	l.want(forecast.ModelSeasonalNaive, "replacement revoked")
	l.notify(m1) // delayed, never revoked
	l.want(forecast.ModelSeasonalNaive, "an older model after the key emptied")
	if l.rec.count("stale") == 0 {
		t.Fatal("not counted as stale")
	}
}

// TestResubscriptionDoesNotReplaceANewerModel: while the 201 (offering uid 4) is
// answered, a notification installs uid 5; the 201's older model does not replace it.
func TestResubscriptionDoesNotReplaceANewerModel(t *testing.T) {
	l := newLifecycle(t)
	now := l.clk.Now()
	m4 := valid(l.model("m-amf-lc-4", 4), now, now.Add(3*time.Hour))
	m5 := valid(l.model("m-amf-lc-5", 5), now, now.Add(3*time.Hour))
	l.set(func() {
		l.f.notifs = []mlmodel.MLEventNotif{m4}
		l.f.onPost = func() { l.c.Install(context.Background(), []mlmodel.MLEventNotif{m5}) }
	})
	l.resubscribe()
	l.want("m-amf-lc-5", "after a 201 with an older model than one notified meanwhile")
	// A later 201 that offers only uid 4 (the MTLF's current model) is taken as current.
	l.set(func() { l.f.onPost = nil })
	l.resubscribe()
	l.want("m-amf-lc-4", "the MTLF's current model")
}

// TestValidityAgainstClockDifferences: an offered model whose validity period has
// already ended by this NWDAF's clock (a clock ahead of the MTLF's) is neither installed nor
// tombstoned, and installs once a period that has not ended comes; an empty period (a
// revocation) tombstones whatever the clocks; a notification without a validity period does not
// clear the lease of the installed model.
func TestValidityAgainstClockDifferences(t *testing.T) {
	l := newLifecycle(t)
	now := l.clk.Now()
	m := l.model(lcModel, 1)
	l.notify(valid(m, now.Add(-3*time.Hour), now.Add(-2*time.Hour))) // the MTLF two hours behind
	l.want(forecast.ModelSeasonalNaive, "ended by this clock")
	if l.rec.count("expired") != 1 || l.rec.count("revoked") != 0 {
		t.Fatalf("expired %d revoked %d", l.rec.count("expired"), l.rec.count("revoked"))
	}
	l.notify(valid(m, now, now.Add(time.Hour)))
	l.want(lcModel, "a period that has not ended: installed (not tombstoned)")
	bare := m
	bare.ValidityPeriod = nil
	l.notify(bare) // no validity period: the lease stays
	l.advance(time.Hour)
	l.want(forecast.ModelSeasonalNaive, "the lease kept by a notification without one")
	future := now.Add(48 * time.Hour)
	l.notify(revocation(m, future)) // an empty period, even "in the future" of this clock
	l.notify(valid(m, now, now.Add(72*time.Hour)))
	l.want(forecast.ModelSeasonalNaive, "an empty period revokes whatever the clocks")
}
