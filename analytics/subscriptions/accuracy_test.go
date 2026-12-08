// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package subscriptions

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// predEngine is the fake NF_LOAD engine with predictions from one model.
type predEngine struct{ *fakeEngine }

func (predEngine) Predicts() bool { return true }
func (p predEngine) Predict(q analytics.Query) (analytics.Result, error) {
	r, err := p.Compute(q)
	r.Valid = q.Window
	r.Models = []analytics.ModelRef{{Key: "NF_LOAD/AMF/load_mean", Model: "hw-1", Horizon: q.Window.End.Sub(q.Window.Start)}}
	return r, err
}

// setTally is an accuracy source whose counts the test sets.
type setTally struct {
	mu   sync.Mutex
	n, c int
	refs []analytics.ModelRef
}

func (s *setTally) Tally(refs []analytics.ModelRef, _, _ time.Time) (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refs = refs
	return s.n, s.c
}

func (s *setTally) set(n, c int) {
	s.mu.Lock()
	s.n, s.c = n, c
	s.mu.Unlock()
}

func accuracyHarness(t *testing.T) (*harness, *setTally) {
	h := newHarness(t)
	acc := &setTally{}
	h.m = New(Options{
		Store: h.store.NBSubscriptions(), Engines: analytics.NewSet(predEngine{h.eng}), Notifier: h.notif, Clock: h.clk,
		NewID: func() string { return fmt.Sprintf("sub-acc-%d", h.ids.Add(1)) }, EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute,
		ImmediateWindow: time.Minute, MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1,
		MaxConsecutiveFailures: 2, Accuracy: acc,
	})
	return h, acc
}

var accuracyFeature = `, "supportedFeatures": "` + features.Of(analytics.FeatureAnalyticsAccuracy).String() + `"`

const predEvent = `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "nfTypes": ["AMF"],
	"extraReportReq": {"offsetPeriod": 900}, "accuReq": {"accuDevThr": 70, "minNum": 5}}`

// predEventWith is predEvent with its accuReq and extra event attributes replaced.
func predEventWith(accuReq, extra string) string {
	return `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "nfTypes": ["AMF"],
	"extraReportReq": {"offsetPeriod": 900}, "accuReq": ` + accuReq + extra + `}`
}

// TestAccuracyRequestChecks: accuReq needs the AnalyticsAccuracy feature (47) and predictions;
// the parts not provided are refused, not ignored; accuPeriod must be positive and at least the
// minimum period; pauseFlg and resumeFlg are for an update, never together.
func TestAccuracyRequestChecks(t *testing.T) {
	h, _ := accuracyHarness(t)
	for _, c := range []struct{ name, events, extra string }{
		{"without the feature", predEvent, ""},
		{"statistics", `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "accuReq": {"minNum": 5}}`, accuracyFeature},
		{"accuPeriod 0", predEventWith(`{"accuPeriod": 0}`, ""), accuracyFeature},
		{"accuPeriod below the minimum period", predEventWith(`{"accuPeriod": 5}`, ""), accuracyFeature},
		{"updated analytics", predEventWith(`{"updatedAnaFlg": true}`, ""), accuracyFeature},
		{"pauseFlg at creation", predEventWith(`{"minNum": 5}`, `, "pauseFlg": true`), accuracyFeature},
		{"resumeFlg at creation", predEventWith(`{"minNum": 5}`, `, "resumeFlg": true`), accuracyFeature},
		{"pauseFlg with resumeFlg", predEventWith(`{"minNum": 5}`, `, "pauseFlg": true, "resumeFlg": true`), accuracyFeature},
	} {
		if _, _, pd := h.m.CreateRaw(context.Background(), body(c.events, c.extra)); pd == nil || pd.Status == nil || *pd.Status != 400 {
			t.Errorf("%s: accepted (%+v)", c.name, pd)
		}
	}
	id, created := h.create(body(predEvent, accuracyFeature))
	if created.SupportedFeatures == nil || *created.SupportedFeatures != features.Of(analytics.FeatureAnalyticsAccuracy).String() {
		t.Errorf("negotiated %v", created.SupportedFeatures)
	}
	h.create(body(predEventWith(`{"accuPeriod": 120, "minNum": 5}`, ""), accuracyFeature))
	for _, c := range []struct{ name, events string }{
		{"pause of statistics", `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "pauseFlg": true}`},
		{"pauseFlg with resumeFlg", predEventWith(`{"minNum": 5}`, `, "pauseFlg": true, "resumeFlg": true`)},
	} {
		if _, pd := h.m.UpdateRaw(context.Background(), id, body(c.events, accuracyFeature)); pd == nil || pd.Status == nil || *pd.Status != 400 {
			t.Errorf("update, %s: accepted (%+v)", c.name, pd)
		}
	}
	// Without accuDevThr (no accuReq at all): the consumer's own decision (TS 23.288 clause
	// 6.2D.2 step 6).
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(predEventWith(`{"minNum": 5}`, `, "pauseFlg": true`), accuracyFeature)); pd != nil {
		t.Errorf("pause without accuDevThr refused: %s", deref(pd.Detail))
	}
	noAccu := `{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "nfTypes": ["AMF"], "extraReportReq": {"offsetPeriod": 900}, "pauseFlg": true}`
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(noAccu, accuracyFeature)); pd != nil {
		t.Errorf("pause without accuReq refused: %s", deref(pd.Detail))
	}
}

// reportOf advances one minute and returns the event notifications of the n-th notification.
func reportOf(t *testing.T, h *harness, n int) []gen.EventNotification {
	t.Helper()
	h.tick(time.Minute)
	h.waitNotifications(n)
	return *h.notif.last()[0].EventNotifications
}

// quiet advances d and checks that no notification follows.
func quiet(t *testing.T, h *harness, d time.Duration, have int) {
	t.Helper()
	h.tick(d)
	time.Sleep(50 * time.Millisecond)
	if got := h.notif.count(); got != have {
		t.Fatalf("%d notifications, want %d: %+v", got, have, h.notif.last())
	}
}

// TestAccuracyInNotifications: no accuInfo while fewer than minNum predictions were judged; then
// accuInfo with each prediction; below accuDevThr the output is withheld and the NWDAF sends
// pauseInd once (TS 23.288 clause 6.2D.2 step 5); back above, the output returns with resumeInd
// (step 7). No consumer flag is needed for either.
func TestAccuracyInNotifications(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.run()
	h.create(body(predEvent, accuracyFeature))
	report := func(n int) gen.EventNotification {
		t.Helper()
		ens := reportOf(t, h, n)
		if len(ens) != 1 {
			t.Fatalf("notifications %+v", ens)
		}
		return ens[0]
	}
	acc.set(4, 4)
	if en := report(1); en.AccuInfo != nil || en.NfLoadLevelInfos == nil {
		t.Fatalf("below minNum: %+v", en)
	}
	acc.set(10, 9)
	en := report(2)
	if en.AccuInfo == nil || en.AccuInfo.AccuracyVal != 90 || *en.AccuInfo.AnaAccuInd != gen.MEET || en.NfLoadLevelInfos == nil || en.PauseInd != nil {
		t.Fatalf("meeting: %+v", en)
	}
	if acc.refs[0].Key != "NF_LOAD/AMF/load_mean" {
		t.Errorf("models asked %+v", acc.refs)
	}
	acc.set(10, 5)
	en = report(3)
	if en.AccuInfo == nil || *en.AccuInfo.AnaAccuInd != gen.NOTMEET || en.NfLoadLevelInfos != nil || en.PauseInd == nil || !*en.PauseInd {
		t.Fatalf("not meeting: %+v", en)
	}
	en = report(4)
	if en.PauseInd != nil || en.NfLoadLevelInfos != nil {
		t.Fatalf("pauseInd repeated or output sent: %+v", en)
	}
	acc.set(10, 8)
	en = report(5)
	if en.ResumeInd == nil || !*en.ResumeInd || en.NfLoadLevelInfos == nil || en.AccuInfo.AccuracyVal != 80 {
		t.Fatalf("resumed: %+v", en)
	}
	if en = report(6); en.ResumeInd != nil {
		t.Fatalf("resumeInd repeated: %+v", en)
	}
}

// TestAccuracyPeriod: with accuPeriod the accuracy goes in separate accuracy-only notifications
// every accuPeriod (TS 29.520 V18.15.0 Table 5.1.6.2.88-1; TS 23.288 clause 6.2D.2 step 4c), not
// with the analytics; none before the first prediction; a pauseInd notification carries the
// accuracy of its pass, so no second accuracy notification is added.
func TestAccuracyPeriod(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.run()
	h.create(body(predEventWith(`{"accuPeriod": 30, "accuDevThr": 70, "minNum": 5}`, ""), accuracyFeature))
	acc.set(10, 9)
	quiet(t, h, 30*time.Second, 0) // accuracy due, but no prediction yet: nothing to report
	h.tick(30 * time.Second)       // t=60: the prediction and the accuracy notification
	h.waitNotifications(1)
	ens := *h.notif.last()[0].EventNotifications
	if len(ens) != 2 || ens[0].NfLoadLevelInfos == nil || ens[0].AccuInfo != nil ||
		ens[1].NfLoadLevelInfos != nil || ens[1].AccuInfo == nil || ens[1].AccuInfo.AccuracyVal != 90 {
		t.Fatalf("t=60: %+v", ens)
	}
	h.tick(30 * time.Second) // t=90: accuracy only
	h.waitNotifications(2)
	ens = *h.notif.last()[0].EventNotifications
	if len(ens) != 1 || ens[0].NfLoadLevelInfos != nil || ens[0].AccuInfo == nil || ens[0].Event != gen.NwdafEventNFLOAD {
		t.Fatalf("t=90: %+v", ens)
	}
	acc.set(10, 5)
	h.tick(30 * time.Second) // t=120: below accuDevThr: output withheld, pauseInd, one accuracy only
	h.waitNotifications(3)
	ens = *h.notif.last()[0].EventNotifications
	if len(ens) != 1 || ens[0].NfLoadLevelInfos != nil || ens[0].PauseInd == nil || ens[0].AccuInfo == nil ||
		*ens[0].AccuInfo.AnaAccuInd != gen.NOTMEET {
		t.Fatalf("t=120: %+v", ens)
	}
	h.tick(30 * time.Second) // t=150: the periodic accuracy only
	h.waitNotifications(4)
	if ens = *h.notif.last()[0].EventNotifications; len(ens) != 1 || ens[0].PauseInd != nil || ens[0].AccuInfo == nil {
		t.Fatalf("t=150: %+v", ens)
	}
	h.tick(30 * time.Second) // t=180: the output withheld again without a second pauseInd; the periodic accuracy only
	h.waitNotifications(5)
	if ens = *h.notif.last()[0].EventNotifications; len(ens) != 1 || ens[0].PauseInd != nil || ens[0].NfLoadLevelInfos != nil || ens[0].AccuInfo == nil {
		t.Fatalf("t=180: %+v", ens)
	}
}

// TestConsumerPause: pauseFlg in an update without accuDevThr stops the event's analytics
// (TS 23.288 clause 6.2D.2 step 6) and holds across a restart (it is in the stored request);
// resumeFlg in a later update brings them back (step 8).
func TestConsumerPause(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.run()
	ev := predEventWith(`{"minNum": 5}`, "")
	id, _ := h.create(body(ev, accuracyFeature))
	acc.set(10, 9)
	if ens := reportOf(t, h, 1); ens[0].NfLoadLevelInfos == nil || ens[0].AccuInfo == nil {
		t.Fatalf("before the pause: %+v", ens)
	}
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(predEventWith(`{"minNum": 5}`, `, "pauseFlg": true`), accuracyFeature)); pd != nil {
		t.Fatalf("pause: %s", deref(pd.Detail))
	}
	quiet(t, h, time.Minute, 1)
	quiet(t, h, time.Minute, 1)

	// Restart on the same store: still paused.
	h.stop()
	<-h.m.Done()
	h.m = New(Options{
		Store: h.store.NBSubscriptions(), Engines: analytics.NewSet(predEngine{h.eng}), Notifier: h.notif, Clock: h.clk,
		NewID: func() string { return fmt.Sprintf("sub-acc-r%d", h.ids.Add(1)) }, EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute,
		ImmediateWindow: time.Minute, MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1,
		MaxConsecutiveFailures: 2, Accuracy: acc,
	})
	h.run()
	quiet(t, h, time.Minute, 1)

	if _, pd := h.m.UpdateRaw(context.Background(), id, body(predEventWith(`{"minNum": 5}`, `, "resumeFlg": true`), accuracyFeature)); pd != nil {
		t.Fatalf("resume: %s", deref(pd.Detail))
	}
	if ens := reportOf(t, h, 2); ens[0].NfLoadLevelInfos == nil || ens[0].ResumeInd != nil {
		t.Fatalf("after the resume: %+v", ens)
	}
}

// TestConsumerPauseResumeAdvice: while the consumer has the event paused and the accuracy meets
// accuDevThr again, the NWDAF sends resumeInd once in an accuracy-only notification (TS 23.288
// clause 6.2D.2 step 7); the analytics stay paused until the consumer's resumeFlg (step 8).
func TestConsumerPauseResumeAdvice(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.run()
	id, _ := h.create(body(predEvent, accuracyFeature))
	acc.set(10, 5)
	if ens := reportOf(t, h, 1); ens[0].PauseInd == nil || ens[0].NfLoadLevelInfos != nil {
		t.Fatalf("NWDAF pause: %+v", ens)
	}
	paused := predEventWith(`{"accuDevThr": 70, "minNum": 5}`, `, "pauseFlg": true`)
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(paused, accuracyFeature)); pd != nil {
		t.Fatalf("pause: %s", deref(pd.Detail))
	}
	quiet(t, h, time.Minute, 1)
	acc.set(10, 9)
	ens := reportOf(t, h, 2)
	if len(ens) != 1 || ens[0].ResumeInd == nil || !*ens[0].ResumeInd || ens[0].NfLoadLevelInfos != nil ||
		ens[0].AccuInfo == nil || *ens[0].AccuInfo.AnaAccuInd != gen.MEET {
		t.Fatalf("advice: %+v", ens)
	}
	quiet(t, h, time.Minute, 2) // not repeated, still paused
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(predEventWith(`{"accuDevThr": 70, "minNum": 5}`, `, "resumeFlg": true`), accuracyFeature)); pd != nil {
		t.Fatalf("resume: %s", deref(pd.Detail))
	}
	if ens = reportOf(t, h, 3); ens[0].NfLoadLevelInfos == nil || ens[0].AccuInfo == nil || ens[0].ResumeInd != nil {
		t.Fatalf("after the resume: %+v", ens)
	}
}

// TestAccuracyIndicationsWithoutCrossing: on a threshold event the accuracy indications do not
// wait for a new crossing: pauseInd when the accuracy drops below accuDevThr, resumeInd when it
// meets it again; and resumeInd advice for a consumer-paused threshold event.
func TestAccuracyIndicationsWithoutCrossing(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.eng.set(60)
	h.run()
	thr := `{"event": "NF_LOAD", "notificationMethod": "THRESHOLD", "nfLoadLvlThds": [{"nfLoadLevel": 50}], "nfTypes": ["AMF"],
	"extraReportReq": {"offsetPeriod": 900}, "accuReq": {"accuDevThr": 70, "minNum": 5}`
	id, _ := h.create(body(thr+`}`, accuracyFeature))
	acc.set(10, 9)
	step := func(n int) gen.EventNotification {
		t.Helper()
		h.tick(30 * time.Second)
		h.waitNotifications(n)
		ens := *h.notif.last()[0].EventNotifications
		if len(ens) != 1 {
			t.Fatalf("notifications %+v", ens)
		}
		return ens[0]
	}
	if en := step(1); en.NfLoadLevelInfos == nil || en.PauseInd != nil {
		t.Fatalf("the crossing: %+v", en)
	}
	quiet(t, h, 30*time.Second, 1) // still above, meeting: nothing
	acc.set(10, 5)
	if en := step(2); en.PauseInd == nil || en.NfLoadLevelInfos != nil || en.AccuInfo == nil {
		t.Fatalf("pauseInd without a crossing: %+v", en)
	}
	quiet(t, h, 30*time.Second, 2)
	acc.set(10, 8)
	if en := step(3); en.ResumeInd == nil || en.NfLoadLevelInfos != nil {
		t.Fatalf("resumeInd without a crossing: %+v", en)
	}

	// Consumer-paused: the crossing after the update is withheld; the advice follows without one.
	acc.set(10, 5)
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(thr+`, "pauseFlg": true}`, accuracyFeature)); pd != nil {
		t.Fatalf("pause: %s", deref(pd.Detail))
	}
	quiet(t, h, 30*time.Second, 3)
	quiet(t, h, 30*time.Second, 3)
	acc.set(10, 9)
	if en := step(4); en.ResumeInd == nil || en.NfLoadLevelInfos != nil {
		t.Fatalf("advice without a crossing: %+v", en)
	}
	quiet(t, h, 30*time.Second, 4)
}

// TestResumeWhenAccuracyUnknown: after pauseInd, analytics sent again because the accuracy is no
// longer known (too few judged predictions of the models in use) carry resumeInd.
func TestResumeWhenAccuracyUnknown(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.run()
	h.create(body(predEvent, accuracyFeature))
	acc.set(10, 5)
	if ens := reportOf(t, h, 1); ens[0].PauseInd == nil {
		t.Fatalf("pauseInd: %+v", ens)
	}
	acc.set(2, 1)
	if ens := reportOf(t, h, 2); ens[0].NfLoadLevelInfos == nil || ens[0].ResumeInd == nil || !*ens[0].ResumeInd {
		t.Fatalf("analytics again without resumeInd: %+v", ens)
	}
}

// TestAccuracyStateSurvivesRestartAndUpdate: a pauseInd delivered before a restart is neither
// repeated after it nor left without its resumeInd; the same holds across an update that keeps
// the event (the state is in the stored record).
func TestAccuracyStateSurvivesRestartAndUpdate(t *testing.T) {
	h, acc := accuracyHarness(t)
	h.run()
	id, _ := h.create(body(predEvent, accuracyFeature))
	acc.set(10, 5)
	if ens := reportOf(t, h, 1); ens[0].PauseInd == nil {
		t.Fatalf("pauseInd: %+v", ens)
	}
	h.stop()
	<-h.m.Done()
	h.m = New(Options{
		Store: h.store.NBSubscriptions(), Engines: analytics.NewSet(predEngine{h.eng}), Notifier: h.notif, Clock: h.clk,
		NewID: func() string { return fmt.Sprintf("sub-acc-r%d", h.ids.Add(1)) }, EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute,
		ImmediateWindow: time.Minute, MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1,
		MaxConsecutiveFailures: 2, Accuracy: acc,
	})
	h.run()
	quiet(t, h, time.Minute, 1) // the first evaluation after a restart is one period after the reload
	if ens := reportOf(t, h, 2); ens[0].PauseInd != nil || ens[0].NfLoadLevelInfos != nil || ens[0].AccuInfo == nil {
		t.Fatalf("after the restart, still below: %+v", ens)
	}
	if _, pd := h.m.UpdateRaw(context.Background(), id, body(predEvent, accuracyFeature)); pd != nil {
		t.Fatalf("update: %s", deref(pd.Detail))
	}
	if ens := reportOf(t, h, 3); ens[0].PauseInd != nil || ens[0].NfLoadLevelInfos != nil {
		t.Fatalf("after the update, still below: %+v", ens)
	}
	acc.set(10, 9)
	if ens := reportOf(t, h, 4); ens[0].ResumeInd == nil || !*ens[0].ResumeInd || ens[0].NfLoadLevelInfos == nil {
		t.Fatalf("resumeInd after the restart and the update: %+v", ens)
	}
}
