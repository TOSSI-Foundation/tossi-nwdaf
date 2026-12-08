// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mlmodelmonitor

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
)

var t0 = time.Date(2026, 11, 25, 14, 0, 0, 0, time.UTC)

const (
	key     = "NSI_LOAD_LEVEL/1-010203/sessions_mean"
	modelID = "hw-7"
)

type models map[int]InstalledModel

func (m models) InstalledByUID() map[int]InstalledModel { return m }

type acc struct {
	mu   sync.Mutex
	n, c int
}

func (a *acc) TallyModel(k, model string) (int, int, time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if k != key || model != modelID {
		return 0, 0, time.Time{}
	}
	return a.n, a.c, t0.Add(-time.Hour)
}

func (a *acc) set(n, c int) {
	a.mu.Lock()
	a.n, a.c = n, c
	a.mu.Unlock()
}

type sink struct {
	mu  sync.Mutex
	got []MLModelMonitorNotify
}

func (s *sink) NotifyMonitor(_ context.Context, uri string, b MLModelMonitorNotify) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, b)
	return nil
}

func (s *sink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}

func newService() (*Service, *acc, *sink, *clock.Manual) {
	a, out, clk := &acc{}, &sink{}, clock.NewManual(t0)
	s := New(Options{
		Models: models{7: {Key: key, ModelID: modelID}}, Accuracy: a, Notifier: out, Clock: clk,
		NewID: func() string { return "m1" }, MinEvaluated: 10, Root: "https://nwdaf:29520/nnwdaf-mlmodelmonitor/v1",
	})
	return s, a, out, clk
}

const sub = `{"modelIds": [7, 8], "notificationUri": "http://nwdaf-mtlf:8080/mlmodelmonitor-notify", "notifCorrId": "c1",
	"modelMetric": "ACCURACY", "accuThreshold": 60, "eventReportReq": {"repPeriod": 600}}`

func TestCreateChecks(t *testing.T) {
	s, _, _, _ := newService() //nolint:dogsled // only the service is used here
	for name, body := range map[string]string{
		"not JSON":              `[`,
		"no models":             `{"modelIds": [], "notificationUri": "http://a/b", "notifCorrId": "c"}`,
		"no URI":                `{"modelIds": [1], "notifCorrId": "c"}`,
		"other metric":          `{"modelIds": [1], "notificationUri": "http://a/b", "notifCorrId": "c", "modelMetric": "OTHER"}`,
		"threshold above 100":   `{"modelIds": [1], "notificationUri": "http://a/b", "notifCorrId": "c", "accuThreshold": 101}`,
		"ML event filter":       `{"modelIds": [1], "notificationUri": "http://a/b", "notifCorrId": "c", "mLEvent": "NF_LOAD"}`,
		"unsupported report":    `{"modelIds": [1], "notificationUri": "http://a/b", "notifCorrId": "c", "eventReportReq": {"immRep": true}}`,
		"period below a minute": `{"modelIds": [1], "notificationUri": "http://a/b", "notifCorrId": "c", "eventReportReq": {"repPeriod": 10}}`,
	} {
		if _, _, _, pd := s.Create([]byte(body)); pd == nil || pd.Status == nil || *pd.Status != 400 {
			t.Errorf("%s: accepted (%+v)", name, pd)
		}
	}
	id, loc, _, pd := s.Create([]byte(sub))
	if pd != nil || id != "m1" || loc != "https://nwdaf:29520/nnwdaf-mlmodelmonitor/v1/subscriptions/m1" {
		t.Fatalf("create: %s %s %+v", id, loc, pd)
	}
	if _, pd := s.Update("nope", []byte(sub)); pd == nil || *pd.Status != 404 {
		t.Errorf("update of an unknown subscription: %+v", pd)
	}
	if pd := s.Delete("m1"); pd != nil {
		t.Errorf("delete: %+v", pd)
	}
	if pd := s.Delete("m1"); pd == nil || *pd.Status != 404 {
		t.Errorf("second delete: %+v", pd)
	}
}

// TestNotifications: nothing before MinEvaluated predictions of a model were judged; then the
// accuracy every repPeriod, and at once when it stops (or starts again) meeting accuThreshold.
// Model 8 is not installed: it is left out.
func TestNotifications(t *testing.T) {
	s, a, out, clk := newService()
	if _, _, _, pd := s.Create([]byte(sub)); pd != nil {
		t.Fatal(pd)
	}
	ctx := context.Background()
	a.set(5, 5)
	s.Check(ctx, clk.Now())
	if out.count() != 0 {
		t.Fatal("notified below MinEvaluated")
	}
	a.set(20, 16)
	s.Check(ctx, clk.Now())
	if out.count() != 1 {
		t.Fatalf("%d notifications, want 1", out.count())
	}
	n := out.got[0]
	if n.NotifCorrID != "c1" || len(n.ModelAccuInfos) != 1 || n.ModelAccuInfos[0].ModelID != 7 || *n.ModelAccuInfos[0].MlModelAcc != 80 ||
		n.ModelAccuInfos[0].InferenceNum != nil || !*n.AccuMeetInd || n.ModelAccuInfos[0].MonitorInterval == nil {
		// inferenceNum omitted: this Accuracy cannot count inferences (no IntervalAccuracy)
		t.Fatalf("notification %+v", n)
	}
	clk.Advance(5 * time.Minute)
	s.Check(ctx, clk.Now())
	if out.count() != 1 {
		t.Fatal("notified before the period ended without a change")
	}
	a.set(20, 10) // 50 % < 60 %
	s.Check(ctx, clk.Now())
	if out.count() != 2 || *out.got[1].AccuMeetInd {
		t.Fatalf("drop below the threshold not notified at once: %+v", out.got)
	}
	clk.Advance(10 * time.Minute)
	s.Check(ctx, clk.Now())
	if out.count() != 3 {
		t.Fatalf("periodic notification missing: %d", out.count())
	}
}

func TestMonitoringDurationEnds(t *testing.T) {
	s, a, out, clk := newService()
	end := t0.Add(time.Hour).Format(time.RFC3339)
	if _, _, _, pd := s.Create([]byte(`{"modelIds": [7], "notificationUri": "http://a/b", "notifCorrId": "c", "eventReportReq": {"monDur": "` + end + `"}}`)); pd != nil {
		t.Fatal(pd)
	}
	a.set(20, 20)
	clk.Advance(2 * time.Hour)
	s.Check(context.Background(), clk.Now())
	if out.count() != 0 || len(s.subs) != 0 {
		t.Errorf("expired subscription kept: %d notifications, %d subscriptions", out.count(), len(s.subs))
	}
}

// TestSupportedFeaturesNone: TS 29.520 table 5.6.8-1 defines no feature of this API, so a
// consumer's suppFeat is answered with "0", not echoed (an echo would claim its features).
func TestSupportedFeaturesNone(t *testing.T) {
	s, _, _, _ := newService() //nolint:dogsled // only the service is used here
	body := `{"modelIds": [7], "notificationUri": "http://a/b", "notifCorrId": "c", "suppFeat": "f3"}`
	_, _, got, pd := s.Create([]byte(body))
	if pd != nil || got.SuppFeat == nil || *got.SuppFeat != "0" {
		t.Fatalf("create: %+v %+v", got, pd)
	}
	upd, pd := s.Update("m1", []byte(body))
	if pd != nil || upd.SuppFeat == nil || *upd.SuppFeat != "0" {
		t.Fatalf("update: %+v %+v", upd, pd)
	}
	_, _, got, _ = s.Create([]byte(`{"modelIds": [7], "notificationUri": "http://a/b", "notifCorrId": "c"}`)) //nolint:dogsled // only the body is checked
	if got.SuppFeat != nil {
		t.Errorf("suppFeat in the response without one in the request: %q", *got.SuppFeat)
	}
}

// TestMonitoringDurationRenewed: a consumer that renews its subscription with a later monDur
// (PUT) keeps it past the first monDur; one that stops renewing loses it at the last.
func TestMonitoringDurationRenewed(t *testing.T) {
	s, a, out, clk := newService()
	at := func(d time.Duration) string {
		return `{"modelIds": [7], "notificationUri": "http://a/b", "notifCorrId": "c", "eventReportReq": {"repPeriod": 600, "monDur": "` +
			clk.Now().Add(d).Format(time.RFC3339) + `"}}`
	}
	if _, _, _, pd := s.Create([]byte(at(time.Hour))); pd != nil {
		t.Fatal(pd)
	}
	a.set(20, 20)
	clk.Advance(50 * time.Minute)
	if _, pd := s.Update("m1", []byte(at(time.Hour))); pd != nil {
		t.Fatal(pd)
	}
	clk.Advance(20 * time.Minute) // past the first monDur, before the renewed one
	s.Check(context.Background(), clk.Now())
	if len(s.subs) != 1 || out.count() != 1 {
		t.Fatalf("renewed subscription: %d subscriptions, %d notifications", len(s.subs), out.count())
	}
	clk.Advance(41 * time.Minute) // past the renewed monDur
	s.Check(context.Background(), clk.Now())
	if len(s.subs) != 0 {
		t.Error("subscription kept after its renewed monDur")
	}
	if _, pd := s.Update("m1", []byte(at(time.Hour))); pd == nil || *pd.Status != 404 {
		t.Errorf("update after monDur: %+v, want 404 (the consumer subscribes again)", pd)
	}
}

type failing struct {
	sink
	down bool
}

func (f *failing) NotifyMonitor(ctx context.Context, uri string, b MLModelMonitorNotify) error {
	if f.down {
		return context.DeadlineExceeded
	}
	return f.sink.NotifyMonitor(ctx, uri, b)
}

// TestFailedNotificationSentNextPeriod: a notification the consumer did not take (here the
// change to "not met") is not retried at every check; the next periodic one carries the current
// accuracy, so the consumer learns it at most one repPeriod late.
func TestFailedNotificationSentNextPeriod(t *testing.T) {
	a, out, clk := &acc{}, &failing{}, clock.NewManual(t0)
	s := New(Options{
		Models: models{7: {Key: key, ModelID: modelID}}, Accuracy: a, Notifier: out, Clock: clk,
		NewID: func() string { return "m1" }, MinEvaluated: 10, Root: "https://nwdaf:29520/nnwdaf-mlmodelmonitor/v1",
	})
	if _, _, _, pd := s.Create([]byte(sub)); pd != nil {
		t.Fatal(pd)
	}
	ctx := context.Background()
	a.set(20, 16)
	s.Check(ctx, clk.Now())
	out.down = true
	a.set(20, 10) // not met: notified at once, but the consumer is down
	clk.Advance(time.Minute)
	s.Check(ctx, clk.Now())
	out.down = false
	clk.Advance(time.Minute)
	s.Check(ctx, clk.Now())
	if out.count() != 1 {
		t.Fatalf("%d notifications before the next period, want 1 (no retry at every check)", out.count())
	}
	clk.Advance(9 * time.Minute) // the period after the failed one
	s.Check(ctx, clk.Now())
	if out.count() != 2 || *out.got[1].AccuMeetInd {
		t.Fatalf("next periodic notification: %+v", out.got)
	}
}

// intervalAcc implements IntervalAccuracy: judged outcomes with their times, and an inference
// counter.
type intervalAcc struct {
	mu     sync.Mutex
	judged []struct {
		at time.Time
		ok bool
	}
	counter uint64
}

func (a *intervalAcc) TallyModel(string, string) (int, int, time.Time) { return 0, 0, time.Time{} }

func (a *intervalAcc) TallyModelBetween(k, model string, from, to time.Time) (int, int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	n, c := 0, 0
	for _, j := range a.judged {
		if k == key && model == modelID && !j.at.Before(from) && j.at.Before(to) {
			n++
			if j.ok {
				c++
			}
		}
	}
	return n, c
}

func (a *intervalAcc) Inferences(k, model string) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.counter
}

func (a *intervalAcc) add(at time.Time, correct, wrong int, inferences uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := 0; i < correct+wrong; i++ {
		a.judged = append(a.judged, struct {
			at time.Time
			ok bool
		}{at, i < correct})
	}
	a.counter += inferences
}

type failOnce struct {
	sink
	fail bool
}

func (f *failOnce) NotifyMonitor(ctx context.Context, uri string, b MLModelMonitorNotify) error {
	if f.fail {
		f.fail = false
		return context.DeadlineExceeded
	}
	return f.sink.NotifyMonitor(ctx, uri, b)
}

// TestInferenceNumPerInterval: inferenceNum is the number of inferences performed from the
// registration (InstalledModel.Since) to the first notification, then from one delivered
// notification to the next; mlModelAcc and monitorInterval cover the same interval; a failed
// notification keeps its interval for the next one; a uid that names another model starts a new
// interval at that model's registration.
func TestInferenceNumPerInterval(t *testing.T) {
	clk := clock.NewManual(t0)
	since := t0.Add(-time.Hour) // registered an hour ago
	a := &intervalAcc{}
	out := &failOnce{}
	m := models{7: {Key: key, ModelID: modelID, Since: since}}
	s := New(Options{Models: m, Accuracy: a, Notifier: out, Clock: clk, MinEvaluated: 10, NewID: func() string { return "m1" }})
	if _, _, _, pd := s.Create([]byte(sub)); pd != nil {
		t.Fatal(pd)
	}
	ctx := context.Background()
	a.add(since.Add(-time.Minute), 50, 0, 0) // judged before the registration: not in the interval
	a.add(t0.Add(-30*time.Minute), 8, 4, 40)
	s.Check(ctx, clk.Now())
	info := func(i int) MLModelAccuracyInfo { return out.got[i].ModelAccuInfos[0] }
	if out.count() != 1 || *info(0).InferenceNum != 40 || *info(0).MlModelAcc != 67 ||
		!info(0).MonitorInterval.StartTime.Equal(since) || !info(0).MonitorInterval.StopTime.Equal(t0) {
		t.Fatalf("first: %+v", out.got)
	}
	// The next interval: 25 more inferences, 10 judged (the failed delivery keeps the interval).
	clk.Advance(10 * time.Minute)
	a.add(clk.Now().Add(-time.Minute), 10, 0, 25)
	out.fail = true
	s.Check(ctx, clk.Now())
	if out.count() != 1 {
		t.Fatal("a failed notification was counted as delivered")
	}
	clk.Advance(10 * time.Minute)
	a.add(clk.Now().Add(-time.Minute), 0, 0, 5)
	s.Check(ctx, clk.Now())
	if out.count() != 2 || *info(1).InferenceNum != 30 || *info(1).MlModelAcc != 100 || !info(1).MonitorInterval.StartTime.Equal(t0) {
		t.Fatalf("second (after a failed one): %+v", out.got[1])
	}
	// The uid now names another model (a rebuilt MTLF registry): a new interval from its start.
	m[7] = InstalledModel{Key: key, ModelID: "other", Since: clk.Now()}
	clk.Advance(10 * time.Minute)
	s.Check(ctx, clk.Now())
	if out.count() != 2 {
		t.Fatalf("reported another model with the old interval: %+v", out.got)
	}
}
