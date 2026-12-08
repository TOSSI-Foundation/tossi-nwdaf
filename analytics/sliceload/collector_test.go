// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// testSUPI is a synthetic test identity (internal/testids): the tests check it never leaves the
// collector.
var testSUPI = testids.SUPI(901)

var t0 = time.Date(2026, 10, 24, 15, 0, 0, 0, time.UTC)

const (
	smf1    = "http://10.0.0.21:29502"
	smf2    = "http://10.0.0.22:29502"
	smfType = "SMF"
)

func sd(s string) *string { return &s }

var (
	sliceA = gen.Snssai{Sst: 1, Sd: sd("010203")}
	sliceB = gen.Snssai{Sst: 2}
)

// fakeSMF records requests; created/renew/unsub decide the answers.
type fakeSMF struct {
	mu        sync.Mutex
	creates   []gen.NsmfEventExposure
	roots     []string
	renews    []string
	unsubs    []string
	next      int
	createErr error
	renewErr  error
	unserved  bool
	expiry    time.Duration // the expiry the SMF grants; 0: none in the 201
	during    func(req gen.NsmfEventExposure)
}

func (f *fakeSMF) SmfSubscribe(_ context.Context, root string, req gen.NsmfEventExposure) (*consumer.SmfCreated, error) {
	f.mu.Lock()
	f.creates, f.roots = append(f.creates, req), append(f.roots, root)
	err, during := f.createErr, f.during
	f.next++
	uri := fmt.Sprintf("%s/nsmf-event-exposure/v1/subscriptions/%d", root, f.next)
	unserved, grant := f.unserved, f.expiry
	f.mu.Unlock()
	if during != nil {
		during(req) // notifications sent before the 201 is read
	}
	if err != nil {
		return nil, err
	}
	res := &consumer.SmfCreated{URI: uri}
	if grant > 0 {
		res.Expiry = req.Expiry.Add(-grant)
	}
	if unserved {
		res.Unserved = []gen.SmfEvent{gen.SmfEventPDUSESEST}
	}
	return res, nil
}

func (f *fakeSMF) SmfRenew(_ context.Context, uri string, req gen.NsmfEventExposure) (consumer.Renewed, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renews = append(f.renews, uri)
	if f.renewErr != nil {
		return consumer.Renewed{}, f.renewErr
	}
	return consumer.Renewed{Expiry: *req.Expiry}, nil
}

func (f *fakeSMF) SmfUnsubscribe(_ context.Context, uri string) ([]interop.Deviation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unsubs = append(f.unsubs, uri)
	return nil, nil
}

// producers is a settable SMF list.
type producers struct {
	mu   sync.Mutex
	smfs []nfctx.Producer
}

func (p *producers) Producers(nfType string) []nfctx.Producer {
	p.mu.Lock()
	defer p.mu.Unlock()
	if nfType != smfType {
		return nil
	}
	return append([]nfctx.Producer(nil), p.smfs...)
}

func (p *producers) set(roots ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.smfs = nil
	for i, r := range roots {
		p.smfs = append(p.smfs, nfctx.Producer{NfInstanceID: fmt.Sprintf("smf-%d", i), NfType: smfType, APIRoot: r})
	}
}

type recorder struct {
	mu     sync.Mutex
	subs   int
	events map[string]int
}

func (r *recorder) SetSliceSubscriptions(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.subs = n
}

func (r *recorder) ObserveSliceEvent(event, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.events == nil {
		r.events = map[string]int{}
	}
	r.events[event+"|"+result]++
}

type fixture struct {
	c    *Collector
	smf  *fakeSMF
	prod *producers
	clk  *clock.Manual
	rec  *recorder
	ids  int
}

func newFixture(t *testing.T, roots ...string) *fixture {
	t.Helper()
	f := &fixture{smf: &fakeSMF{}, prod: &producers{}, clk: clock.NewManual(t0), rec: &recorder{}}
	f.prod.set(roots...)
	f.c = New(Options{
		Slices: []Slice{{Snssai: sliceA, Capacity: 10}, {Snssai: sliceB, Capacity: 4}}, Producers: f.prod, SMF: f.smf,
		NfInstanceID: "72874f82-aeb4-5e55-82b9-4707e6c33e61", CallbackRoot: "http://nwdaf:29520/nnwdaf-callback/v1",
		RequestedExpiry: time.Hour, SampleInterval: 10 * time.Second, Clock: f.clk, Recorder: f.rec,
		NewID: func() string { f.ids++; return fmt.Sprintf("corr-%d", f.ids) },
	})
	return f
}

// pass runs one collector pass at the clock's time.
func (f *fixture) pass() { f.c.pass(context.Background(), f.clk.Now()) }

func (f *fixture) step(d time.Duration) {
	f.clk.Advance(d)
	f.pass()
}

// corrOf returns the correlation ID of the SMF subscription for slice s at root.
func (f *fixture) corrOf(t *testing.T, s gen.Snssai, root string) string {
	t.Helper()
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	for _, tr := range f.c.trackers {
		if Key(f.c.o.Slices[tr.slice].Snssai) == Key(s) && tr.apiRoot == root {
			return tr.corrID
		}
	}
	t.Fatalf("no subscription for %s at %s", Key(s), root)
	return ""
}

func events(evs ...gen.SmfEvent) gen.NsmfEventExposureNotification {
	n := gen.NsmfEventExposureNotification{}
	for i, ev := range evs {
		supi := testSUPI
		n.EventNotifs = append(n.EventNotifs, gen.NsmfEventNotification{Event: ev, TimeStamp: t0, Supi: &supi, PduSeId: ptr(i + 1)})
	}
	return n
}

func ptr[T any](v T) *T { return &v }

func (f *fixture) notify(t *testing.T, corr string, n gen.NsmfEventExposureNotification) {
	t.Helper()
	if pd := f.c.Notification(context.Background(), corr, n); pd != nil {
		t.Fatalf("notification for %s: %+v", corr, *pd)
	}
}

func lastSample(t *testing.T, c *Collector, i int) (Sample, bool) {
	t.Helper()
	ss := c.Samples(i)
	if len(ss) == 0 {
		return Sample{}, false
	}
	return ss[len(ss)-1], true
}

const est, rel = gen.SmfEventPDUSESEST, gen.SmfEventPDUSESREL

// TestSubscriptionRequests: one subscription per (SMF, configured slice), for EST and REL
// of any UE, with the slice filter, the immediate report and the requested expiry.
func TestSubscriptionRequests(t *testing.T) {
	f := newFixture(t, smf1, smf2)
	f.pass()
	if len(f.smf.creates) != 4 {
		t.Fatalf("%d subscriptions, want 2 SMFs × 2 slices", len(f.smf.creates))
	}
	seen := map[string]bool{}
	for i, req := range f.smf.creates {
		seen[f.smf.roots[i]+" "+Key(*req.Snssai)] = true
		if len(req.EventSubs) != 2 || req.EventSubs[0].Event != est || req.EventSubs[1].Event != rel {
			t.Errorf("events %+v", req.EventSubs)
		}
		if req.AnyUeInd == nil || !*req.AnyUeInd || req.ImmeRep == nil || !*req.ImmeRep || req.Supi != nil {
			t.Errorf("request %d not for any UE with ImmeRep", i)
		}
		if !strings.HasPrefix(req.NotifUri, "http://nwdaf:29520/nnwdaf-callback/v1/smf-slice-events/corr-") ||
			!strings.HasSuffix(req.NotifUri, "/"+req.NotifId) {
			t.Errorf("notifUri %s notifId %s", req.NotifUri, req.NotifId)
		}
		if req.Expiry == nil || !req.Expiry.Equal(t0.Add(time.Hour)) {
			t.Errorf("expiry %v", req.Expiry)
		}
		b, err := json.Marshal(req)
		if err != nil || !strings.Contains(string(b), `"supportedFeatures"`) {
			t.Errorf("body %s %v", b, err)
		}
	}
	for _, want := range []string{smf1 + " 1-010203", smf1 + " 2", smf2 + " 1-010203", smf2 + " 2"} {
		if !seen[want] {
			t.Errorf("no subscription %s (%v)", want, seen)
		}
	}
	if f.rec.subs != 4 {
		t.Errorf("gauge %d", f.rec.subs)
	}
}

// TestCountsAndSamples: EST − REL per slice over the SMF instances; unknown (no sample)
// until every subscription of the slice has settled; a release never seen established is
// flagged, not counted below zero.
func TestCountsAndSamples(t *testing.T) {
	f := newFixture(t, smf1, smf2)
	f.pass()
	if _, ok := lastSample(t, f.c, 0); ok {
		t.Fatal("a sample before the immediate report has settled")
	}
	f.notify(t, f.corrOf(t, sliceA, smf1), events(est, est, est))
	f.notify(t, f.corrOf(t, sliceA, smf2), events(est))
	f.notify(t, f.corrOf(t, sliceB, smf1), events(est, rel))
	f.step(10 * time.Second)
	a, ok := lastSample(t, f.c, 0)
	if !ok || a.Sessions != 4 || a.SMFs != 2 || a.Inconsistent {
		t.Errorf("slice A %+v %t, want 4 sessions over 2 SMFs", a, ok)
	}
	if b, ok := lastSample(t, f.c, 1); !ok || b.Sessions != 0 || b.Inconsistent {
		t.Errorf("slice B %+v %t, want a measured 0", b, ok)
	}

	f.notify(t, f.corrOf(t, sliceA, smf1), events(rel))
	f.notify(t, f.corrOf(t, sliceB, smf2), events(rel)) // never established here
	f.step(10 * time.Second)
	if a, _ := lastSample(t, f.c, 0); a.Sessions != 3 {
		t.Errorf("slice A after a release: %+v", a)
	}
	if b, _ := lastSample(t, f.c, 1); b.Sessions != 0 || !b.Inconsistent {
		t.Errorf("slice B after an unmatched release: %+v", b)
	}
	if f.rec.events["PDU_SES_REL|unmatched"] != 1 || f.rec.events["PDU_SES_EST|counted"] != 5 {
		t.Errorf("event counts %v", f.rec.events)
	}

	// Other events are ignored; an unknown correlation ID ends the SMF subscription (404
	// SUBSCRIPTION_NOT_FOUND, the cause the SMF with Event Exposure support requires).
	f.notify(t, f.corrOf(t, sliceA, smf1), events(gen.SmfEventUEIPCH))
	pd := f.c.Notification(context.Background(), "corr-from-an-earlier-run", events(est))
	if pd == nil || *pd.Status != http.StatusNotFound || *pd.Cause != problem.SubscriptionNotFound {
		t.Errorf("unknown correlation ID: %+v", pd)
	}
}

// TestImmediateReportBeforeTheResponse: the SMF sends the immediate report after writing the
// 201, which may arrive before the NWDAF has read it; those events count.
func TestImmediateReportBeforeTheResponse(t *testing.T) {
	f := newFixture(t, smf1)
	f.smf.during = func(req gen.NsmfEventExposure) {
		if req.Snssai.Sd != nil && *req.Snssai.Sd == "010203" {
			f.notify(t, req.NotifId, events(est, est))
		}
	}
	f.pass()
	f.step(10 * time.Second)
	if a, ok := lastSample(t, f.c, 0); !ok || a.Sessions != 2 {
		t.Errorf("slice A %+v %t", a, ok)
	}
}

// TestRenewalAndRecreation: renewal by PUT keeps the subscription and its count; a 404 at
// renewal starts a new one (new correlation ID, count from the new immediate report); the
// old correlation ID is then unknown.
func TestRenewalAndRecreation(t *testing.T) {
	f := newFixture(t, smf1)
	f.pass()
	corr := f.corrOf(t, sliceA, smf1)
	f.notify(t, corr, events(est, est))
	f.step(40 * time.Minute) // past two thirds of the hour
	if len(f.smf.renews) != 2 || f.corrOf(t, sliceA, smf1) != corr {
		t.Fatalf("renewals %v", f.smf.renews)
	}
	if a, _ := lastSample(t, f.c, 0); a.Sessions != 2 {
		t.Errorf("count after renewal %+v", a)
	}

	f.smf.renewErr = &client.StatusError{Peer: smfType, Status: http.StatusNotFound}
	f.step(41 * time.Minute) // the next renewal: two thirds of the renewed hour
	fresh := f.corrOf(t, sliceA, smf1)
	if fresh == corr || len(f.smf.creates) != 4 {
		t.Fatalf("not recreated after 404: corr %s → %s, %d creates", corr, fresh, len(f.smf.creates))
	}
	if pd := f.c.Notification(context.Background(), corr, events(rel)); pd == nil {
		t.Error("the old correlation ID is still accepted")
	}
	if _, ok := lastSample(t, f.c, 0); ok && f.c.Samples(0)[len(f.c.Samples(0))-1].At.Equal(f.clk.Now()) {
		t.Error("a sample before the new subscription has settled")
	}
	f.notify(t, fresh, events(est))
	f.step(10 * time.Second)
	if a, _ := lastSample(t, f.c, 0); a.Sessions != 1 {
		t.Errorf("count after recreation %+v, want the new immediate report only", a)
	}
}

// TestGrantedExpiryAndExpiredWithoutRenewal: the SMF may grant a shorter expiry; a
// subscription past its expiry is recreated.
func TestGrantedExpiryAndExpiredWithoutRenewal(t *testing.T) {
	f := newFixture(t, smf1)
	f.smf.expiry = 30 * time.Minute // granted 30 min instead of 60
	f.smf.renewErr = errors.New("connection refused")
	f.pass()
	f.step(21 * time.Minute) // two thirds of 30 min: renewal attempted, fails
	if len(f.smf.renews) == 0 {
		t.Fatal("no renewal of the granted expiry")
	}
	f.smf.renewErr = nil
	f.smf.expiry = 0
	f.clk.Advance(10 * time.Minute) // past the granted expiry, no pass in between
	f.pass()
	if len(f.smf.creates) != 4 {
		t.Errorf("%d creates, want the expired subscriptions recreated", len(f.smf.creates))
	}
}

// TestSMFInventoryChanges: an SMF that leaves is unsubscribed and its slice is unknown while
// no SMF is followed; a new SMF is subscribed.
func TestSMFInventoryChanges(t *testing.T) {
	f := newFixture(t, smf1)
	f.pass()
	f.step(10 * time.Second)
	f.prod.set()
	f.step(10 * time.Second)
	if len(f.smf.unsubs) != 2 {
		t.Errorf("unsubscribed %v", f.smf.unsubs)
	}
	before := len(f.c.Samples(0))
	f.step(10 * time.Second)
	if len(f.c.Samples(0)) != before {
		t.Error("a sample while no SMF is followed (unknown, not 0)")
	}
	f.prod.set(smf2)
	f.step(10 * time.Second)
	if f.smf.roots[len(f.smf.roots)-1] != smf2 || f.rec.subs != 2 {
		t.Errorf("roots %v gauge %d", f.smf.roots, f.rec.subs)
	}
}

// TestFailuresBackOff: a failed subscribe is retried with a doubling delay; an SMF that does
// not negotiate PduSessionStatus (EST would never come) is unsubscribed and retried.
func TestFailuresBackOff(t *testing.T) {
	f := newFixture(t, smf1)
	f.smf.createErr = &client.StatusError{Peer: smfType, Status: http.StatusNotImplemented}
	f.pass()
	f.step(4 * time.Second)
	if len(f.smf.creates) != 2 {
		t.Fatalf("%d creates, want no retry before 5 s", len(f.smf.creates))
	}
	f.step(time.Second)
	f.step(9 * time.Second)
	if len(f.smf.creates) != 4 {
		t.Fatalf("%d creates, want one retry each after 5 s, none before 10 s more", len(f.smf.creates))
	}
	f.smf.createErr, f.smf.unserved = nil, true
	f.step(time.Second)
	if len(f.smf.unsubs) != 2 {
		t.Errorf("unserved PDU_SES_EST: unsubscribed %v", f.smf.unsubs)
	}
	if _, ok := lastSample(t, f.c, 0); ok {
		t.Error("a sample without a working subscription")
	}
}

// TestRunShutdownUnsubscribes: Run deletes every subscription when it ends.
func TestRunShutdownUnsubscribes(t *testing.T) {
	f := newFixture(t, smf1)
	ctx, cancel := context.WithCancel(context.Background())
	go f.c.Run(ctx)
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("not waiting")
	}
	cancel()
	<-f.c.Done()
	if len(f.smf.unsubs) != 2 || f.rec.subs != 0 {
		t.Errorf("unsubscribed %v, gauge %d", f.smf.unsubs, f.rec.subs)
	}
}

// TestNoSUPIOutsideTheCollector: the SUPI of the notifications reaches no
// log line, no metric label and no analytics result.
func TestNoSUPIOutsideTheCollector(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	saved := logger.ConsumerLog
	logger.ConsumerLog = zap.New(core).Sugar()
	t.Cleanup(func() { logger.ConsumerLog = saved })

	f := newFixture(t, smf1)
	f.pass()
	f.notify(t, f.corrOf(t, sliceA, smf1), events(est, est, rel))
	f.c.Notification(context.Background(), "unknown", events(est))
	f.step(10 * time.Second)
	f.smf.renewErr = &client.StatusError{Peer: smfType, Status: http.StatusNotFound}
	f.step(45 * time.Minute)

	res, err := NewEngine(f.c).Compute(queryAll(t0, f.clk.Now()))
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	all.Write(b)
	for _, e := range logs.All() {
		all.WriteString(e.Message)
		for _, fl := range e.Context {
			fmt.Fprint(&all, fl.Interface, fl.String)
		}
	}
	for k := range f.rec.events {
		all.WriteString(k)
	}
	if strings.Contains(all.String(), testSUPI[len("imsi-"):]) {
		t.Errorf("the SUPI left the collector:\n%s", all.String())
	}
	if logs.Len() == 0 {
		t.Error("no log captured: the check is vacuous")
	}
}
