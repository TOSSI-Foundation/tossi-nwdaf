// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// A third producer kind, TEST_EE, defined only here: an in-memory producer behind the
// producerKind interface, run by the unchanged manager through newManager. It exercises the shared
// lifecycle (create, notifications, renewal, 404 at renewal, restart recovery with and without
// read-back, GONE, removal after the GONE retention, unsubscribe at shutdown) for a kind the
// manager has no code for. Logic level only: it says nothing about a real producer's API, and a
// production kind needs more than this file (see docs/all-nf-stage2-design.md §5).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

const (
	kindTest   store.Kind = "TEST_EE"
	testID                = "d1000000-0000-4000-8000-0000000000d1"
	testRoot              = "test://producer"
	testEvent             = "TEST_EVENT"
	testExpiry            = 10 * time.Minute
)

// teeSub is one subscription the in-memory producer holds.
type teeSub struct {
	corr, notifyURI string
	expiry          time.Time
}

// teeProducer is the in-memory producer of TEST_EE subscriptions, with a log of its calls.
type teeProducer struct {
	mu    sync.Mutex
	next  int
	subs  map[string]teeSub
	calls []string
}

func newTeeProducer() *teeProducer { return &teeProducer{subs: map[string]teeSub{}} }

func (p *teeProducer) record(call string) {
	p.mu.Lock()
	p.calls = append(p.calls, call)
	p.mu.Unlock()
}

func (p *teeProducer) log() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.calls)
}

func (p *teeProducer) held() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.subs)
}

func (p *teeProducer) drop(id string) {
	p.mu.Lock()
	delete(p.subs, id)
	p.mu.Unlock()
}

func notFound(op string) error {
	return &client.StatusError{Peer: "UDM", Operation: op, Status: http.StatusNotFound}
}

// teeKind is the TEST_EE producer kind: no reader, so restart recovery replaces its subscriptions.
type teeKind struct {
	p *teeProducer
}

func (k *teeKind) info() eekind.Info { return testInfo }
func (k *teeKind) enabled() bool     { return true }
func (k *teeKind) events() []string  { return []string{testEvent} }

func (k *teeKind) subscribe(_ context.Context, sub store.Subscription, notifyURI string, now time.Time) ([]byte, created, error) {
	body, err := json.Marshal(map[string]string{"corrId": sub.CorrID, "notifyUri": notifyURI})
	if err != nil {
		return nil, created{}, err
	}
	k.p.mu.Lock()
	k.p.next++
	id := fmt.Sprint(k.p.next)
	k.p.subs[id] = teeSub{sub.CorrID, notifyURI, now.Add(testExpiry)}
	k.p.calls = append(k.p.calls, "create "+id+" "+sub.CorrID)
	k.p.mu.Unlock()
	return body, created{uri: testRoot + "/subscriptions/" + id, id: id, expiry: now.Add(testExpiry)}, nil
}

func (k *teeKind) renew(_ context.Context, sub store.Subscription, _ string, now time.Time) (consumer.Renewed, error) {
	id := path.Base(sub.ResourceURI)
	k.p.record("renew " + id)
	k.p.mu.Lock()
	defer k.p.mu.Unlock()
	s, ok := k.p.subs[id]
	if !ok {
		return consumer.Renewed{}, notFound("TestRenew")
	}
	s.expiry = now.Add(testExpiry)
	k.p.subs[id] = s
	return consumer.Renewed{Expiry: s.expiry}, nil
}

func (k *teeKind) unsubscribe(_ context.Context, uri string) ([]interop.Deviation, error) {
	id := path.Base(uri)
	k.p.record("delete " + id)
	k.p.drop(id) // a 404 counts as deleted
	return nil, nil
}

// decode reads {"corrId": ..., "reports": [{"event": ..., "at": ...}]}.
func (k *teeKind) decode(raw []byte) (notice, error) {
	var b struct {
		CorrID  *string `json:"corrId"`
		Reports []struct {
			Event string    `json:"event"`
			At    time.Time `json:"at"`
		} `json:"reports"`
	}
	if err := interop.Decode(raw, &b); err != nil {
		return notice{}, err
	}
	n := notice{corrID: b.CorrID, corrIDPointer: "/corrId"}
	for _, r := range b.Reports {
		n.reports = append(n.reports, report{event: r.Event, at: r.At})
	}
	return n, nil
}

// readableTeeKind is TEST_EE with read-back (reader): restart recovery keeps a subscription the
// producer still holds as it would be requested now.
type readableTeeKind struct{ *teeKind }

func (k readableTeeKind) read(_ context.Context, uri string) (fetched, error) {
	id := path.Base(uri)
	k.p.record("read " + id)
	k.p.mu.Lock()
	defer k.p.mu.Unlock()
	s, ok := k.p.subs[id]
	if !ok {
		return fetched{}, notFound("TestRead")
	}
	expiry := s.expiry
	return fetched{expiry: &expiry, subscription: s}, nil
}

func (k readableTeeKind) mismatch(f fetched, corrID, notifyURI string) string {
	s, _ := f.subscription.(teeSub)
	if s.corr != corrID || s.notifyURI != notifyURI {
		return fmt.Sprintf("held as %s at %s", s.corr, s.notifyURI)
	}
	return ""
}

// startWith is start for a manager built by newManager with the given kinds, and one TEST_EE
// producer (NF type UDM) in the inventory.
func startWith(t *testing.T, kinds []producerKind) *harness {
	t.Helper()
	h := &harness{t: t, inv: nfctx.NewInventory(), clk: clock.NewManual(t0), rec: newRec()}
	h.st = memory.New(memory.Options{Clock: h.clk})
	h.m = newManager(Options{
		Store: h.st, Inventory: h.inv, NfInstanceID: nwdafID, CallbackRoot: callbackRoot,
		RenewBeforeFraction: 0.1, UnsubscribeOnShutdown: true, Clock: h.clk, Recorder: h.rec,
		Jitter: func(d time.Duration) time.Duration { return d },
		NewID: func() string {
			h.ids++
			return fmt.Sprintf("corr-%d", h.ids)
		},
	}, kinds)
	h.inv.Upsert(nfctx.Producer{NfInstanceID: testID, NfType: string(testInfo.NfType), APIRoot: testRoot, Source: nfctx.SourceDiscovery}, false)
	ctx, cancel := context.WithCancel(context.Background())
	h.stop = cancel
	go h.m.Run(ctx)
	t.Cleanup(func() { cancel(); <-h.m.Done() })
	return h
}

// TestTestKindLifecycle: the TEST_EE kind through create, notifications, renewal, a 404 at
// renewal, GONE and removal after the GONE retention, with the manager's state machine unchanged.
func TestTestKindLifecycle(t *testing.T) {
	p := newTeeProducer()
	h := startWith(t, []producerKind{&teeKind{p}})
	ctx := context.Background()

	// Create.
	h.eventually("ACTIVE", func() bool { return h.state(kindTest) == store.StateActive })
	s := h.sub(kindTest)
	if s.CorrID != firstCorrID || s.ResourceURI != testRoot+"/subscriptions/1" || s.ProducerNfType != "UDM" ||
		!s.Expiry.Equal(t0.Add(testExpiry)) || string(s.RequestBody) != `{"corrId":"corr-1","notifyUri":"`+callbackRoot+`/test-events/corr-1"}` {
		t.Errorf("created %+v, body %s", s, s.RequestBody)
	}
	if got := h.rec.get(h.rec.gauge); got["TEST_EE/ACTIVE"] != 1 || len(got) != len(states) {
		t.Errorf("gauges %v, want TEST_EE only, ACTIVE 1", got)
	}

	// Notifications: stored, duplicate, an unexpected event, the shared checks, an undecodable body.
	raw := []byte(`{"corrId":"corr-1","reports":[{"event":"TEST_EVENT","at":"2026-10-19T12:00:05Z"},{"event":"OTHER"}]}`)
	for i := 0; i < 2; i++ {
		if pd, err := h.m.Notify(ctx, kindTest, firstCorrID, raw); pd != nil || err != nil {
			t.Fatalf("notification %d: %+v %v", i, pd, err)
		}
	}
	for name, tc := range map[string]struct {
		corr, raw string
		status    int
	}{
		"no correlation ID":    {firstCorrID, `{"reports":[]}`, http.StatusBadRequest},
		"another correlation":  {firstCorrID, `{"corrId":"corr-9"}`, http.StatusBadRequest},
		"unknown subscription": {"corr-9", `{"corrId":"corr-9"}`, http.StatusNotFound},
	} {
		if pd, err := h.m.Notify(ctx, kindTest, tc.corr, []byte(tc.raw)); err != nil || pd == nil || *pd.Status != tc.status {
			t.Errorf("%s: %+v %v, want %d", name, pd, err, tc.status)
		}
	}
	if pd, err := h.m.Notify(ctx, store.KindAMFEventExposure, firstCorrID, raw); err != nil || pd == nil || *pd.Status != http.StatusNotFound {
		t.Errorf("a TEST_EE correlation ID at an unknown kind: %+v %v, want 404", pd, err)
	}
	if pd, err := h.m.Notify(ctx, kindTest, firstCorrID, []byte(`{"corrId":5}`)); pd != nil || err == nil {
		t.Errorf("undecodable: %+v %v, want the decoding error", pd, err)
	}
	if got := h.rec.get(h.rec.notifs); got["TEST_EE/accepted"] != 1 || got["TEST_EE/duplicate"] != 1 ||
		got["TEST_EE/unexpected_event"] != 2 || got["TEST_EE/invalid"] != 2 || got["TEST_EE/unknown_subscription"] != 1 || len(got) != 5 {
		t.Errorf("notification counts %v", got)
	}
	if got := h.rec.get(h.rec.reports); got["TEST_EE/TEST_EVENT"] != 1 || got["TEST_EE/other"] != 1 || len(got) != 2 {
		t.Errorf("report counts %v", got)
	}

	// Renewal at 9 min (1 min before the 10-min expiry).
	h.advanceTo(t0.Add(9 * time.Minute))
	h.eventually("renewed", func() bool { return h.sub(kindTest).Expiry.Equal(t0.Add(19 * time.Minute)) })

	// The producer loses it: the renewal at 18 min is 404, and the NWDAF subscribes again under the
	// same correlation ID.
	p.drop("1")
	h.advanceTo(t0.Add(18 * time.Minute))
	h.eventually("subscribed again", func() bool {
		s := h.sub(kindTest)
		return s.State == store.StateActive && s.ResourceURI == testRoot+"/subscriptions/2" && s.CorrID == firstCorrID
	})

	// The producer leaves the inventory: GONE, no DELETE; its notifications are answered 404.
	h.inv.Remove(testID)
	h.eventually("GONE", func() bool { return h.state(kindTest) == store.StateGone })
	if pd, err := h.m.Notify(ctx, kindTest, firstCorrID, raw); err != nil || pd == nil || *pd.Status != http.StatusNotFound {
		t.Errorf("notification for a GONE subscription: %+v %v, want 404", pd, err)
	}

	// After the GONE retention (24 h) the record is removed, from the manager and the store.
	h.advanceTo(t0.Add(18*time.Minute + 24*time.Hour))
	h.eventually("record removed", func() bool { return len(h.m.Subscriptions()) == 0 })
	if left, err := h.st.Subscriptions().List(ctx); err != nil || len(left) != 0 {
		t.Errorf("records left: %+v %v", left, err)
	}
	want := []string{"create 1 corr-1", "renew 1", "renew 1", "create 2 corr-1"}
	if got := p.log(); !slices.Equal(got, want) {
		t.Errorf("producer calls %v, want %v (no DELETE for a GONE producer)", got, want)
	}
}

// TestTestKindRestartRecovery: a second manager on the same store, after the first stopped
// without unsubscribing. Without read-back the subscription is deleted at the producer and made
// anew under a new correlation ID; with read-back it is kept. At shutdown, Unsubscribe deletes it
// at the producer and removes the record.
func TestTestKindRestartRecovery(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kinds func(*teeProducer) []producerKind
		want  []string // producer calls after the restart, before shutdown
		kept  bool
	}{
		{
			"no read-back", func(p *teeProducer) []producerKind { return []producerKind{&teeKind{p}} },
			[]string{"delete 1", "create 2 corr-2"},
			false,
		},
		{
			"read-back", func(p *teeProducer) []producerKind { return []producerKind{readableTeeKind{&teeKind{p}}} },
			[]string{"read 1"},
			true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newTeeProducer()
			h := startWith(t, tc.kinds(p))
			h.eventually("ACTIVE", func() bool { return h.state(kindTest) == store.StateActive })
			h.stop()
			<-h.m.Done()
			before := len(p.log())

			m2 := newManager(h.m.opts, tc.kinds(p))
			ctx, cancel := context.WithCancel(context.Background())
			go m2.Run(ctx)
			t.Cleanup(func() { cancel(); <-m2.Done() })
			corr := func() string {
				for _, s := range m2.Subscriptions() {
					if s.Kind == kindTest && s.State == store.StateActive {
						return s.CorrID
					}
				}
				return ""
			}
			h.eventually("ACTIVE after the restart", func() bool { return corr() != "" && len(p.log()) >= before+len(tc.want) })
			if got := p.log()[before:]; !slices.Equal(got, tc.want) {
				t.Errorf("producer calls after the restart %v, want %v", got, tc.want)
			}
			if kept := corr() == firstCorrID; kept != tc.kept {
				t.Errorf("subscription %s after the restart; kept %t, want %t", corr(), kept, tc.kept)
			}

			cancel()
			<-m2.Done()
			if err := m2.Unsubscribe(context.Background()); err != nil {
				t.Fatal(err)
			}
			if left, err := h.st.Subscriptions().List(context.Background()); err != nil || len(left) != 0 || p.held() != 0 {
				t.Errorf("after shutdown: records %+v (%v), producer holds %d", left, err, p.held())
			}
		})
	}
}
