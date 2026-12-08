// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Regression tests: the subscription lifecycle of the limited TOO_FREQUENT_SERVICE_ACCESS through
// the HTTP API.

package contract

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/gin-gonic/gin"
)

const lifecycleID1 = "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e01"

// TestUnchangedPutDropsOpenWindows: a PUT with the same body, by the only subscription
// using T, releases T (refs 0: the DNN is dropped from the open windows) and activates it again
// (from the next window only).
func TestUnchangedPutDropsOpenWindows(t *testing.T) {
	ten := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)
	for _, put := range []bool{false, true} {
		t.Run(fmt.Sprintf("put=%v", put), func(t *testing.T) {
			f := tooFrequentEngine(t)
			if code, out := f.post(t, ten); code != 201 {
				t.Fatalf("create: %d %s", code, out)
			}
			f.clk.Advance(7 * time.Minute) // 15:05
			for i := range 12 {
				f.freq.ObserveEstablishment(tfEst(testids.SUPI(200+i), p3t0.Add(time.Minute)))
			}
			if put {
				if w := f.serve(t, http.MethodPut, evRoot+"/subscriptions/"+lifecycleID1, ten); w.Code != http.StatusOK {
					t.Fatalf("put: %d %s", w.Code, w.Body)
				}
			}
			f.clk.Advance(13 * time.Minute) // 15:18: the window [15:00, 15:15) is closed
			n, ok := f.freq.Establishments("internet", p3t0)
			c := f.freq.Released("internet", 10*time.Minute, p3t0, p3t0.Add(time.Hour))
			t.Logf("window 15:00: DNN evaluated %v, establishments %d; Released withheld %d reasons %v", ok, n, c.Withheld, c.Reasons)
			// Regression: with or without the unchanged PUT the window keeps its data.
			if !ok || n != 12 {
				t.Errorf("control: %v %d", ok, n)
			}
		})
	}
}

// barrierStore lets the first two Updates reach the store together.
type barrierStore struct {
	store.NBSubscriptions
	mu      sync.Mutex
	arrived int
	both    chan struct{}
}

func (b *barrierStore) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	b.mu.Lock()
	b.arrived++
	n := b.arrived
	b.mu.Unlock()
	if n == 2 {
		close(b.both)
	}
	if n <= 2 {
		select {
		case <-b.both:
		case <-time.After(2 * time.Second):
		}
	}
	return b.NBSubscriptions.Update(ctx, next)
}

func lifecycleFixture(t *testing.T, st store.NBSubscriptions) *tooFrequentFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0.Add(-2 * time.Minute))
	freq := ueprivate.NewFrequency(ueprivate.FrequencyOptions{Window: 15 * time.Minute, Grace: 2 * time.Minute, Now: clk.Now})
	engines := analytics.NewSet(abnormal.New(ueprivate.New(ueprivate.Options{Now: clk.Now})).WithFrequency(freq))
	sent := &capture{arrived: make(chan struct{}, 16)}
	var n atomic.Int64
	mgr := subscriptions.New(subscriptions.Options{
		Store: st, Engines: engines, Notifier: sent, Clock: clk,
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

// TestConcurrentPutLeaksActivation: two PUTs of one subscription at the same time; the store's
// revision check lets one through. Afterwards the subscription is deleted. With no subscription
// left, every Periodic Time must be free again.
func TestConcurrentPutLeaksActivation(t *testing.T) {
	ten := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)
	st := &barrierStore{NBSubscriptions: memory.New(memory.Options{}).NBSubscriptions(), both: make(chan struct{})}
	f := lifecycleFixture(t, st)
	go f.mgr.Run(t.Context())
	t.Cleanup(func() { <-f.mgr.Done() })
	if code, out := f.post(t, ten); code != 201 {
		t.Fatalf("create: %d %s", code, out)
	}
	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequestWithContext(context.Background(), http.MethodPut, evRoot+"/subscriptions/"+lifecycleID1, strings.NewReader(ten))
			req.Header.Set("Content-Type", jsonCT)
			w := httptest.NewRecorder()
			f.e.ServeHTTP(w, req)
			codes[i] = w.Code
		}()
	}
	wg.Wait()
	t.Logf("concurrent PUT answers %v", codes)
	if w := f.serve(t, http.MethodDelete, evRoot+"/subscriptions/"+lifecycleID1, ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", w.Code)
	}
	rel, err := f.freq.Activate("internet", 15*time.Minute)
	t.Logf("after DELETE, another periodicTime for the DNN: err %v", err)
	if errors.Is(err, ueprivate.ErrPeriodConflict) {
		t.Error("FINDING: 600 s stays active with no subscription (leaked activation)")
	} else if rel != nil {
		rel()
	}
}

// TestDoubleDeleteDoesNotReleaseTwice: release functions are idempotent through the API.
func TestDoubleDeleteDoesNotReleaseTwice(t *testing.T) {
	ten := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)
	f := tooFrequentEngine(t)
	go f.mgr.Run(t.Context())
	t.Cleanup(func() { <-f.mgr.Done() })
	// The second DELETE must find the load finished: before it, an unknown ID is answered 503
	// (loading; retry), by design; without this wait the test fails under CPU contention.
	waitLoaded(t, f)
	for range 2 {
		if code, out := f.post(t, ten); code != 201 {
			t.Fatalf("create: %d %s", code, out)
		}
	}
	for _, want := range []int{http.StatusNoContent, http.StatusNotFound} {
		if w := f.serve(t, http.MethodDelete, evRoot+"/subscriptions/"+lifecycleID1, ""); w.Code != want {
			t.Fatalf("delete: %d, want %d", w.Code, want)
		}
	}
	if _, err := f.freq.Activate("internet", 15*time.Minute); !errors.Is(err, ueprivate.ErrPeriodConflict) {
		t.Errorf("the remaining subscription lost its T: %v", err)
	}
}

// TestPeriodicTimeOverflow: periodicTime 2^55 + 600 s overflows time.Duration to exactly
// 600 s; the request is accepted and holds T = 10 min.
func TestPeriodicTimeOverflow(t *testing.T) {
	f := tooFrequentEngine(t)
	huge := tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 36028797018964568}`)
	code, out := f.post(t, huge)
	t.Logf("POST periodicTime 36028797018964568: %d", code)
	// Regression: refused as longer than the window (no event accepted: 400
	// UNSPECIFIED_MSG_FAILURE), never wrapped to 600 s and accepted.
	if cause, _ := invalidParams(t, out); code != http.StatusBadRequest || cause != problem.UnspecifiedMsgFailure {
		t.Fatalf("%d %s", code, out)
	}
}
