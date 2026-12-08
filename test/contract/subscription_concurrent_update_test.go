// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Regression tests for concurrent subscription operations: PUT/PUT, PUT/DELETE and PUT/CREATE;
// an unchanged PUT keeps the current and grace windows (an intended discard is withheld, not
// silent); the periodicTime range; an update against a concurrent create. The concurrent
// operation is started from a hook inside the PUT's engine activation, so the interleaving is
// deterministic.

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

const (
	rfA = "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e01"
	rfB = "6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e02"
)

var (
	rf600 = tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}`)
	rf900 = tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 900}`)
)

// hookFreq is the real Frequency with a hook before each Activate.
type hookFreq struct {
	*ueprivate.Frequency
	mu   sync.Mutex
	n    int
	hook func(n int)
}

func (h *hookFreq) Activate(dnn string, p time.Duration) (func(), error) {
	h.mu.Lock()
	n, hook := h.n, h.hook
	h.n++
	h.mu.Unlock()
	if hook != nil {
		hook(n)
	}
	return h.Frequency.Activate(dnn, p)
}

func (h *hookFreq) setHook(f func(n int)) {
	h.mu.Lock()
	h.n, h.hook = 0, f
	h.mu.Unlock()
}

func hookFixture(t *testing.T) (*tooFrequentFixture, *hookFreq) {
	t.Helper()
	return hookFixtureStore(t, memory.New(memory.Options{}).NBSubscriptions())
}

func hookFixtureStore(t *testing.T, st store.NBSubscriptions) (*tooFrequentFixture, *hookFreq) {
	t.Helper()
	return hookFixtureTimeout(t, st, 0)
}

// hookFixtureTimeout is hookFixtureStore with the manager's StoreTimeout (0: the default).
func hookFixtureTimeout(t *testing.T, st store.NBSubscriptions, storeTimeout time.Duration) (*tooFrequentFixture, *hookFreq) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	clk := clock.NewManual(p3t0.Add(-2 * time.Minute))
	freq := ueprivate.NewFrequency(ueprivate.FrequencyOptions{Window: 15 * time.Minute, Grace: 2 * time.Minute, Now: clk.Now})
	h := &hookFreq{Frequency: freq}
	engines := analytics.NewSet(abnormal.New(ueprivate.New(ueprivate.Options{Now: clk.Now})).WithFrequency(h))
	sent := &capture{arrived: make(chan struct{}, 16)}
	var n atomic.Int64
	mgr := subscriptions.New(subscriptions.Options{
		Store: st, Engines: engines, Notifier: sent, Clock: clk,
		NewID:              func() string { return fmt.Sprintf("6a1f0c3e-9b2d-4f7a-8c5e-1d2b3a4c5e%02d", n.Add(1)) },
		EvaluationInterval: 30 * time.Second, ThresholdWindow: 2 * time.Minute, ImmediateWindow: 2 * time.Minute,
		MinPeriod: 10 * time.Second, NotifyTimeout: time.Second, NotifyAttempts: 1, MaxConsecutiveFailures: 3,
		StoreTimeout: storeTimeout,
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
	f := &tooFrequentFixture{nfLoadFixture: nfLoadFixture{e: e, clk: clk, mgr: mgr, sent: sent}, freq: freq}
	go mgr.Run(t.Context())
	t.Cleanup(func() { <-mgr.Done() })
	return f, h
}

// raw serves a request without the testing.T helpers (safe from any goroutine).
func (f *tooFrequentFixture) raw(method, target, body string) int {
	req := httptest.NewRequestWithContext(context.Background(), method, target, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", jsonCT)
	}
	w := httptest.NewRecorder()
	f.e.ServeHTTP(w, req)
	return w.Code
}

func subURI(id string) string { return evRoot + "/subscriptions/" + id }

// concurrently runs op in a goroutine and waits for it at most 300 ms (a serialising
// implementation makes it wait for the operation in progress); the result comes on the channel.
func concurrently(op func() int) (<-chan int, bool) {
	ch := make(chan int, 1)
	go func() { ch <- op() }()
	select {
	case c := <-ch:
		ch2 := make(chan int, 1)
		ch2 <- c
		return ch2, true
	case <-time.After(300 * time.Millisecond):
		return ch, false
	}
}

// freeAfter: with no subscription left, both T values can be activated.
func assertAllFree(t *testing.T, freq *ueprivate.Frequency) {
	t.Helper()
	for _, p := range []time.Duration{10 * time.Minute, 15 * time.Minute} {
		rel, err := freq.Activate("internet", p)
		if err != nil {
			t.Errorf("no subscription left, but %s is not free: %v (leaked activation)", p, err)
			continue
		}
		rel()
	}
}

// assertHolds: a subscription with T = 600 s exists, so 900 s must be refused.
func assertHolds(t *testing.T, freq *ueprivate.Frequency, why string) {
	t.Helper()
	if rel, err := freq.Activate("internet", 15*time.Minute); !errors.Is(err, ueprivate.ErrPeriodConflict) {
		if rel != nil {
			rel()
		}
		t.Errorf("%s: a subscription with 600 s exists but 600 s is not active (err %v)", why, err)
	}
}

func TestConcurrentPutDelete(t *testing.T) {
	t.Run("PUT A while A is deleted", func(t *testing.T) {
		f, h := hookFixture(t)
		if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600); c != 201 {
			t.Fatal(c)
		}
		var del <-chan int
		var during bool
		h.setHook(func(n int) {
			if n == 0 {
				del, during = concurrently(func() int { return f.raw(http.MethodDelete, subURI(rfA), "") })
			}
		})
		put := f.raw(http.MethodPut, subURI(rfA), rf600)
		h.setHook(nil)
		d := <-del
		t.Logf("PUT %d, DELETE %d (completed during the PUT: %v)", put, d, during)
		if d == http.StatusNoContent || put == http.StatusNotFound {
			assertAllFree(t, f.freq)
		}
	})
	t.Run("PUT A while B (same T) is deleted", func(t *testing.T) {
		f, h := hookFixture(t)
		for range 2 {
			if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600); c != 201 {
				t.Fatal(c)
			}
		}
		var del <-chan int
		var during bool
		h.setHook(func(n int) {
			if n == 0 {
				del, during = concurrently(func() int { return f.raw(http.MethodDelete, subURI(rfB), "") })
			}
		})
		put := f.raw(http.MethodPut, subURI(rfA), rf600)
		h.setHook(nil)
		d := <-del
		t.Logf("PUT A %d, DELETE B %d (during: %v)", put, d, during)
		assertHolds(t, f.freq, "A remains")
		if c := f.raw(http.MethodDelete, subURI(rfA), ""); c != http.StatusNoContent {
			t.Fatal(c)
		}
		assertAllFree(t, f.freq)
	})
}

// TestConcurrentPutCreate (also PUT/CREATE): an unchanged PUT of A (600 s) while B asks for
// 900 s. Invariant at the end: A exists, so 600 s is active and B cannot hold 900 s.
func TestConcurrentPutCreate(t *testing.T) {
	f, h := hookFixture(t)
	if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600); c != 201 {
		t.Fatal(c)
	}
	var create <-chan int
	var during bool
	h.setHook(func(n int) {
		if n == 0 {
			create, during = concurrently(func() int { return f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf900) })
		}
	})
	put := f.raw(http.MethodPut, subURI(rfA), rf600)
	h.setHook(nil)
	c := <-create
	t.Logf("PUT A (unchanged, 600 s) %d; concurrent POST B (900 s) %d (during: %v)", put, c, during)
	if c == 201 {
		t.Errorf("B obtained 900 s while A (600 s) exists: A's state was given away (PUT answered %d)", put)
		f.raw(http.MethodDelete, subURI(rfB), "")
	}
	assertHolds(t, f.freq, "A remains")
	if c := f.raw(http.MethodDelete, subURI(rfA), ""); c != http.StatusNoContent {
		t.Fatal(c)
	}
	assertAllFree(t, f.freq)
}

// TestConcurrentPutPut: two PUTs of A at once (hook variant of the barrier test).
func TestConcurrentPutPut(t *testing.T) {
	f, h := hookFixture(t)
	if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600); c != 201 {
		t.Fatal(c)
	}
	var other <-chan int
	var during bool
	h.setHook(func(n int) {
		if n == 0 {
			other, during = concurrently(func() int { return f.raw(http.MethodPut, subURI(rfA), rf600) })
		}
	})
	put := f.raw(http.MethodPut, subURI(rfA), rf600)
	h.setHook(nil)
	o := <-other
	t.Logf("PUT %d, concurrent PUT %d (during: %v)", put, o, during)
	assertHolds(t, f.freq, "A remains")
	if c := f.raw(http.MethodDelete, subURI(rfA), ""); c != http.StatusNoContent {
		t.Fatal(c)
	}
	assertAllFree(t, f.freq)
}

// TestUnchangedPutKeepsWindows: an unchanged PUT keeps the current window and the one in grace; a PUT that
// changes T discards them for the old T, and that discard is reported as withheld.
func TestUnchangedPutKeepsWindows(t *testing.T) {
	setup := func(t *testing.T) *tooFrequentFixture {
		f, _ := hookFixture(t)
		if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, rf600); c != 201 {
			t.Fatal(c)
		}
		f.clk.Advance(7 * time.Minute) // 15:05
		for i := range 12 {
			f.freq.ObserveEstablishment(tfEst(testids.SUPI(300+i), p3t0.Add(time.Minute)))
		}
		f.clk.Advance(11 * time.Minute) // 15:16: [15:00,15:15) in grace, [15:15,15:30) open
		for i := range 3 {
			f.freq.ObserveEstablishment(tfEst(testids.SUPI(400+i), p3t0.Add(15*time.Minute+30*time.Second)))
		}
		return f
	}
	t.Run("unchanged PUT", func(t *testing.T) {
		f := setup(t)
		if c := f.raw(http.MethodPut, subURI(rfA), rf600); c != 200 {
			t.Fatal(c)
		}
		f.clk.Advance(18 * time.Minute) // 15:34: both closed
		n0, ok0 := f.freq.Establishments("internet", p3t0)
		n1, ok1 := f.freq.Establishments("internet", p3t0.Add(15*time.Minute))
		t.Logf("grace window: %v %d; current window: %v %d", ok0, n0, ok1, n1)
		if !ok0 || n0 != 12 || !ok1 || n1 != 3 {
			t.Error("the unchanged PUT lost window data")
		}
	})
	t.Run("PUT changing T", func(t *testing.T) {
		f := setup(t)
		if c := f.raw(http.MethodPut, subURI(rfA), rf900); c != 200 {
			t.Fatal(c)
		}
		f.clk.Advance(18 * time.Minute)
		c := f.freq.Released("internet", 10*time.Minute, p3t0, p3t0.Add(time.Hour))
		t.Logf("old T after the change: withheld %d reasons %v", c.Withheld, c.Reasons)
		if c.Withheld != 2 {
			t.Error("the windows discarded by the T change are not reported as withheld")
		}
	})
}

// TestPeriodicTimeRange: the raw periodicTime is checked before conversion. A value the window cannot
// hold refuses the only event (400 UNSPECIFIED_MSG_FAILURE); a non-positive one is an
// incorrect optional IE; a value that is not an int64 is malformed.
func TestPeriodicTimeRange(t *testing.T) {
	for _, tc := range []struct {
		v     string
		want  int
		cause string
	}{
		{"900", 201, ""}, // the maximum accepted value (the window)
		{"1", 201, ""},   // the minimum
		{"901", 400, problem.UnspecifiedMsgFailure},                 // just above the window: UNAVAILABLE_DATA, no event accepted
		{"0", 400, problem.OptionalIEIncorrect},                     // not positive
		{"-1", 400, problem.OptionalIEIncorrect},                    //
		{"36028797018964568", 400, problem.UnspecifiedMsgFailure},   // 2^55 + 600: wrapped to 600 s before the fix
		{"9223372036", 400, problem.UnspecifiedMsgFailure},          // the largest value that converts without overflow
		{"9223372037", 400, problem.UnspecifiedMsgFailure},          // the smallest that overflows
		{"9223372036854775807", 400, problem.UnspecifiedMsgFailure}, // max int64
		{"9223372036854775808", 400, problem.InvalidMsgFormat},      // not an int64
	} {
		t.Run(tc.v, func(t *testing.T) {
			f, _ := hookFixture(t)
			code, out := f.post(t, tfBody(`, "dnns": ["internet"], "exptUeBehav": {"periodicTime": `+tc.v+`}`))
			if code != tc.want {
				t.Fatalf("periodicTime %s: %d, want %d: %s", tc.v, code, tc.want, out)
			}
			if tc.cause != "" {
				if cause, _ := invalidParams(t, out); cause != tc.cause {
					t.Errorf("periodicTime %s: cause %q, want %q", tc.v, cause, tc.cause)
				}
			}
		})
	}
}
