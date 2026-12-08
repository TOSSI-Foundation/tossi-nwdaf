// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Regression tests: a PUT answered 500 (the store write failed) leaves the old subscription
// exactly as it was: its Periodic Time stays active and every current and grace-period window
// keeps its data, for changed and unchanged DNNs alike.

package contract

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// heldStore holds Update (after arm) until release is closed, then fails it if fail is set.
type heldStore struct {
	store.NBSubscriptions
	armed   atomic.Bool
	fail    atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newHeldStore() *heldStore {
	return &heldStore{NBSubscriptions: memory.New(memory.Options{}).NBSubscriptions(), entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *heldStore) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	if h.armed.Load() {
		h.once.Do(func() { close(h.entered) })
		<-h.release
		if h.fail.Load() {
			return store.NBSubscription{}, errors.New("injected store failure")
		}
	}
	return h.NBSubscriptions.Update(ctx, next)
}

func wantNoneWithheld(t *testing.T, f *tooFrequentFixture, dnn string) {
	t.Helper()
	c := f.freq.Released(dnn, 10*time.Minute, p3t0, p3t0.Add(time.Hour))
	if c.Reasons["periodic-time-released"] > 0 {
		t.Errorf("DNN %s: windows withheld periodic-time-released after a failed PUT: %v", dnn, c.Reasons)
	}
}

func holds(freq *ueprivate.Frequency, dnn string, other time.Duration) bool {
	rel, err := freq.Activate(dnn, other)
	if err == nil {
		rel()
		return false
	}
	return errors.Is(err, ueprivate.ErrPeriodConflict)
}

// TestFailedPutStoreFailureKeepsEverything: the PUT fails in the store; every window of both DNNs
// is kept and the old T is still active. A retried PUT then succeeds.
func TestFailedPutStoreFailureKeepsEverything(t *testing.T) {
	after := tfSub(tfEvt(`"internet"`, 900), tfEvt(`"`+dnnB+`"`, 600))
	for name, tc := range map[string]struct{ before, put string }{
		"changed + unchanged DNN, two events": {tfSub(tfEvt(`"internet"`, 600), tfEvt(`"`+dnnB+`"`, 600)), after},
		"changed + unchanged DNN, split":      {tfSub(tfEvt(`"internet", "`+dnnB+`"`, 600)), after},
		"one DNN, T changed":                  {tfSub(tfEvt(`"internet", "`+dnnB+`"`, 600)), tfSub(tfEvt(`"internet", "`+dnnB+`"`, 900))},
		"unchanged PUT":                       {tfSub(tfEvt(`"internet", "`+dnnB+`"`, 600)), tfSub(tfEvt(`"internet", "`+dnnB+`"`, 600))},
	} {
		t.Run(name, func(t *testing.T) {
			st := &failingStore{NBSubscriptions: memory.New(memory.Options{}).NBSubscriptions()}
			f := perDNNSetup(t, st, tc.before)
			st.fail.Store(true)
			if c := f.raw(http.MethodPut, subURI(rfA), tc.put); c != http.StatusInternalServerError {
				t.Fatalf("put: %d, want 500", c)
			}
			if !holds(f.freq, "internet", 15*time.Minute) || !holds(f.freq, dnnB, 15*time.Minute) {
				t.Error("the old T (600 s) is not active after the failed PUT")
			}
			st.fail.Store(false)
			f.clk.Advance(18 * time.Minute) // 15:34: both windows closed
			for _, dnn := range []string{"internet", dnnB} {
				wantKept(t, f, dnn, "PUT answered 500")
				wantNoneWithheld(t, f, dnn)
			}
		})
	}
}

// TestFailedPutRetryAfterFailure: after the failed PUT the same PUT succeeds and only then gives up
// the changed DNN's windows (withheld), keeping the unchanged one.
func TestFailedPutRetryAfterFailure(t *testing.T) {
	st := &failingStore{NBSubscriptions: memory.New(memory.Options{}).NBSubscriptions()}
	f := perDNNSetup(t, st, tfSub(tfEvt(`"internet"`, 600), tfEvt(`"`+dnnB+`"`, 600)))
	after := tfSub(tfEvt(`"internet"`, 900), tfEvt(`"`+dnnB+`"`, 600))
	st.fail.Store(true)
	if c := f.raw(http.MethodPut, subURI(rfA), after); c != 500 {
		t.Fatalf("put: %d", c)
	}
	st.fail.Store(false)
	if c := f.raw(http.MethodPut, subURI(rfA), after); c != 200 {
		t.Fatalf("retried put: %d", c)
	}
	if !holds(f.freq, "internet", 10*time.Minute) {
		t.Error("900 s is not active after the retried PUT")
	}
	f.clk.Advance(18 * time.Minute)
	wantKept(t, f, dnnB, "retried PUT")
	if c := f.freq.Released("internet", 10*time.Minute, p3t0, p3t0.Add(time.Hour)); c.Reasons["periodic-time-released"] != 2 {
		t.Errorf("changed DNN after the successful PUT: %v", c.Reasons)
	}
}

// TestFailedPutConflicts: refusals change nothing.
func TestFailedPutConflicts(t *testing.T) {
	t.Run("the request conflicts with itself", func(t *testing.T) {
		f := perDNNSetup(t, memory.New(memory.Options{}).NBSubscriptions(), tfSub(tfEvt(`"internet"`, 600)))
		if c := f.raw(http.MethodPut, subURI(rfA), tfSub(tfEvt(`"internet"`, 900), tfEvt(`"internet"`, 300))); c != 400 {
			t.Fatalf("put: %d, want 400", c)
		}
		f.clk.Advance(18 * time.Minute)
		wantKept(t, f, "internet", "self-conflicting PUT")
		assertHolds(t, f.freq, "after the self-conflicting PUT")
	})
	t.Run("own references: two events of one subscription on one DNN", func(t *testing.T) {
		f := perDNNSetup(t, memory.New(memory.Options{}).NBSubscriptions(), tfSub(tfEvt(`"internet"`, 600), tfEvt(`"internet", "`+dnnB+`"`, 600)))
		if c := f.raw(http.MethodPut, subURI(rfA), tfSub(tfEvt(`"internet"`, 900), tfEvt(`"`+dnnB+`"`, 600))); c != 200 {
			t.Fatalf("put: %d, want 200 (both references are this subscription's)", c)
		}
		f.clk.Advance(18 * time.Minute)
		wantKept(t, f, dnnB, "own references")
	})
	t.Run("another subscription holds the old T", func(t *testing.T) {
		f := perDNNSetup(t, memory.New(memory.Options{}).NBSubscriptions(), tfSub(tfEvt(`"internet"`, 600), tfEvt(`"`+dnnB+`"`, 600)))
		if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, tfSub(tfEvt(`"internet"`, 600))); c != 201 {
			t.Fatal(c)
		}
		if c := f.raw(http.MethodPut, subURI(rfA), tfSub(tfEvt(`"internet"`, 900), tfEvt(`"`+dnnB+`"`, 600))); c != 400 {
			t.Fatalf("put: %d, want 400", c)
		}
		f.clk.Advance(18 * time.Minute)
		wantKept(t, f, "internet", "refused PUT")
		wantKept(t, f, dnnB, "refused PUT")
	})
}

// TestFailedPutConcurrent: while a T-changing PUT waits in its store write, a POST for the same
// DNN arrives. It must see either the state before the PUT (if the PUT fails) or after it.
func TestFailedPutConcurrent(t *testing.T) {
	for _, fail := range []bool{true, false} {
		name := map[bool]string{true: "PUT fails", false: "PUT succeeds"}[fail]
		t.Run(name, func(t *testing.T) {
			st := newHeldStore()
			f := perDNNSetup(t, st, tfSub(tfEvt(`"internet"`, 600), tfEvt(`"`+dnnB+`"`, 600)))
			st.fail.Store(fail)
			st.armed.Store(true)
			put := make(chan int, 1)
			go func() {
				put <- f.raw(http.MethodPut, subURI(rfA), tfSub(tfEvt(`"internet"`, 900), tfEvt(`"`+dnnB+`"`, 600)))
			}()
			if !waitOr(st.entered, 2*time.Second) {
				t.Fatal("the PUT did not reach the store")
			}
			p600, during := concurrently(func() int {
				return f.raw(http.MethodPost, evRoot+subscriptionsTemplate, tfSub(tfEvt(`"internet"`, 600)))
			})
			close(st.release)
			pc, c600 := <-put, <-p600
			st.armed.Store(false)
			t.Logf("PUT %d; POST 600 s during it %d (completed while the PUT was in the store: %v)", pc, c600, during)
			if fail && (pc != 500 || c600 != 201) {
				t.Errorf("failed PUT: PUT %d, POST of the old T %d (want 500, 201: the old T is shared)", pc, c600)
			}
			if !fail && (pc != 200 || c600 != 400) {
				t.Errorf("successful PUT: PUT %d, POST of the old T %d (want 200, 400: the new T holds the DNN)", pc, c600)
			}
			f.clk.Advance(18 * time.Minute)
			wantKept(t, f, dnnB, name)
			if fail {
				wantKept(t, f, "internet", name)
			}
		})
	}
}
