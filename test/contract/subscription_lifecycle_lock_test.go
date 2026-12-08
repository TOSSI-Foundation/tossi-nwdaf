// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Regression tests: the bounded lifecycle lock with the
// TOO_FREQUENT engine's leases. A PUT of another subscription is held in the store, so it holds
// the lifecycle lock; requests queue behind it in a known order (Go's channel wait queue is FIFO).

package contract

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

func withMonDur(body string, until time.Time) string {
	return strings.TrimSuffix(body, "}") + `, "evtReq": {"monDur": "` + until.UTC().Format(time.RFC3339) + `"}}`
}

func refs(freq *ueprivate.Frequency, dnn string) (time.Duration, int) { return freq.Active(dnn) }

// TestLifecycleBusyTakesNoLease: while a PUT holds the lifecycle lock in its store write, a POST and
// a DELETE wait at most StoreTimeout and get 503. The POST took no lease (its DNN has no active T)
// and the DELETE removed nothing.
func TestLifecycleBusyTakesNoLease(t *testing.T) {
	st := newHeldStore()
	f, _ := hookFixtureTimeout(t, st, 500*time.Millisecond)
	waitLoaded(t, f)
	if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, tfSub(tfEvt(`"internet"`, 600))); c != 201 {
		t.Fatalf("create: %d", c)
	}
	st.armed.Store(true)
	put := make(chan int, 1)
	go func() { put <- f.raw(http.MethodPut, subURI(rfA), tfSub(tfEvt(`"internet"`, 900))) }()
	if !waitOr(st.entered, 2*time.Second) {
		t.Fatal("the PUT did not reach the store")
	}
	start := time.Now()
	post := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, tfSub(tfEvt(`"other"`, 600)))
	del := f.raw(http.MethodDelete, subURI(rfA), "")
	waited := time.Since(start)
	p, n := refs(f.freq, "other")
	close(st.release)
	pc := <-put
	st.armed.Store(false)
	t.Logf("during a PUT in its store write: POST %d, DELETE %d after %v; DNN other: T %v, %d holder(s); then PUT %d",
		post, del, waited.Round(10*time.Millisecond), p, n, pc)
	if post != http.StatusServiceUnavailable || del != http.StatusServiceUnavailable {
		t.Errorf("POST %d, DELETE %d, want 503 for both", post, del)
	}
	if n != 0 {
		t.Errorf("FINDING: a POST answered 503 holds a lease (DNN other: %d holder(s))", n)
	}
	if waited > 1500*time.Millisecond {
		t.Errorf("the two requests waited %v (StoreTimeout 500 ms each)", waited)
	}
	if !contains(f.mgr.Subscriptions(), rfA) {
		t.Error("the DELETE answered 503 removed the subscription")
	}
	// The PUT's store context ended while it was held, so either outcome is possible; the active
	// T must match what was answered.
	switch period, holders := refs(f.freq, "internet"); {
	case pc == 200 && (period != 15*time.Minute || holders != 1):
		t.Errorf("PUT 200 but internet has T %v with %d holder(s), want 900 s, 1", period, holders)
	case pc == 500 && (period != 10*time.Minute || holders != 1):
		t.Errorf("PUT 500 but internet has T %v with %d holder(s), want the old 600 s, 1", period, holders)
	case pc != 200 && pc != 500:
		t.Errorf("PUT %d", pc)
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

// TestLifecyclePutAndExpiry: subscription A (monDur 15:20, both DNNs at 600 s) and a PUT that only
// extends monDur to 16:00. Subscription B's PUT holds the lifecycle lock in the store; A's PUT and
// A's expiry (decided by the scheduler at 15:21) queue behind it. The subtests try to queue them
// in either order; the order that actually ran is read from the outcome (under CPU contention the
// scheduler can reach the lock after the PUT), and each outcome must be consistent:
//   - the PUT ran first: 200; the expiry decided for the old version is not applied: A is held,
//     both DNNs keep their T (one holder) and every open window;
//   - the expiry ran first: A is deleted and its leases given back; the PUT gets 404.
func TestLifecyclePutAndExpiry(t *testing.T) {
	for _, putFirst := range []bool{true, false} {
		name := map[bool]string{true: "PUT queued first", false: "expiry queued first"}[putFirst]
		t.Run(name, func(t *testing.T) {
			st := newHeldStore()
			body := tfSub(tfEvt(`"internet"`, 600), tfEvt(`"`+dnnB+`"`, 600))
			f := perDNNSetup(t, st, withMonDur(body, p3t0.Add(20*time.Minute))) // A; now 15:16
			if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, tfSub(tfEvt(`"other"`, 600))); c != 201 {
				t.Fatalf("create B: %d", c)
			}
			st.armed.Store(true)
			blocker := make(chan int, 1)
			go func() { blocker <- f.raw(http.MethodPut, subURI(rfB), tfSub(tfEvt(`"other"`, 600))) }()
			if !waitOr(st.entered, 2*time.Second) {
				t.Fatal("B's PUT did not reach the store")
			}
			var put <-chan int
			queuePut := func() {
				put, _ = concurrently(func() int { return f.raw(http.MethodPut, subURI(rfA), withMonDur(body, p3t0.Add(time.Hour))) })
			}
			expiry := func() { f.clk.Advance(5 * time.Minute); time.Sleep(200 * time.Millisecond) } // 15:21
			if putFirst {
				queuePut()
				expiry()
			} else {
				expiry()
				queuePut()
			}
			close(st.release)
			bc, pc := <-blocker, <-put
			st.armed.Store(false)
			time.Sleep(100 * time.Millisecond)
			held := contains(f.mgr.Subscriptions(), rfA)
			pi, ni := refs(f.freq, "internet")
			pb, nb := refs(f.freq, dnnB)
			ran := map[bool]string{true: "the PUT ran first", false: "the expiry ran first"}[pc == 200]
			t.Logf("%s (%s): B's PUT %d; A's PUT %d; A held %v; internet T %v (%d), %s T %v (%d)", name, ran, bc, pc, held, pi, ni, dnnB, pb, nb)
			switch pc {
			case 200:
				if !held {
					t.Fatal("FINDING: A's PUT 200, then the expiry decided for the old version deleted A")
				}
				if ni != 1 || nb != 1 || pi != 10*time.Minute || pb != 10*time.Minute {
					t.Errorf("leases after the PUT: internet %v/%d, %s %v/%d, want 600 s with 1 holder each", pi, ni, dnnB, pb, nb)
				}
				f.clk.Advance(13 * time.Minute) // 15:34: both windows closed
				wantKept(t, f, "internet", name)
				wantKept(t, f, dnnB, name)
			case http.StatusNotFound:
				if held {
					t.Error("A's PUT 404 but A is held")
				}
				if ni != 0 || nb != 0 {
					t.Errorf("FINDING: A expired but its leases are held: internet %d, %s %d", ni, dnnB, nb)
				}
			default:
				t.Errorf("A's PUT %d, want 200 or 404", pc)
			}
		})
	}
}

// TestTFSATargetGuard: TOO_FREQUENT_SERVICE_ACCESS is served for any UE only. A per-UE
// target, anyUe with a per-UE list, and a missing tgtUe are each refused naming tgtUe, and no
// Periodic Time is taken for the DNN. The SUPI is a synthetic test identity.
func TestTFSATargetGuard(t *testing.T) {
	tf := strings.Replace(tfEvent, `"tgtUe": {"anyUe": true}, `, "", 1)
	event := func(tgt string) string {
		return `{"eventSubscriptions": [{` + tf + tgt + `, "dnns": ["internet"], "exptUeBehav": {"periodicTime": 600}}],` +
			` "notificationURI": "` + notifyTo + `", "notifCorrId": "tf1", "supportedFeatures": "10"}`
	}
	cases := map[string]string{
		"per-UE":           event(`, "tgtUe": {"supis": ["` + testids.SUPI(1) + `"]}`),
		"anyUe and per-UE": event(`, "tgtUe": {"anyUe": true, "supis": ["` + testids.SUPI(1) + `"]}`),
		"tgtUe absent":     event(``),
		"anyUe false":      event(`, "tgtUe": {"anyUe": false}`),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			f, _ := hookFixture(t)
			waitLoaded(t, f)
			w := f.serve(t, http.MethodPost, evRoot+subscriptionsTemplate, body)
			_, holders := refs(f.freq, "internet")
			t.Logf("%s: %d; internet holders %d", name, w.Code, holders)
			if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "tgtUe") {
				t.Errorf("FINDING: %d %s, want 400 naming tgtUe", w.Code, w.Body)
			}
			if strings.Contains(w.Body.String(), testids.SUPI(1)) {
				t.Error("the problem details repeat the SUPI")
			}
			if holders != 0 {
				t.Errorf("a refused request holds the DNN's T (%d holder(s))", holders)
			}
		})
	}
}
