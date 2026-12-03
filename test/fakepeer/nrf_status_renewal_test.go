// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package fakepeer

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfstatus"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

// TestSubscriptionRetryAndRenewal: a failed NFStatusSubscribe is retried after
// RetryInterval, not after a whole reconcile interval; a subscription is replaced once its
// validityTime is less than two reconcile intervals away, and the old one is then deleted.
func TestSubscriptionRetryAndRenewal(t *testing.T) {
	for _, mode := range []fakenrf.Mode{fakenrf.ThreeGPP, fakenrf.TossiCore} {
		t.Run(modeName[mode], func(t *testing.T) {
			nrf := fakenrf.New(t, fakenrf.Options{Mode: mode})
			nrf.FailNext(http.StatusServiceUnavailable) // the first request is the subscription
			clk := clock.NewManual(time.Unix(0, 0))
			devs := newDeviations()
			m := nfstatus.New(nfstatus.Options{
				NRF:                  consumer.NewNRF(nrf.URL(), newClient(t, client.Options{})),
				Inventory:            nfctx.NewInventory(),
				NfTypes:              []gen.NFType{gen.NFTypeAMF},
				StatusSubscriptions:  true,
				NotifyURI:            "http://127.0.0.1:1/cb", // no notification is sent in this test
				NfInstanceID:         nwdafID,
				ReconcileInterval:    time.Minute,
				RetryInterval:        10 * time.Second,
				SubscriptionValidity: 3 * time.Minute,
				Clock:                clk,
				Deviations:           devs,
			})
			runCtx, cancel := context.WithCancel(context.Background())
			go m.Run(runCtx)
			t.Cleanup(func() { cancel(); <-m.Done() })

			// advance waits until the manager sleeps, checks the delay and moves the clock.
			advance := func(want time.Duration) {
				t.Helper()
				d, ok := clk.WaitForTimer(5 * time.Second)
				if !ok || d != want {
					t.Fatalf("manager waits %s (%t), want %s", d, ok, want)
				}
				clk.Advance(d)
			}
			subID := func() string {
				for id := range nrf.StatusSubscriptions() {
					return id
				}
				return ""
			}

			// t=0: the subscription fails, discovery runs; the retry comes after 10 s.
			advance(10 * time.Second)
			waitUntil(t, "the retried subscription", func() bool { return subID() != "" })
			first := subID()

			// validityTime is t=190 s. The reconcile at 60 s keeps it (130 s left, more than
			// two intervals); at 120 s only 70 s are left, so it is replaced then, with a
			// whole interval to spare.
			advance(50 * time.Second)
			if got := subID(); got != first || nrf.Count(http.MethodDelete) != 0 {
				t.Fatalf("subscription %s replaced early (deletes %d)", got, nrf.Count(http.MethodDelete))
			}
			advance(time.Minute)
			waitUntil(t, "renewal", func() bool {
				return nrf.Count(http.MethodDelete) == 1 && len(nrf.StatusSubscriptions()) == 1 && subID() != first
			})
			var posts, deletes []string
			for _, r := range nrf.Requests() {
				switch {
				case r.Method == http.MethodPost:
					posts = append(posts, r.Path)
				case r.Method == http.MethodDelete && strings.HasSuffix(r.Path, "/"+first):
					deletes = append(deletes, r.Path)
				}
			}
			if len(posts) != 3 || len(deletes) != 1 {
				t.Errorf("POSTs %v, DELETEs of the old subscription %v; want 3 (failed, first, renewal) and 1", posts, deletes)
			}
			if s := m.Subscriptions()[gen.NFTypeAMF]; s.ID != subID() || !s.ValidityTime.Equal(time.Unix(0, 0).Add(5*time.Minute)) {
				t.Errorf("manager holds %+v, want the renewed subscription valid until t=300 s", s)
			}
			// Each successful NFStatusSubscribe response is a message of its own: the TossiCore
			// NRF's deviations count once for the first subscription and once for the renewal
			// (the failed 503 attempt has no 201 to deviate in).
			want := map[string]int{}
			if mode == fakenrf.TossiCore {
				want = subscribeDeviations(2) // the first subscription and its renewal
			}
			if got := devs.get(); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("deviations %v, want %v", got, want)
			}
		})
	}
}

// TestReplacedSubscriptionDeletedUntilConfirmed: when the NRF does not confirm the
// NFStatusUnsubscribe of a subscription that a renewal replaced, the manager does not
// count on the NRF expiring it (the TossiCore NRF never does). It deletes it
// again after RetryInterval and, if it is still not confirmed, at shutdown.
func TestReplacedSubscriptionDeletedUntilConfirmed(t *testing.T) {
	for _, retryFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("retryFails=%t", retryFails), func(t *testing.T) {
			nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore})
			clk := clock.NewManual(time.Unix(0, 0))
			m := nfstatus.New(nfstatus.Options{
				NRF:                  consumer.NewNRF(nrf.URL(), newClient(t, client.Options{})),
				Inventory:            nfctx.NewInventory(),
				NfTypes:              []gen.NFType{gen.NFTypeAMF},
				StatusSubscriptions:  true,
				NotifyURI:            "http://127.0.0.1:1/cb",
				NfInstanceID:         nwdafID,
				ReconcileInterval:    time.Minute,
				RetryInterval:        10 * time.Second,
				SubscriptionValidity: 3 * time.Minute, // renewed at t=60 s (two intervals before)
				Clock:                clk,
			})
			runCtx, cancel := context.WithCancel(context.Background())
			go m.Run(runCtx)
			t.Cleanup(func() { cancel(); <-m.Done() })
			waits := func(want time.Duration) {
				t.Helper()
				if d, ok := clk.WaitForTimer(5 * time.Second); !ok || d != want {
					t.Fatalf("manager waits %s (%t), want %s", d, ok, want)
				}
			}
			deletes := func() int {
				n := 0
				for _, r := range nrf.Requests() {
					if r.Method == http.MethodDelete && strings.Contains(r.Path, "/subscriptions/") {
						n++
					}
				}
				return n
			}

			waits(time.Minute)
			var first string
			for id := range nrf.StatusSubscriptions() {
				first = id
			}
			// t=60 s: the renewal's POST succeeds, the DELETE of the replaced one gets 503.
			nrf.FailNext(0, http.StatusServiceUnavailable)
			clk.Advance(time.Minute)
			waitUntil(t, "renewal with a failed deletion", func() bool { return deletes() == 1 })
			waits(10 * time.Second) // the deletion is retried, not abandoned
			if _, ok := nrf.StatusSubscriptions()[first]; !ok || len(nrf.StatusSubscriptions()) != 2 {
				t.Fatalf("NRF holds %v, want the new and the replaced subscription", nrf.StatusSubscriptions())
			}

			if retryFails {
				nrf.FailNext(http.StatusServiceUnavailable)
			}
			clk.Advance(10 * time.Second)
			waitUntil(t, "the retried deletion", func() bool { return deletes() == 2 })
			if retryFails {
				waits(10 * time.Second)
				if len(nrf.StatusSubscriptions()) != 2 {
					t.Fatalf("NRF holds %v after a second failure, want both", nrf.StatusSubscriptions())
				}
			} else {
				waits(50 * time.Second) // t=70 s, nothing left to retry: the next reconciliation at t=120 s
				if _, ok := nrf.StatusSubscriptions()[first]; ok || len(nrf.StatusSubscriptions()) != 1 {
					t.Fatalf("NRF holds %v, want only the new subscription", nrf.StatusSubscriptions())
				}
			}

			cancel()
			<-m.Done()
			sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer scancel()
			if err := m.Unsubscribe(sctx); err != nil {
				t.Fatal(err)
			}
			if got := nrf.StatusSubscriptions(); len(got) != 0 {
				t.Errorf("status subscriptions left after shutdown: %v", got)
			}
		})
	}
}
