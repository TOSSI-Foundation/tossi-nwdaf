// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Regression tests: a subscription that changes the
// Periodic Time of DNN A and keeps DNN B. DNN B's open and grace-period windows must keep their
// data on every path (accepted, refused, failed store write); only DNN A's windows may be
// discarded, and those are reported as withheld.

package contract

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

const dnnB = "ims"

func tfEvt(dnns string, period int) string {
	return `{` + tfEvent + `, "dnns": [` + dnns + `], "exptUeBehav": {"periodicTime": ` + itoa(period) + `}}`
}

func itoa(v int) string {
	b := []byte{}
	for v >= 10 {
		b = append([]byte{byte('0' + v%10)}, b...)
		v /= 10
	}
	return string(append([]byte{byte('0' + v)}, b...))
}

func tfSub(events ...string) string {
	body := `{"eventSubscriptions": [`
	for i, e := range events {
		if i > 0 {
			body += ", "
		}
		body += e
	}
	return body + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "tf1", "supportedFeatures": "10"}`
}

func estAt(i int, dnn string, at time.Time) ueprivate.Establishment {
	e := tfEst(testids.SUPI(i), at)
	e.DNN = dnn
	return e
}

// failingStore makes Update fail while fail is set.
type failingStore struct {
	store.NBSubscriptions
	fail atomic.Bool
}

func (f *failingStore) Update(ctx context.Context, next store.NBSubscription) (store.NBSubscription, error) {
	if f.fail.Load() {
		return store.NBSubscription{}, errors.New("injected store failure")
	}
	return f.NBSubscriptions.Update(ctx, next)
}

// perDNNSetup: subscription A (body) is created at 14:58; 12 establishments per DNN in
// [15:00,15:15) and 3 per DNN in [15:15,15:30); at 15:16 the first window is in grace.
func perDNNSetup(t *testing.T, st store.NBSubscriptions, body string) *tooFrequentFixture {
	t.Helper()
	f, _ := hookFixtureStore(t, st)
	if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, body); c != 201 {
		t.Fatalf("create: %d", c)
	}
	f.clk.Advance(7 * time.Minute) // 15:05
	for i := range 12 {
		f.freq.ObserveEstablishment(estAt(500+i, "internet", p3t0.Add(time.Minute)))
		f.freq.ObserveEstablishment(estAt(600+i, dnnB, p3t0.Add(time.Minute)))
	}
	f.clk.Advance(11 * time.Minute) // 15:16
	for i := range 3 {
		f.freq.ObserveEstablishment(estAt(700+i, "internet", p3t0.Add(15*time.Minute+30*time.Second)))
		f.freq.ObserveEstablishment(estAt(800+i, dnnB, p3t0.Add(15*time.Minute+30*time.Second)))
	}
	return f
}

// windows reports both windows of dnn after they closed (the clock is moved to 15:34).
func windows(t *testing.T, f *tooFrequentFixture, dnn string) (n0, n1 int, ok0, ok1 bool) {
	t.Helper()
	n0, ok0 = f.freq.Establishments(dnn, p3t0)
	n1, ok1 = f.freq.Establishments(dnn, p3t0.Add(15*time.Minute))
	t.Logf("%s: grace window %v %d; current window %v %d", dnn, ok0, n0, ok1, n1)
	return n0, n1, ok0, ok1
}

func wantKept(t *testing.T, f *tooFrequentFixture, dnn, why string) {
	t.Helper()
	n0, n1, ok0, ok1 := windows(t, f, dnn)
	if !ok0 || n0 != 12 || !ok1 || n1 != 3 {
		t.Errorf("%s: DNN %s lost open-window data", why, dnn)
	}
	if c := f.freq.Released(dnn, 10*time.Minute, p3t0, p3t0.Add(time.Hour)); c.Reasons["periodic-time-released"] > 0 {
		t.Errorf("%s: DNN %s withheld as periodic-time-released: %v", why, dnn, c.Reasons)
	}
}

// TestPerDNNWindows: PUT changes T of DNN "internet" from 600 to 900 s and keeps DNN "ims" at 600 s.
func TestPerDNNWindows(t *testing.T) {
	before := map[string]string{
		"two events":       tfSub(tfEvt(`"internet"`, 600), tfEvt(`"`+dnnB+`"`, 600)),
		"one event, split": tfSub(tfEvt(`"internet", "`+dnnB+`"`, 600)),
	}
	after := tfSub(tfEvt(`"internet"`, 900), tfEvt(`"`+dnnB+`"`, 600))
	for name, body := range before {
		t.Run(name+"/accepted", func(t *testing.T) {
			f := perDNNSetup(t, memory.New(memory.Options{}).NBSubscriptions(), body)
			if c := f.raw(http.MethodPut, subURI(rfA), after); c != 200 {
				t.Fatalf("put: %d", c)
			}
			f.clk.Advance(18 * time.Minute) // 15:34: both windows closed
			wantKept(t, f, dnnB, "accepted T change of the other DNN")
			c := f.freq.Released("internet", 10*time.Minute, p3t0, p3t0.Add(time.Hour))
			t.Logf("internet (T changed): withheld %d reasons %v", c.Withheld, c.Reasons)
			if c.Reasons["periodic-time-released"] != 2 {
				t.Error("the discarded windows of the changed DNN are not reported as withheld")
			}
		})
		t.Run(name+"/refused", func(t *testing.T) {
			f := perDNNSetup(t, memory.New(memory.Options{}).NBSubscriptions(), body)
			// B holds internet at 600 s too, so A cannot change it: 400, nothing changes.
			if c := f.raw(http.MethodPost, evRoot+subscriptionsTemplate, tfSub(tfEvt(`"internet"`, 600))); c != 201 {
				t.Fatalf("second subscription: %d", c)
			}
			if c := f.raw(http.MethodPut, subURI(rfA), after); c != 400 {
				t.Fatalf("put: %d, want 400", c)
			}
			f.clk.Advance(18 * time.Minute)
			wantKept(t, f, dnnB, "refused PUT")
			wantKept(t, f, "internet", "refused PUT")
			assertHolds(t, f.freq, "after the refused PUT")
		})
		t.Run(name+"/store failure", func(t *testing.T) {
			st := &failingStore{NBSubscriptions: memory.New(memory.Options{}).NBSubscriptions()}
			f := perDNNSetup(t, st, body)
			st.fail.Store(true)
			if c := f.raw(http.MethodPut, subURI(rfA), after); c/100 != 5 {
				t.Fatalf("put: %d, want 5xx", c)
			}
			st.fail.Store(false)
			f.clk.Advance(18 * time.Minute)
			wantKept(t, f, dnnB, "failed PUT")
			assertHolds(t, f.freq, "after the failed PUT (old T restored)")
			// The changed DNN's windows were given up when its T was released; they are withheld.
			c := f.freq.Released("internet", 10*time.Minute, p3t0, p3t0.Add(time.Hour))
			t.Logf("internet after the failed PUT: withheld %d reasons %v", c.Withheld, c.Reasons)
		})
	}
}
