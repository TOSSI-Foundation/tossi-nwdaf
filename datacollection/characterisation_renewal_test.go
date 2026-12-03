// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Characterisation of renewal failures for all-NF stage 2, written before the producer-kind
// refactor and run against the code it replaces: a renewal answered 503 is retried after
// retry.initial with the subscription left ACTIVE and its expiry unchanged; a renewal answered 404
// subscribes again under the same correlation ID. Against the fakeProducer test double; logic
// level only.

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// advanceTo lets the loop run until the clock reaches at, one sleep at a time.
func (h *harness) advanceTo(at time.Time) {
	h.t.Helper()
	for h.clk.Now().Before(at) {
		d, ok := h.clk.WaitForTimer(5 * time.Second)
		if !ok {
			h.t.Fatalf("the manager does not sleep at %s", h.clk.Now())
		}
		h.clk.Advance(min(d, at.Sub(h.clk.Now())))
	}
}

// TestCharacteriseRenewalFailures: for each kind, a 10-minute subscription renewed at 9 minutes.
// The first renewal is answered 503: the subscription stays ACTIVE with its expiry, and the
// renewal is repeated after retry.initial (10 s), which succeeds. Before the next renewal the
// producer loses the subscription: the renewal is answered 404 and the NWDAF subscribes again,
// with the same correlation ID.
func TestCharacteriseRenewalFailures(t *testing.T) {
	for _, tc := range []struct {
		kind        store.Kind
		renewMethod string
		collection  string
		producer    func(*harness) *fakeProducer
		enable      func(*Options)
	}{
		{
			store.KindAMFEventExposure, http.MethodPatch, collAMF, func(h *harness) *fakeProducer { return h.amf },
			func(o *Options) { o.AMF.RequestedExpiry = 10 * time.Minute },
		},
		{
			store.KindSMFEventExposure, http.MethodPut, collSMF, func(h *harness) *fakeProducer { return h.smf },
			func(o *Options) { o.SMF.RequestedExpiry = 10 * time.Minute },
		},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			s := setup{amfMode: modeSpec, smfMode: modeSpec, opts: tc.enable}
			if tc.kind == store.KindAMFEventExposure {
				s.amfEnabled = true
			} else {
				s.smfEnabled = true
				s.before = func(h *harness) { h.smf.smfFeatures = "30024" }
			}
			h := start(t, s)
			p := tc.producer(h)
			h.eventually("ACTIVE", func() bool { return h.state(tc.kind) == store.StateActive })
			first := h.sub(tc.kind)

			p.fail(http.StatusServiceUnavailable)
			h.advanceTo(t0.Add(9 * time.Minute))
			h.eventually("the failed renewal", func() bool {
				s := h.sub(tc.kind)
				return strings.Contains(s.LastError, "503")
			})
			failed := h.sub(tc.kind)
			if failed.State != store.StateActive || !failed.Expiry.Equal(t0.Add(10*time.Minute)) || failed.CorrID != first.CorrID {
				t.Errorf("after a 503 renewal: %s, expiry %v, corr %s; want ACTIVE, %v, %s", failed.State, failed.Expiry,
					failed.CorrID, t0.Add(10*time.Minute), first.CorrID)
			}
			// The repeat is due retry.initial (10 s, jitter off) later; the loop sleeps exactly that.
			h.advance(10 * time.Second)
			h.eventually("the repeated renewal", func() bool {
				s := h.sub(tc.kind)
				return s.State == store.StateActive && s.Expiry.Equal(t0.Add(19*time.Minute+10*time.Second)) && s.LastError == ""
			})

			p.drop("1")
			// Renewed at 9m10s for 10 min: the next renewal is due 1 min before expiry, at 18m10s.
			h.advanceTo(t0.Add(18*time.Minute + 10*time.Second))
			h.eventually("subscribed again", func() bool {
				s := h.sub(tc.kind)
				return s.State == store.StateActive && strings.HasSuffix(s.ResourceURI, tc.collection+"/2") && s.CorrID == first.CorrID
			})
			var got []string
			for _, r := range p.log() {
				got = append(got, r.Method+" "+r.Path)
			}
			want := []string{
				http.MethodPost + " " + tc.collection,
				tc.renewMethod + " " + tc.collection + "/1", // 503
				tc.renewMethod + " " + tc.collection + "/1", // 200
				tc.renewMethod + " " + tc.collection + "/1", // 404
				http.MethodPost + " " + tc.collection,
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("requests:\n got  %v\n want %v", got, want)
			}
		})
	}
}
