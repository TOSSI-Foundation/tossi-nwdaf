// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// The limited TOO_FREQUENT_SERVICE_ACCESS: the SUPI, DNN and
// timestamp of an accepted SMF PDU_SES_EST reach the UeSessions sink (ueprivate.Frequency, which
// pseudonymises the SUPI at once) and nothing else; other events, reports without a DNN and resends
// do not.

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

type sessionSink struct {
	mu  sync.Mutex
	got []string
}

func (s *sessionSink) ObserveEstablishment(e SessionEstablishment) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pdu := "none"
	if e.PDUSessionID != nil {
		pdu = strconv.Itoa(*e.PDUSessionID)
	}
	s.got = append(s.got, e.SUPI+" "+e.DNN+" "+pdu+" "+e.At.UTC().Format(time.RFC3339)+" "+e.Subscription+" "+e.Producer)
}

func (s *sessionSink) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.got...)
}

func TestSessionEstablishmentToUeSessions(t *testing.T) {
	sink := &sessionSink{}
	h := start(t, setup{smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) { o.UeSessions = sink }})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	corr := h.sub(store.KindSMFEventExposure).CorrID
	send := func(raw string) {
		t.Helper()
		var n gen.NsmfEventExposureNotification
		if err := json.Unmarshal([]byte(raw), &n); err != nil {
			t.Fatal(err)
		}
		if pd := h.m.SmfNotification(context.Background(), corr, []byte(raw), n); pd != nil {
			t.Fatalf("notification: %+v", *pd)
		}
	}
	supi := testids.SUPI(4)
	body := func(ev, ts, extra string) string {
		return `{"notifId":"` + corr + `","eventNotifs":[{"event":"` + ev + `","timeStamp":"` + ts + `","supi":"` + supi + `","pduSeId":5` + extra + `}]}`
	}
	est := body("PDU_SES_EST", "2026-11-29T09:00:05Z", `,"dnn":"internet"`)
	send(est)
	send(est) // a resend within the duplicate window: once
	send(body("PDU_SES_REL", "2026-11-29T09:01:05Z", `,"dnn":"internet"`))
	send(body("PDU_SES_EST", "2026-11-29T09:02:05Z", "")) // no DNN: passed on as is (the sink withholds its window)
	got := sink.list()
	want := []string{
		supi + " internet 5 2026-11-29T09:00:05Z " + corr + " " + smfID,
		supi + "  5 2026-11-29T09:02:05Z " + corr + " " + smfID,
	}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("%d observations, or not the identity sent (values not printed)", len(got))
	}
}

// frequencySink adapts a real ueprivate.Frequency, as the service does.
type frequencySink struct{ f *ueprivate.Frequency }

func (s frequencySink) ObserveEstablishment(e SessionEstablishment) {
	s.f.ObserveEstablishment(ueprivate.Establishment{
		Subscription: e.Subscription, Producer: e.Producer,
		SUPI: e.SUPI, DNN: e.DNN, PDUSessionID: e.PDUSessionID, At: e.At,
	})
}

// TestCrossBatchDuplicateDropped: the same event in two notifications with different bodies passes
// the body digest (recent.go) but is dropped by the window's fingerprint.
func TestCrossBatchDuplicateDropped(t *testing.T) {
	var h *harness
	var freq *ueprivate.Frequency
	h = start(t, setup{smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) {
		freq = ueprivate.NewFrequency(ueprivate.FrequencyOptions{Now: o.Clock.Now})
		o.UeSessions = frequencySink{freq}
	}})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	if _, err := freq.Activate("internet", 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	corr := h.sub(store.KindSMFEventExposure).CorrID
	now := h.clk.Now().UTC()
	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	evA := `{"event":"PDU_SES_EST","timeStamp":"` + at(time.Second) + `","supi":"` + testids.SUPI(5) + `","pduSeId":5,"dnn":"internet"}`
	evB := `{"event":"PDU_SES_EST","timeStamp":"` + at(2*time.Second) + `","supi":"` + testids.SUPI(6) + `","pduSeId":5,"dnn":"internet"}`
	for _, raw := range []string{
		`{"notifId":"` + corr + `","eventNotifs":[` + evA + `]}`,
		`{"notifId":"` + corr + `","eventNotifs":[` + evB + `,` + evA + `]}`, // another batch, same event A
	} {
		var n gen.NsmfEventExposureNotification
		if err := json.Unmarshal([]byte(raw), &n); err != nil {
			t.Fatal(err)
		}
		if pd := h.m.SmfNotification(context.Background(), corr, []byte(raw), n); pd != nil {
			t.Fatalf("notification: %+v", *pd)
		}
	}
	if s := freq.Stats(); s.Duplicates != 1 {
		t.Fatalf("stats %+v, want one duplicate", s)
	}
}

type collectionSink struct {
	mu     sync.Mutex
	states []bool
	marks  int
}

func (s *collectionSink) CollectionState(complete bool, _ time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := len(s.states); n == 0 || s.states[n-1] != complete {
		s.states = append(s.states, complete)
	}
}

func (s *collectionSink) MarkIncomplete(from, to time.Time, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if reason == "smf-restart" && to.Sub(from) >= 5*time.Minute {
		s.marks++
	}
}

func (s *collectionSink) get() ([]bool, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]bool(nil), s.states...), s.marks
}

// TestSMFCollectionState: the release check of TOO_FREQUENT_SERVICE_ACCESS is told every change of
// SMF collection completeness (complete only with every SMF subscription ACTIVE or RENEWING), and
// an SMF instance appearing or leaving marks the recent past incomplete (the NWDAF learns of an SMF
// restart, which takes a new instance ID, only after the fact).
func TestSMFCollectionState(t *testing.T) {
	sink := &collectionSink{}
	h := start(t, setup{
		smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) { o.SMFCollection = sink },
		before: func(h *harness) { h.smf.smfFeatures = "4" }, // PduSessionStatus: PDU_SES_EST is served
	})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	states, marks := sink.get()
	if len(states) < 2 || states[0] || !states[len(states)-1] || marks != 1 {
		t.Fatalf("after start: states %v marks %d, want incomplete then complete and one instance mark", states, marks)
	}
	h.inv.Remove(smfID)
	h.eventually("SMF GONE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateGone })
	states, marks = sink.get()
	if states[len(states)-1] || marks != 2 {
		t.Errorf("after the SMF left: states %v marks %d, want incomplete and a second mark", states, marks)
	}
}

// TestSMFCollectionNeedsPduSesEstServed: an ACTIVE SMF subscription whose SMF did not negotiate
// PduSessionStatus does not report PDU_SES_EST, so collection is never complete.
func TestSMFCollectionNeedsPduSesEstServed(t *testing.T) {
	sink := &collectionSink{}
	h := start(t, setup{
		smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) { o.SMFCollection = sink },
		before: func(h *harness) { h.smf.smfFeatures = "1" }, // not PduSessionStatus
	})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	if states, _ := sink.get(); len(states) == 0 || states[len(states)-1] {
		t.Fatalf("states %v: complete without PDU_SES_EST served", states)
	}
}

// TestUnservedOfReadBack: after an NWDAF restart, a kept SMF subscription's served events come from
// the supportedFeatures read back; unreadable features are unknown (not served).
func TestUnservedOfReadBack(t *testing.T) {
	k := &smfKind{}
	sub := func(sf *string) fetched {
		return fetched{subscription: gen.NsmfEventExposure{
			SupportedFeatures: sf,
			EventSubs:         []gen.NsmfEventSubscription{{Event: gen.SmfEventPDUSESEST}, {Event: gen.SmfEventUEIPCH}},
		}}
	}
	four, none, bad := "4", "0", "zz"
	if u, ok := k.unservedOf(sub(&four)); !ok || len(u) != 0 {
		t.Errorf("PduSessionStatus negotiated: %v %v", u, ok)
	}
	if u, ok := k.unservedOf(sub(&none)); !ok || len(u) != 1 || u[0] != string(gen.SmfEventPDUSESEST) {
		t.Errorf("not negotiated: %v %v", u, ok)
	}
	if u, ok := k.unservedOf(sub(nil)); !ok || len(u) != 1 {
		t.Errorf("no features: %v %v", u, ok)
	}
	if _, ok := k.unservedOf(sub(&bad)); ok {
		t.Error("unreadable features treated as known")
	}
	if _, ok := k.unservedOf(fetched{}); ok {
		t.Error("no subscription treated as known")
	}
}
