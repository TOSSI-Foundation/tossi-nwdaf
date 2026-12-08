// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// amfSink records the AMF collection states and the instance-change marks.
type amfSink struct {
	mu     sync.Mutex
	states []bool
	marks  int
}

func (s *amfSink) CollectionState(complete bool, _ time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := len(s.states); n == 0 || s.states[n-1] != complete {
		s.states = append(s.states, complete)
	}
}

func (s *amfSink) MarkIncomplete(from, to time.Time, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if reason == "amf-change" && to.Sub(from) >= 5*time.Minute {
		s.marks++
	}
}

func (s *amfSink) get() ([]bool, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]bool(nil), s.states...), s.marks
}

// TestAMFCollectionState (collection-state guard): the ping-pong windows are told
// every change of AMF collection completeness (complete only with every AMF subscription ACTIVE or
// RENEWING), and an AMF instance appearing or leaving marks the recent past incomplete. The state
// depends on the subscriptions only.
func TestAMFCollectionState(t *testing.T) {
	sink := &amfSink{}
	h := start(t, setup{amfMode: modeSpec, amfEnabled: true, opts: func(o *Options) { o.AMFCollection = sink }})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	states, marks := sink.get()
	if len(states) < 2 || states[0] || !states[len(states)-1] || marks != 1 {
		t.Fatalf("after start: states %v marks %d, want incomplete then complete and one instance mark", states, marks)
	}
	h.inv.Remove(amfID)
	h.eventually("AMF GONE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateGone })
	states, marks = sink.get()
	if states[len(states)-1] || marks != 2 {
		t.Errorf("after the AMF left: states %v marks %d, want incomplete and a second mark", states, marks)
	}
}

// TestAMFCollectionIncompleteWithoutAMF: with AMF collection disabled no AMF is followed, so the
// collection is never complete (the windows answer unavailable, not "no exception").
func TestAMFCollectionIncompleteWithoutAMF(t *testing.T) {
	sink := &amfSink{}
	h := start(t, setup{amfMode: modeSpec, smfMode: modeSpec, smfEnabled: true, opts: func(o *Options) { o.AMFCollection = sink }})
	h.eventually("SMF subscribed", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	if states, _ := sink.get(); len(states) == 0 || states[len(states)-1] {
		t.Fatalf("states %v: complete without any AMF", states)
	}
}
