// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Aggregates only (privacy rule: no UE identifier): the numbers of UEs per slice in AMF
// UES_IN_AREA_REPORTs for an S-NSSAI area reach the UesInArea sink; an AMF that leaves is
// forgotten.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type uesSink struct {
	mu        sync.Mutex
	observed  []string // "producer slice n"
	forgotten []string
}

func (s *uesSink) ObserveUesInArea(producer string, slice gen.Snssai, n int, _ time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observed = append(s.observed, producer+" "+sliceload.Key(slice)+" "+string(rune('0'+n)))
}

func (s *uesSink) Forget(producer string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgotten = append(s.forgotten, producer)
}

func (s *uesSink) snapshot() ([]string, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.observed...), append([]string(nil), s.forgotten...)
}

// TestUesInAreaCounted: the immediate report and each notification of UES_IN_AREA_REPORT give the
// sink the AMF, the S-NSSAI and the number; the AMF leaving the inventory is passed on.
func TestUesInAreaCounted(t *testing.T) {
	sd := "010203"
	slice := gen.Snssai{Sst: 1, Sd: &sd}
	area := []gen.AmfEventArea{{SNssai: &slice}}
	sink := &uesSink{}
	h := start(t, setup{
		amfMode: modeSDCore, amfEnabled: true,
		opts: func(o *Options) {
			o.UesInArea = sink
			o.AMF.Events = append(o.AMF.Events, gen.AmfEvent{Type: gen.UESINAREAREPORT, ImmediateFlag: ptr(true), AreaList: &area})
		},
		before: func(h *harness) {
			h.amf.reports = []gen.AmfEventReport{{
				Type: gen.UESINAREAREPORT, State: gen.AmfEventState{Active: true}, TimeStamp: t0, AnyUe: ptr(true),
				NumberOfUes: ptr(3), AreaList: &area,
			}}
		},
	})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	corr := h.sub(store.KindAMFEventExposure).CorrID
	raw := `{"notifyCorrelationId":"` + corr + `","reportList":[{"type":"UES_IN_AREA_REPORT","state":{"active":true},` +
		`"timeStamp":"2026-10-19T12:00:05Z","anyUe":true,"numberOfUes":5,"areaList":[{"sNssai":{"sst":1,"sd":"010203"}}]}]}`
	if pd := h.m.AmfNotification(context.Background(), corr, []byte(raw), notification[gen.AmfEventNotification](t, raw)); pd != nil {
		t.Fatalf("notification: %+v", *pd)
	}
	h.inv.Remove(amfID)
	h.eventually("GONE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateGone })
	observed, forgotten := sink.snapshot()
	if want := []string{amfID + " 1-010203 3", amfID + " 1-010203 5"}; len(observed) != 2 || observed[0] != want[0] || observed[1] != want[1] {
		t.Errorf("observed %q, want %q", observed, want)
	}
	if len(forgotten) != 1 || forgotten[0] != amfID {
		t.Errorf("forgotten %q, want the AMF that left", forgotten)
	}
}

// taSink also takes the counts per tracking area (TASink).
type taSink struct {
	uesSink
	tas []string // "producer tac n"
}

func (s *taSink) ObserveUesInTA(producer string, tai gen.Tai, n int, _ time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tas = append(s.tas, producer+" "+tai.Tac+" "+string(rune('0'+n)))
}

// TestUesInTACounted: a UES_IN_AREA_REPORT for a tracking area list of one TAI reaches a TASink
// with the AMF, the TAI and the number, not the per-slice method.
func TestUesInTACounted(t *testing.T) {
	tais := []gen.Tai{{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}}
	area := []gen.AmfEventArea{{PresenceInfo: &gen.PresenceInfo{TrackingAreaList: &tais}}}
	sink := &taSink{}
	h := start(t, setup{
		amfMode: modeSDCore, amfEnabled: true,
		opts: func(o *Options) {
			o.UesInArea = sink
			o.AMF.Events = append(o.AMF.Events, gen.AmfEvent{Type: gen.UESINAREAREPORT, ImmediateFlag: ptr(true), AreaList: &area})
		},
		before: func(h *harness) {
			h.amf.reports = []gen.AmfEventReport{{
				Type: gen.UESINAREAREPORT, State: gen.AmfEventState{Active: true}, TimeStamp: t0, AnyUe: ptr(true),
				NumberOfUes: ptr(4), AreaList: &area,
			}}
		},
	})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	corr := h.sub(store.KindAMFEventExposure).CorrID
	raw := `{"notifyCorrelationId":"` + corr + `","reportList":[{"type":"UES_IN_AREA_REPORT","state":{"active":true},` +
		`"timeStamp":"2026-10-19T12:00:05Z","anyUe":true,"numberOfUes":2,"areaList":[{"presenceInfo":{"trackingAreaList":` +
		`[{"plmnId":{"mcc":"001","mnc":"01"},"tac":"000001"}]}}]}]}`
	if pd := h.m.AmfNotification(context.Background(), corr, []byte(raw), notification[gen.AmfEventNotification](t, raw)); pd != nil {
		t.Fatalf("notification: %+v", *pd)
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if want := []string{amfID + " 000001 4", amfID + " 000001 2"}; len(sink.tas) != 2 || sink.tas[0] != want[0] || sink.tas[1] != want[1] || len(sink.observed) != 0 {
		t.Errorf("per TA %q (want %q), per slice %q", sink.tas, want, sink.observed)
	}
}
