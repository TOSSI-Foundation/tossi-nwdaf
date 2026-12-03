// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package nrfload

import (
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

const amfID = "8f028760-dd91-5b19-8181-b45e2f446da6"

var t0 = time.Date(2026, 10, 24, 9, 48, 30, 0, time.UTC)

type counts struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *counts) ObserveNRFLoad(nfType, result string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[nfType+"/"+result]++
}

func (c *counts) get(k string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[k]
}

func profile(id string, t gen.NFType, load *int, ts *time.Time) gen.NrfDiscNFProfile {
	return gen.NrfDiscNFProfile{NfInstanceId: id, NfType: t, NfStatus: gen.NFStatusREGISTERED, Load: load, LoadTimeStamp: ts}
}

func ptr[T any](v T) *T { return &v }

func TestObserveStoresTheReportedLoad(t *testing.T) {
	clk := clock.NewManual(t0)
	rec := &counts{}
	s := New(time.Hour, clk, rec)

	// A load an AMF heart-beat left in the TossiCore NRF, with its loadTimeStamp.
	ts := time.Date(2026, 10, 24, 9, 48, 19, 0, time.UTC)
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(2), &ts))
	got := s.Series(amfID)
	if len(got) != 1 {
		t.Fatalf("series %+v", got)
	}
	want := observation.Measurement{
		Time: ts, Name: observation.NFLoad, Unit: observation.UnitPercent, Value: 2,
		Scope: observation.Scope{NFType: "AMF", NFInstanceID: amfID},
		Prov:  observation.Provenance{Collector: Collector, Basis: observation.Basis3GPP, SpecRef: SpecRef, Collected: t0},
	}
	if got[0] != want {
		t.Errorf("measurement %+v, want %+v", got[0], want)
	}

	// The next discovery returns the same heart-beat's value: stored once.
	clk.Advance(time.Minute)
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(2), &ts))
	if n := len(s.Series(amfID)); n != 1 || rec.get("AMF/"+ResultDuplicate) != 1 {
		t.Errorf("repeated value: %d stored, duplicates %d", n, rec.get("AMF/"+ResultDuplicate))
	}

	// A newer heart-beat is stored, an older one never after it.
	newer := ts.Add(time.Minute)
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(7), &newer))
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(3), &ts))
	if ser := s.Series(amfID); len(ser) != 2 || ser[1].Value != 7 {
		t.Errorf("series %+v, want [2 7]", ser)
	}
	if rec.get("AMF/"+ResultStored) != 2 {
		t.Errorf("counts %v", rec.n)
	}
}

func TestObserveIgnoresAndRejects(t *testing.T) {
	rec := &counts{}
	s := New(time.Hour, clock.NewManual(t0), rec)
	ts := t0
	s.Observe(profile(amfID, gen.NFTypeAMF, nil, &ts)) // no load: the NFs do not send it by default
	suspended := profile(amfID, gen.NFTypeAMF, ptr(5), &ts)
	suspended.NfStatus = gen.NFStatusSUSPENDED
	s.Observe(suspended)
	if s.Latest() != nil && len(s.Latest()) != 0 {
		t.Errorf("stored %+v", s.Latest())
	}
	// Out of range: the TossiCore NRF stores it (and then breaks the profile); never kept here.
	for _, v := range []int{-1, 101, 150} {
		s.Observe(profile(amfID, gen.NFTypeAMF, ptr(v), &ts))
	}
	if len(s.Series(amfID)) != 0 || rec.get("AMF/"+ResultInvalid) != 3 {
		t.Errorf("out-of-range loads: series %+v, invalid %d", s.Series(amfID), rec.get("AMF/"+ResultInvalid))
	}
	var nilStore *Store
	nilStore.Observe(profile(amfID, gen.NFTypeAMF, ptr(1), &ts)) // a disabled store is nil
}

func TestObserveWithoutSourceTime(t *testing.T) {
	clk := clock.NewManual(t0)
	rec := &counts{}
	s := New(time.Hour, clk, rec)
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(41), nil))
	clk.Advance(time.Minute)
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(41), nil)) // unchanged: once
	clk.Advance(time.Minute)
	s.Observe(profile(amfID, gen.NFTypeAMF, ptr(42), nil))
	ser := s.Series(amfID)
	if len(ser) != 2 || !ser[0].Prov.Quality.Has(observation.QualityNoSourceTime) ||
		!ser[0].Time.Equal(t0) || !ser[1].Time.Equal(t0.Add(2*time.Minute)) {
		t.Errorf("series %+v", ser)
	}
	if rec.get("AMF/"+ResultNoTime) != 2 || rec.get("AMF/"+ResultDuplicate) != 1 {
		t.Errorf("counts %v", rec.n)
	}
}

func TestRetentionAndLatest(t *testing.T) {
	clk := clock.NewManual(t0)
	s := New(10*time.Minute, clk, nil)
	smf := "4ca692ec-e662-4de2-b90c-365e1f211b90"
	for i := 0; i < 20; i++ {
		ts := clk.Now()
		s.Observe(profile(amfID, gen.NFTypeAMF, ptr(i), &ts))
		s.Observe(profile(smf, gen.NFTypeSMF, ptr(50+i), &ts))
		clk.Advance(time.Minute)
	}
	// The last observation at t0+19m keeps the values from t0+9m on.
	if ser := s.Series(amfID); len(ser) != 11 || ser[0].Value != 9 || ser[10].Value != 19 {
		t.Errorf("retained %d values from %v", len(ser), ser[0].Value)
	}
	latest := s.Latest()
	if len(latest) != 2 || latest[0].Scope.NFType != "AMF" || latest[0].Value != 19 || latest[1].Value != 69 {
		t.Errorf("latest %+v", latest)
	}
	clk.Advance(time.Hour)
	ts := clk.Now()
	s.Observe(profile(smf, gen.NFTypeSMF, ptr(1), &ts))
	if len(s.Series(amfID)) != 0 || len(s.Latest()) != 1 {
		t.Errorf("an instance that stopped reporting was not dropped after the retention")
	}
}

func disc(id string, t gen.NFType, st gen.NFStatus) gen.NrfDiscNFProfile {
	return gen.NrfDiscNFProfile{NfInstanceId: id, NfType: t, NfStatus: st}
}

// TestObserveDiscoveryStatus (NF_LOAD status input): each discovery records the
// status of the instances listed; an instance of the type listed before but not now is
// MISSING; other types, other-type entries and repeated entries are not recorded twice.
func TestObserveDiscoveryStatus(t *testing.T) {
	clk := clock.NewManual(t0)
	s := New(time.Hour, clk, nil)
	const amf1, amf2, smf1 = "a1", "a2", "s1"
	s.ObserveDiscovery(string(gen.NFTypeAMF), []gen.NrfDiscNFProfile{
		disc(amf1, gen.NFTypeAMF, gen.NFStatusREGISTERED), disc(amf1, gen.NFTypeAMF, gen.NFStatusREGISTERED),
		disc(amf2, gen.NFTypeAMF, gen.NFStatusSUSPENDED), disc(smf1, gen.NFTypeSMF, gen.NFStatusREGISTERED),
	})
	s.ObserveDiscovery("SMF", []gen.NrfDiscNFProfile{disc(smf1, gen.NFTypeSMF, gen.NFStatusUNDISCOVERABLE)})
	clk.Advance(time.Minute)
	s.ObserveDiscovery(string(gen.NFTypeAMF), []gen.NrfDiscNFProfile{disc(amf1, gen.NFTypeAMF, gen.NFStatusREGISTERED)})

	if got := s.Instances(); len(got) != 3 || got[0] != (Instance{ID: amf1, NFType: string(gen.NFTypeAMF)}) || got[2] != (Instance{ID: smf1, NFType: string(gen.NFTypeSMF)}) {
		t.Errorf("instances %+v", got)
	}
	want := map[string][]gen.NFStatus{
		amf1: {gen.NFStatusREGISTERED, gen.NFStatusREGISTERED},
		amf2: {gen.NFStatusSUSPENDED, StatusMissing},
		smf1: {gen.NFStatusUNDISCOVERABLE}, // the AMF discovery's SMF entry is ignored
	}
	for id, statuses := range want {
		got := s.StatusSamples(id)
		if len(got) != len(statuses) {
			t.Errorf("%s: %+v, want %v", id, got, statuses)
			continue
		}
		for i := range got {
			if got[i].Status != statuses[i] {
				t.Errorf("%s[%d] %s, want %s", id, i, got[i].Status, statuses[i])
			}
		}
	}
	if got := s.StatusSamples(amf2); !got[1].At.Equal(t0.Add(time.Minute)) {
		t.Errorf("MISSING at %v", got[1].At)
	}
}

// TestGoneInstanceIsPruned: an instance not listed for longer than the retention gets no
// more MISSING samples and is then dropped (instance IDs that change at restarts must not
// accumulate, nor be reported unregistered for ever).
func TestGoneInstanceIsPruned(t *testing.T) {
	clk := clock.NewManual(t0)
	s := New(time.Hour, clk, nil)
	s.ObserveDiscovery(string(gen.NFTypeAMF), []gen.NrfDiscNFProfile{disc("old", gen.NFTypeAMF, gen.NFStatusREGISTERED)})
	for i := 0; i < 130; i++ { // a discovery a minute for 2 h 10 min, "old" never listed again
		clk.Advance(time.Minute)
		s.ObserveDiscovery(string(gen.NFTypeAMF), []gen.NrfDiscNFProfile{disc("new", gen.NFTypeAMF, gen.NFStatusREGISTERED)})
	}
	if got := s.StatusSamples("old"); got != nil {
		t.Errorf("gone instance kept: %d samples, last %+v", len(got), got[len(got)-1])
	}
	if got := s.Instances(); len(got) != 1 || got[0].ID != "new" {
		t.Errorf("instances %+v", got)
	}
	if n := len(s.StatusSamples("new")); n != 61 {
		t.Errorf("new: %d samples, want the 61 of the last hour", n)
	}
}
