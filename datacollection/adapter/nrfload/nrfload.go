// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package nrfload keeps the load the producer NFs report to the NRF (TS 29.510
// NFProfile.load and loadTimeStamp, sent in their heart-beats) as
// observation.Measurement records. It reads nothing itself: the NF status manager hands it
// the profiles it already gets from NFDiscover and NFStatusNotify, so it adds no NRF traffic.
//
// This is the standard NF load input of NF_LOAD (TS 23.288 V18.13.0 Table 6.5.2-1, "NF load"
// from the NRF), Basis observation.Basis3GPP. Values are kept in memory only, for the
// retention, one bounded series per NF instance.
//
// The Store also keeps each followed instance's NF status as each discovery saw it
// (ObserveDiscovery): the input of the NF status share of NF_LOAD (Table 6.5.3-1).
package nrfload

import (
	"sort"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Provenance constants of every measurement.
const (
	Collector = "nrf/nnrf-disc"
	SpecRef   = "TS 29.510 NFProfile.load; TS 23.288 Table 6.5.2-1"

	// maxSeriesLen caps one series whatever the retention (a heart-beat a minute is 1440 a
	// day).
	maxSeriesLen = 4096
)

// Results reported to the Recorder.
const (
	ResultStored    = "stored"
	ResultNoTime    = "stored_no_source_time"
	ResultDuplicate = "duplicate"
	ResultInvalid   = "invalid"
)

// Recorder counts the profiles seen with a load (metrics.Metrics implements it).
type Recorder interface {
	ObserveNRFLoad(nfType, result string)
}

// Store keeps the NRF-reported load per NF instance.
type Store struct {
	retention time.Duration
	clock     clock.Clock
	recorder  Recorder

	mu     sync.Mutex
	series map[string][]observation.Measurement // by NF instance ID
	status map[string]*instanceStatus           // by NF instance ID
}

// Status values recorded by ObserveDiscovery besides the NRF's own (REGISTERED, SUSPENDED,
// UNDISCOVERABLE): the instance was missing from a discovery that listed its NF type.
const StatusMissing gen.NFStatus = "MISSING"

// StatusSample is an instance's status as one discovery saw it.
type StatusSample struct {
	At     time.Time
	Status gen.NFStatus
}

// Instance is an NF instance seen in discovery.
type Instance struct {
	ID     string
	NFType string
}

type instanceStatus struct {
	nfType   string
	samples  []StatusSample
	lastSeen time.Time // the last discovery that listed the instance
}

// New returns a Store that keeps values for retention.
func New(retention time.Duration, clk clock.Clock, rec Recorder) *Store {
	if clk == nil {
		clk = clock.Real{}
	}
	return &Store{
		retention: retention, clock: clk, recorder: rec,
		series: map[string][]observation.Measurement{}, status: map[string]*instanceStatus{},
	}
}

// ObserveDiscovery records one successful discovery of nfType: the status of every
// instance it listed, and StatusMissing for every instance of that type listed within the
// retention but not now (the TossiCore NRF drops an expired profile silently).
// An instance not listed for longer than the retention gets no more samples and is then
// pruned, so instances that are gone for good (new instance IDs after restarts) do not
// accumulate.
func (s *Store) ObserveDiscovery(nfType string, profiles []gen.NrfDiscNFProfile) {
	if s == nil {
		return
	}
	now := s.clock.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]bool{}
	for _, p := range profiles {
		if string(p.NfType) != nfType || p.NfInstanceId == "" || seen[p.NfInstanceId] {
			continue
		}
		seen[p.NfInstanceId] = true
		s.addStatusLocked(p.NfInstanceId, nfType, StatusSample{At: now, Status: p.NfStatus})
		s.status[p.NfInstanceId].lastSeen = now
	}
	for id, st := range s.status {
		if st.nfType == nfType && !seen[id] && now.Sub(st.lastSeen) <= s.retention {
			s.addStatusLocked(id, nfType, StatusSample{At: now, Status: StatusMissing})
		}
	}
	s.pruneLocked(now)
}

func (s *Store) addStatusLocked(id, nfType string, sample StatusSample) {
	st := s.status[id]
	if st == nil {
		st = &instanceStatus{nfType: nfType}
		s.status[id] = st
	}
	st.samples = append(st.samples, sample)
	if len(st.samples) > maxSeriesLen {
		st.samples = append([]StatusSample(nil), st.samples[len(st.samples)-maxSeriesLen:]...)
	}
}

// Instances returns the instances with status samples in the retention, ordered by NF type
// then ID.
func (s *Store) Instances() []Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Instance, 0, len(s.status))
	for id, st := range s.status {
		out = append(out, Instance{ID: id, NFType: st.nfType})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].NFType != out[j].NFType {
			return out[i].NFType < out[j].NFType
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// StatusSamples returns a copy of an instance's status samples, oldest first.
func (s *Store) StatusSamples(nfInstanceID string) []StatusSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.status[nfInstanceID]; st != nil {
		return append([]StatusSample(nil), st.samples...)
	}
	return nil
}

// Observe records the load of one REGISTERED profile, if it has one. A profile without
// loadTimeStamp is stored at the time it was read, flagged observation.QualityNoSourceTime;
// the TossiCore NRF (rel-3.1.2) keeps the previous time when an NF sends load alone, so the
// time is the NF's, not the NRF's. The same load with the same time is stored once.
func (s *Store) Observe(p gen.NrfDiscNFProfile) {
	if s == nil || p.Load == nil || p.NfStatus != gen.NFStatusREGISTERED {
		return
	}
	nfType := string(p.NfType)
	if *p.Load < 0 || *p.Load > 100 {
		s.count(nfType, ResultInvalid)
		return
	}
	now := s.clock.Now()
	m := observation.Measurement{
		Name: observation.NFLoad, Unit: observation.UnitPercent, Value: float64(*p.Load),
		Scope: observation.Scope{NFType: nfType, NFInstanceID: p.NfInstanceId},
		Prov:  observation.Provenance{Collector: Collector, Basis: observation.Basis3GPP, SpecRef: SpecRef, Collected: now},
	}
	result := ResultStored
	if p.LoadTimeStamp != nil && !p.LoadTimeStamp.IsZero() {
		m.Time = p.LoadTimeStamp.UTC()
	} else {
		m.Time, result = now, ResultNoTime
		m.Prov.Quality |= observation.QualityNoSourceTime
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	ser := s.series[p.NfInstanceId]
	if n := len(ser); n > 0 {
		last := ser[n-1]
		sourceTimed := !m.Prov.Quality.Has(observation.QualityNoSourceTime)
		if sourceTimed && !m.Time.After(last.Time) {
			// Discovery runs every minute and returns the same heart-beat's value until the
			// next one; an older one is never stored after a newer one.
			s.count(nfType, ResultDuplicate)
			return
		}
		if !sourceTimed && last.Value == m.Value && last.Prov.Quality.Has(observation.QualityNoSourceTime) {
			s.count(nfType, ResultDuplicate)
			return
		}
	}
	ser = append(ser, m)
	if len(ser) > maxSeriesLen {
		ser = append([]observation.Measurement(nil), ser[len(ser)-maxSeriesLen:]...)
	}
	s.series[p.NfInstanceId] = ser
	s.pruneLocked(now)
	s.count(nfType, result)
}

func (s *Store) pruneLocked(now time.Time) {
	limit := now.Add(-s.retention)
	for id, st := range s.status {
		i := sort.Search(len(st.samples), func(i int) bool { return !st.samples[i].At.Before(limit) })
		switch {
		case i == len(st.samples):
			delete(s.status, id)
		case i > 0:
			st.samples = append([]StatusSample(nil), st.samples[i:]...)
		}
	}
	for id, ser := range s.series {
		i := sort.Search(len(ser), func(i int) bool { return !ser[i].Time.Before(limit) })
		switch {
		case i == len(ser):
			delete(s.series, id)
		case i > 0:
			s.series[id] = append([]observation.Measurement(nil), ser[i:]...)
		}
	}
}

// Series returns a copy of one NF instance's series, oldest first.
func (s *Store) Series(nfInstanceID string) []observation.Measurement {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]observation.Measurement(nil), s.series[nfInstanceID]...)
}

// Latest returns the newest value of every NF instance, ordered by NF type then instance.
func (s *Store) Latest() []observation.Measurement {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]observation.Measurement, 0, len(s.series))
	for _, ser := range s.series {
		out = append(out, ser[len(ser)-1])
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Scope.NFType != out[j].Scope.NFType {
			return out[i].Scope.NFType < out[j].Scope.NFType
		}
		return out[i].Scope.NFInstanceID < out[j].Scope.NFInstanceID
	})
	return out
}

func (s *Store) count(nfType, result string) {
	if s.recorder != nil {
		s.recorder.ObserveNRFLoad(nfType, result)
	}
}
