// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package upusage aggregates the user-plane usage the UPFs report (Nupf_EventExposure
// USER_DATA_USAGE_MEASURES, per PDU session) into per-slice figures, in memory only: volumes
// and packets per direction (counters), and the throughput and number of sessions of each UPF's
// latest reporting period, summed over the UPFs (gauges). No UE identity reaches it (D-ALL-7 P1):
// the data collection passes the slice, the period and the counts of each session report.
package upusage

import (
	"context"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
)

// Unknown is the slice label of reports without an S-NSSAI (a UPF that serves several slices).
const Unknown = "unknown"

// Recorder receives the per-slice figures (metrics.Metrics implements it).
type Recorder interface {
	AddSliceUserPlane(snssai string, ulBytes, dlBytes, ulPackets, dlPackets uint64)
	SetSliceUserPlaneRate(snssai string, ulBps, dlBps float64, sessions int)
}

// Rate is a slice's throughput (bit/s) and sessions over the UPFs' latest periods.
type Rate struct {
	ULBps, DLBps float64
	Sessions     int
}

// period is one UPF's latest reporting period on one slice.
type period struct {
	start, at            time.Time
	ulBytes, dlBytes     uint64
	ulPackets, dlPackets uint64
	sessions             int
}

// Aggregator implements datacollection.UserPlaneSink.
type Aggregator struct {
	staleAfter time.Duration
	clock      clock.Clock
	recorder   Recorder

	mu     sync.Mutex
	latest map[string]map[string]*period // slice -> UPF NF instance ID -> latest period
}

// New returns an aggregator. A UPF's period stops counting in the rates staleAfter after its
// end: a UPF without sessions sends no reports (TS 29.564 needs at least one item).
func New(staleAfter time.Duration, clk clock.Clock, recorder Recorder) *Aggregator {
	if clk == nil {
		clk = clock.Real{}
	}
	return &Aggregator{staleAfter: staleAfter, clock: clk, recorder: recorder, latest: map[string]map[string]*period{}}
}

// ObserveUsage adds one session report of a UPF.
func (a *Aggregator) ObserveUsage(producer string, u datacollection.Usage) {
	key := Unknown
	if u.Slice != nil {
		key = sliceload.Key(*u.Slice)
	}
	a.mu.Lock()
	byUPF := a.latest[key]
	if byUPF == nil {
		byUPF = map[string]*period{}
		a.latest[key] = byUPF
	}
	p := byUPF[producer]
	if p == nil || !p.at.Equal(u.At) {
		p = &period{start: u.Start, at: u.At}
		byUPF[producer] = p
	}
	p.ulBytes += u.ULBytes
	p.dlBytes += u.DLBytes
	p.ulPackets += u.ULPackets
	p.dlPackets += u.DLPackets
	p.sessions++
	rate := a.rateLocked(key)
	a.mu.Unlock()
	if a.recorder != nil {
		a.recorder.AddSliceUserPlane(key, u.ULBytes, u.DLBytes, u.ULPackets, u.DLPackets)
		a.recorder.SetSliceUserPlaneRate(key, rate.ULBps, rate.DLBps, rate.Sessions)
	}
}

// Forget drops a UPF that left.
func (a *Aggregator) Forget(producer string) {
	a.mu.Lock()
	var touched []string
	for key, byUPF := range a.latest {
		if _, ok := byUPF[producer]; ok {
			delete(byUPF, producer)
			touched = append(touched, key)
		}
	}
	a.mu.Unlock()
	a.publish(touched)
}

// Rate returns a slice's current figures ("1-010203", or Unknown).
func (a *Aggregator) Rate(snssai string) Rate {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.rateLocked(snssai)
}

// Run updates the rates every interval until ctx ends, so that stale periods drop out.
func (a *Aggregator) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a.mu.Lock()
			keys := make([]string, 0, len(a.latest))
			for k := range a.latest {
				keys = append(keys, k)
			}
			a.mu.Unlock()
			a.publish(keys)
		}
	}
}

func (a *Aggregator) publish(keys []string) {
	if a.recorder == nil {
		return
	}
	for _, k := range keys {
		r := a.Rate(k)
		a.recorder.SetSliceUserPlaneRate(k, r.ULBps, r.DLBps, r.Sessions)
	}
}

// rateLocked sums the UPFs' latest periods of a slice that are not stale.
func (a *Aggregator) rateLocked(key string) Rate {
	var r Rate
	now := a.clock.Now()
	for _, p := range a.latest[key] {
		secs := p.at.Sub(p.start).Seconds()
		if secs <= 0 || now.Sub(p.at) > a.staleAfter {
			continue
		}
		r.ULBps += float64(p.ulBytes) * 8 / secs
		r.DLBps += float64(p.dlBytes) * 8 / secs
		r.Sessions += p.sessions
	}
	return r
}
