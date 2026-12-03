// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package uecount keeps, in memory, the number of UEs registered on each network slice as the
// AMFs report it: Namf_EventExposure UES_IN_AREA_REPORT with an S-NSSAI area (TS 23.288 Table
// 6.3.2-1, "Number of UEs served by the AMF ... per S-NSSAI"). It holds, per slice, the latest
// number each AMF reported and the series of their sum, within a retention period: the input of
// numOfUes (NSI_LOAD_LEVEL) and NUM_OF_UE (NETWORK_PERFORMANCE), whose engines are not decided yet.
//
// Counts only (D-ALL-7 P1): the reports carry no UE identity, and nothing here is stored.
package uecount

import (
	"slices"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// Sample is the number of UEs registered on a slice, summed over the AMFs, from At on.
type Sample struct {
	At  time.Time
	UEs int
}

// Recorder receives the current sum per slice (metrics.Metrics: nwdaf_slice_registered_ues).
type Recorder interface {
	SetSliceRegisteredUEs(snssai string, n int)
}

// Counter is safe for concurrent use.
type Counter struct {
	retention time.Duration
	clock     clock.Clock
	recorder  Recorder

	mu     sync.Mutex
	latest map[string]map[string]int // slice key -> AMF NF instance ID -> number
	series map[string][]Sample       // slice key -> sums, oldest first
}

// New returns a Counter that keeps the sums of the last retention; recorder may be nil.
func New(retention time.Duration, clk clock.Clock, recorder Recorder) *Counter {
	if clk == nil {
		clk = clock.Real{}
	}
	return &Counter{
		retention: retention, clock: clk, recorder: recorder,
		latest: map[string]map[string]int{}, series: map[string][]Sample{},
	}
}

// ObserveUesInArea records that the AMF producer reported n UEs on slice at the given time (the
// report's time stamp; now when it has none).
func (c *Counter) ObserveUesInArea(producer string, slice gen.Snssai, n int, at time.Time) {
	if at.IsZero() {
		at = c.clock.Now()
	}
	key := sliceload.Key(slice)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.latest[key] == nil {
		c.latest[key] = map[string]int{}
	}
	c.latest[key][producer] = n
	c.append(key, at)
}

// Forget drops what the AMF producer reported: it left (its subscription is GONE).
func (c *Counter) Forget(producer string) {
	now := c.clock.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, byAMF := range c.latest {
		if _, ok := byAMF[producer]; ok {
			delete(byAMF, producer)
			c.append(key, now)
		}
	}
}

// append adds the current sum of key at at and drops the samples that ended before the
// retention. c.mu is held.
func (c *Counter) append(key string, at time.Time) {
	sum := 0
	for _, n := range c.latest[key] {
		sum += n
	}
	s := c.series[key]
	if len(s) > 0 && at.Before(s[len(s)-1].At) {
		at = s[len(s)-1].At // a report older than the last change counts from the last change
	}
	s = append(s, Sample{At: at, UEs: sum})
	cutoff := c.clock.Now().Add(-c.retention)
	for len(s) > 1 && !s[1].At.After(cutoff) {
		s = s[1:]
	}
	c.series[key] = s
	if c.recorder != nil {
		c.recorder.SetSliceRegisteredUEs(key, sum)
	}
}

// Current returns the latest sum for slice, and whether any AMF has reported it.
func (c *Counter) Current(slice gen.Snssai) (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.series[sliceload.Key(slice)]
	if len(s) == 0 {
		return 0, false
	}
	return s[len(s)-1].UEs, true
}

// Samples returns the sums in effect over [from, to]: the one in effect at from (if any), then
// each change up to to, oldest first.
func (c *Counter) Samples(slice gen.Snssai, from, to time.Time) []Sample {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.series[sliceload.Key(slice)]
	start := 0
	for i, x := range s {
		if !x.At.After(from) {
			start = i
		}
	}
	var out []Sample
	for _, x := range s[start:] {
		if x.At.After(to) {
			break
		}
		out = append(out, x)
	}
	return slices.Clone(out)
}
