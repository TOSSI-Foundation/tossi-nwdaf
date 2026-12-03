// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package upusage

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

const (
	upf1, upf2 = "upf-1", "upf-2"
	key        = "1-010203"
)

var t0 = time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)

type rec struct {
	mu      sync.Mutex
	bytes   map[string][2]uint64 // slice -> ul, dl
	packets map[string][2]uint64
	rate    map[string]Rate
}

func newRec() *rec {
	return &rec{bytes: map[string][2]uint64{}, packets: map[string][2]uint64{}, rate: map[string]Rate{}}
}

func (r *rec) AddSliceUserPlane(s string, ulB, dlB, ulP, dlP uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, p := r.bytes[s], r.packets[s]
	r.bytes[s] = [2]uint64{b[0] + ulB, b[1] + dlB}
	r.packets[s] = [2]uint64{p[0] + ulP, p[1] + dlP}
}

func (r *rec) SetSliceUserPlaneRate(s string, ul, dl float64, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rate[s] = Rate{ULBps: ul, DLBps: dl, Sessions: n}
}

func usage(slice *gen.Snssai, start, at time.Time, ulB, dlB uint64) datacollection.Usage {
	return datacollection.Usage{Slice: slice, Start: start, At: at, ULBytes: ulB, DLBytes: dlB, ULPackets: ulB / 100, DLPackets: dlB / 100}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

func TestAggregatePerSlice(t *testing.T) {
	clk := clock.NewManual(t0.Add(30 * time.Second))
	r := newRec()
	a := New(70*time.Second, clk, r)
	sd := "010203"
	slice := &gen.Snssai{Sst: 1, Sd: &sd}
	end := t0.Add(30 * time.Second)

	// UPF 1, one period of 30 s: two sessions. UPF 2: one session. One report without a slice.
	a.ObserveUsage(upf1, usage(slice, t0, end, 30_000, 300_000))
	a.ObserveUsage(upf1, usage(slice, t0, end, 7_500, 0))
	a.ObserveUsage(upf2, usage(slice, t0, end, 0, 75_000))
	a.ObserveUsage(upf2, usage(nil, t0, end, 3_000, 0))

	got := a.Rate(key)
	// UL (30 000 + 7 500) B * 8 / 30 s = 10 000 bit/s; DL (300 000 + 75 000) B * 8 / 30 s = 100 000 bit/s.
	if !near(got.ULBps, 10_000) || !near(got.DLBps, 100_000) || got.Sessions != 3 {
		t.Errorf("slice %s: %+v, want 10 kbit/s UL, 100 kbit/s DL, 3 sessions", key, got)
	}
	if u := a.Rate(Unknown); !near(u.ULBps, 800) || u.Sessions != 1 {
		t.Errorf("reports without a slice: %+v, want 800 bit/s UL and 1 session under %q", u, Unknown)
	}
	if b := r.bytes[key]; b != [2]uint64{37_500, 375_000} {
		t.Errorf("counted bytes %v, want UL 37500 and DL 375000", b)
	}
	if p := r.packets[key]; p != [2]uint64{375, 3_750} {
		t.Errorf("counted packets %v", p)
	}
	if rr := r.rate[key]; !near(rr.DLBps, 100_000) || rr.Sessions != 3 {
		t.Errorf("recorded rate %+v", rr)
	}

	// The next period replaces UPF 1's: the rate is the latest period, the counters keep adding.
	next := end.Add(30 * time.Second)
	clk.Advance(30 * time.Second)
	a.ObserveUsage(upf1, usage(slice, end, next, 3_000, 0))
	if got := a.Rate(key); !near(got.ULBps, 800) || !near(got.DLBps, 20_000) || got.Sessions != 2 {
		t.Errorf("after UPF 1's next period: %+v, want UPF 1's 800 bit/s UL plus UPF 2's 20 kbit/s DL, 2 sessions", got)
	}
	if b := r.bytes[key]; b[0] != 40_500 {
		t.Errorf("counted UL bytes %d, want 40500", b[0])
	}
}

// A UPF that stops reporting (no sessions) drops out of the rates once its period is stale, on
// the next sweep; Forget drops it at once.
func TestStaleAndForget(t *testing.T) {
	clk := clock.NewManual(t0.Add(30 * time.Second))
	r := newRec()
	a := New(70*time.Second, clk, r)
	sd := "010203"
	slice := &gen.Snssai{Sst: 1, Sd: &sd}
	a.ObserveUsage(upf1, usage(slice, t0, t0.Add(30*time.Second), 3_000, 0))
	a.ObserveUsage(upf2, usage(slice, t0, t0.Add(30*time.Second), 6_000, 0))

	a.Forget(upf2)
	if got := r.rate[key]; got.Sessions != 1 || !near(got.ULBps, 800) {
		t.Errorf("after forgetting UPF 2: %+v, want UPF 1 only", got)
	}

	clk.Advance(70 * time.Second) // not yet stale
	a.publish([]string{key})
	if got := r.rate[key]; got.Sessions != 1 {
		t.Errorf("period dropped before it is stale: %+v", got)
	}
	clk.Advance(time.Second)
	a.publish([]string{key})
	if got := r.rate[key]; got.Sessions != 0 || got.ULBps != 0 {
		t.Errorf("stale period still counted: %+v", got)
	}
}
