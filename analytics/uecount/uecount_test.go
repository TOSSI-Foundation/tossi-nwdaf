// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package uecount

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

var t0 = time.Date(2026, 10, 30, 8, 0, 0, 0, time.UTC)

func slice(sd string) gen.Snssai { return gen.Snssai{Sst: 1, Sd: &sd} }

type gauges map[string]int

func (g gauges) SetSliceRegisteredUEs(snssai string, n int) { g[snssai] = n }

// TestSumOverAMFs: the number per slice is the sum of each AMF's latest report; slices are
// separate; an AMF that left is no longer counted.
func TestSumOverAMFs(t *testing.T) {
	clk := clock.NewManual(t0)
	g := gauges{}
	c := New(time.Hour, clk, g)
	a, b := slice("010203"), slice("0A0B0C")
	if _, ok := c.Current(a); ok {
		t.Fatal("a count before any report")
	}
	c.ObserveUesInArea("amf-1", a, 3, t0)
	c.ObserveUesInArea("amf-2", a, 2, t0.Add(time.Second))
	c.ObserveUesInArea("amf-1", b, 7, t0.Add(time.Second))
	c.ObserveUesInArea("amf-1", a, 4, t0.Add(2*time.Second)) // replaces amf-1's 3
	if n, _ := c.Current(a); n != 6 {
		t.Errorf("slice a: %d, want 4+2", n)
	}
	if n, _ := c.Current(b); n != 7 || g["1-0a0b0c"] != 7 || g["1-010203"] != 6 {
		t.Errorf("slice b: %d; gauges %v", n, g)
	}
	clk.Advance(time.Minute)
	c.Forget("amf-2")
	if n, _ := c.Current(a); n != 4 {
		t.Errorf("after amf-2 left: %d, want 4", n)
	}
	got := c.Samples(a, t0.Add(time.Second), t0.Add(time.Hour))
	want := []Sample{{t0.Add(time.Second), 5}, {t0.Add(2 * time.Second), 6}, {t0.Add(time.Minute), 4}}
	if len(got) != len(want) {
		t.Fatalf("samples %v, want %v", got, want)
	}
	for i := range want {
		if !got[i].At.Equal(want[i].At) || got[i].UEs != want[i].UEs {
			t.Errorf("sample %d: %v, want %v", i, got[i], want[i])
		}
	}
}

// TestRetention: samples that ended before the retention are dropped, the one in effect is kept.
func TestRetention(t *testing.T) {
	clk := clock.NewManual(t0)
	c := New(time.Hour, clk, nil)
	a := slice("010203")
	c.ObserveUesInArea("amf-1", a, 1, t0)
	c.ObserveUesInArea("amf-1", a, 2, t0.Add(time.Minute))
	clk.Advance(2 * time.Hour)
	c.ObserveUesInArea("amf-1", a, 3, clk.Now())
	got := c.Samples(a, t0, clk.Now())
	if len(got) != 2 || got[0].UEs != 2 || got[1].UEs != 3 {
		t.Errorf("samples %v, want the one in effect at the cutoff (2) and the new one (3)", got)
	}
}
