// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"context"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

const (
	tAMF      = "AMF"
	tLoadMean = "load_mean"
	tAMFKey   = "NF_LOAD/AMF/load_mean"
)

// spy counts the points each Range returns.
type spy struct {
	store.History
	reads []int
}

func (s *spy) Range(ctx context.Context, q store.HistoryQuery) ([]store.HistoryPoint, error) {
	p, err := s.History.Range(ctx, q)
	s.reads = append(s.reads, len(p))
	return p, err
}

func amfPoint(inst string, at time.Time, v float64) store.HistoryPoint {
	return store.HistoryPoint{
		Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF, store.SubjectNFInstanceID: inst},
		Start: at, Interval: time.Minute, Values: map[string]float64{tLoadMean: v},
	}
}

// TestHistoryCache: a refresh reads only the newest buckets (plus the overlap); the cached range
// equals a direct read after new points, a point of an already cached bucket written later (in
// the overlap) is picked up, and the lookback is trimmed.
func TestHistoryCache(t *testing.T) {
	t0 := time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC)
	clk := clock.NewManual(t0)
	mem := memory.New(memory.Options{Clock: clk}).History()
	const inst1, inst2 = "8f028760-0000-4000-8000-000000000001", "8f028760-0000-4000-8000-000000000002"
	var pts []store.HistoryPoint
	for i := 0; i < 600; i++ {
		pts = append(pts, amfPoint(inst1, t0.Add(time.Duration(i)*time.Minute), float64(i)))
	}
	ctx := context.Background()
	if err := mem.Put(ctx, pts); err != nil {
		t.Fatal(err)
	}
	h := &spy{History: mem}
	c := newHistoryCache()
	subj := map[string]string{store.SubjectNFType: tAMF}
	now := t0.Add(600 * time.Minute)
	got, err := c.rangeOf(ctx, h, store.SeriesNFLoad, subj, t0, now, time.Minute)
	if err != nil || len(got) != 600 {
		t.Fatalf("first read: %d points, %v", len(got), err)
	}
	// Two new buckets; a second instance's point for bucket 599 (already cached) arrives late.
	if err = mem.Put(ctx, []store.HistoryPoint{amfPoint(inst1, now, 600), amfPoint(inst1, now.Add(time.Minute), 601), amfPoint(inst2, now.Add(-time.Minute), 7)}); err != nil {
		t.Fatal(err)
	}
	later := now.Add(2 * time.Minute)
	got, err = c.rangeOf(ctx, h, store.SeriesNFLoad, subj, t0.Add(2*time.Minute), later, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// The overlap buckets (newest included), the 2 new ones and the late point.
	if n := h.reads[len(h.reads)-1]; n > (refreshOverlap+1)+2+1 {
		t.Errorf("refresh read %d points, want only the newest buckets", n)
	}
	direct, err := mem.Range(ctx, store.HistoryQuery{Series: store.SeriesNFLoad, Subject: subj, From: t0.Add(2 * time.Minute), To: later})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(direct) || len(got) != 601 {
		t.Fatalf("cached %d points, direct %d (want 601: 598 kept + 2 new + 1 late)", len(got), len(direct))
	}
	want := map[string]float64{}
	for _, p := range direct {
		want[pointID(p)] = p.Values[tLoadMean]
	}
	for _, p := range got {
		if v, ok := want[pointID(p)]; !ok || v != p.Values[tLoadMean] {
			t.Errorf("cached point %s differs from the store", pointID(p))
		}
	}
	// Bounded entries.
	for i := 0; i < maxCacheEntries+10; i++ {
		s := map[string]string{store.SubjectSnssai: "1-0102" + string(rune('a'+i%6)) + string(rune('a'+(i/6)%6)) + string(rune('0'+i/36%10))}
		if _, err := c.rangeOf(ctx, h, store.SeriesSliceSessions, s, t0, later, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(c.entries); n > maxCacheEntries {
		t.Errorf("%d entries, bound %d", n, maxCacheEntries)
	}
}

// TestPredictionsUnchangedByCache: two predictions over growing history give the same outcome
// as a predictor reading the store directly each time.
func TestPredictionsUnchangedByCache(t *testing.T) {
	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	clk := clock.NewManual(t0.Add(2 * 24 * time.Hour))
	mem := memory.New(memory.Options{Clock: clk}).History()
	put := func(from, to int) {
		var pts []store.HistoryPoint
		for i := from; i < to; i++ {
			pts = append(pts, amfPoint("8f028760-0000-4000-8000-000000000001", t0.Add(time.Duration(i)*time.Minute), float64(i%1440)/10))
		}
		if err := mem.Put(context.Background(), pts); err != nil {
			t.Fatal(err)
		}
	}
	put(0, 2*1440)
	cached := New(Options{History: mem, Clock: clk})
	req := func() Request {
		now := clk.Now()
		return Request{
			Key: tAMFKey, Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF},
			Value: tLoadMean, Window: analytics.Window{Start: now.Add(time.Hour), End: now.Add(2 * time.Hour)},
		}
	}
	for step := 0; step < 3; step++ {
		a, err := cached.Predict(context.Background(), req())
		if err != nil {
			t.Fatal(err)
		}
		b, err := New(Options{History: mem, Clock: clk}).Predict(context.Background(), req()) // fresh: no cache
		if err != nil {
			t.Fatal(err)
		}
		if a.Mean != b.Mean || a.Lo != b.Lo || a.Hi != b.Hi || a.HistoryPoints != b.HistoryPoints {
			t.Fatalf("step %d: cached %+v, direct %+v", step, a, b)
		}
		n := 2*1440 + (step+1)*30
		put(n-30, n)
		clk.Advance(30 * time.Minute)
	}
}
