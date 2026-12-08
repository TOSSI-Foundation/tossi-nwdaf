// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

func slicePoint(start time.Time, v float64) store.HistoryPoint {
	return store.HistoryPoint{
		Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: "1-010203"},
		Start: start, Interval: time.Minute, Values: map[string]float64{"sessions_mean": v},
	}
}

// TestHistoryPutRangePrune: a repeated Put replaces the point; Range filters and orders; points
// older than the retention go; an invalid point is refused and nothing of the batch is stored.
func TestHistoryPutRangePrune(t *testing.T) {
	t0 := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	clk := clock.NewManual(t0)
	s := New(Options{Clock: clk, HistoryRetention: time.Hour})
	h := s.History()
	ctx := context.Background()
	if err := h.Put(ctx, []store.HistoryPoint{slicePoint(t0, 1), slicePoint(t0.Add(time.Minute), 2)}); err != nil {
		t.Fatal(err)
	}
	if err := h.Put(ctx, []store.HistoryPoint{slicePoint(t0, 7)}); err != nil {
		t.Fatal(err)
	}
	got, err := h.Range(ctx, store.HistoryQuery{Series: store.SeriesSliceSessions})
	if err != nil || len(got) != 2 || got[0].Values["sessions_mean"] != 7 || !got[1].Start.Equal(t0.Add(time.Minute)) {
		t.Fatalf("range %+v %v", got, err)
	}
	got = rng(t, h, store.HistoryQuery{Series: store.SeriesSliceSessions, From: t0.Add(time.Minute)})
	if len(got) != 1 {
		t.Errorf("From filter: %d points", len(got))
	}
	bad := slicePoint(t0, 1)
	bad.Subject = map[string]string{store.SubjectSnssai: testids.SUPI(7500)}
	if err := h.Put(ctx, []store.HistoryPoint{slicePoint(t0.Add(2*time.Minute), 3), bad}); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("invalid batch: %v", err)
	}
	if got := rng(t, h, store.HistoryQuery{Series: store.SeriesSliceSessions}); len(got) != 2 {
		t.Errorf("part of a refused batch stored: %d points", len(got))
	}
	clk.Advance(2 * time.Hour)
	if err := h.Put(ctx, []store.HistoryPoint{slicePoint(t0.Add(2*time.Hour), 4)}); err != nil {
		t.Fatal(err)
	}
	if got := rng(t, h, store.HistoryQuery{Series: store.SeriesSliceSessions}); len(got) != 1 {
		t.Errorf("after retention: %d points, want 1", len(got))
	}
}

func rng(t *testing.T, h store.History, q store.HistoryQuery) []store.HistoryPoint {
	t.Helper()
	got, err := h.Range(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	return got
}
