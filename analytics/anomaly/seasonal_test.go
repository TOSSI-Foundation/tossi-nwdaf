// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package anomaly

import (
	"context"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// vNgapIn is the value the seasonal tests score.
const vNgapIn = "ngap_in"

var day0 = time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)

// slotValue is a gnbsim-like signalling counter: a burst in the first minute of every
// 15-minute slot (registrations), a smaller one in its 14th minute (deregistrations), and 1 or 2
// messages otherwise. The burst follows the hour of the day.
func slotValue(t time.Time) float64 {
	burst := 20.0 + float64(t.Hour())
	switch t.Minute() % 15 {
	case 0:
		return burst
	case 13:
		return burst / 2
	default:
		return float64(1 + t.Minute()%2)
	}
}

func seasonalDetector(p Publisher, tol int) *Detector {
	return New(Options{
		Series: []string{store.SeriesCoreKPI}, Mode: ModeSeasonal, SeasonDays: 7, MinSeasons: 1,
		PhaseTolerance: tol, Threshold: 6, Publisher: p,
	})
}

// feed scores the minutes [from, to) of slotValue, with change applied, and returns the flagged
// minutes.
func feed(d *Detector, from, to time.Time, change func(time.Time, float64) float64) []time.Time {
	var flagged []time.Time
	for at := from; at.Before(to); at = at.Add(time.Minute) {
		x := slotValue(at)
		if change != nil {
			x = change(at, x)
		}
		for _, s := range d.observe([]store.HistoryPoint{pt(at, map[string]float64{vNgapIn: x})}, true) {
			if s.Flagged {
				flagged = append(flagged, at)
			}
		}
	}
	return flagged
}

// TestSeasonalSlotStartsNotFlagged: the window mode flags the slot bursts; the seasonal mode,
// with a day of reference, does not, and flags nothing on the first day (not enough data).
func TestSeasonalSlotStartsNotFlagged(t *testing.T) {
	w := New(Options{Series: []string{store.SeriesCoreKPI}, Threshold: 6})
	if got := feed(w, day0, day0.Add(48*time.Hour), nil); len(got) == 0 {
		t.Fatal("window mode: the slot bursts were expected to be flagged (the problem this mode fixes)")
	}
	d := seasonalDetector(nil, 1)
	// Before the last minutes of the first day no phase has a reference (tolerance 1 reaches the
	// next day's first minute only from 23:59).
	if got := feed(d, day0, day0.Add(23*time.Hour), nil); len(got) != 0 {
		t.Fatalf("first day flagged %d minutes without a reference", len(got))
	}
	feed(d, day0.Add(23*time.Hour), day0.Add(24*time.Hour), nil)
	if got := feed(d, day0.Add(24*time.Hour), day0.Add(48*time.Hour), nil); len(got) != 0 {
		t.Fatalf("second day: %d normal minutes flagged, first %s", len(got), got[0])
	}
}

// TestSeasonalFlagsFaults: a burst that does not come (NF stalled) and a burst in a quiet minute
// are flagged, their neighbours are not; with tolerance 1 too, because the neighbours of the
// missing burst are not 0 either (on the asinh scale 0 and 1 differ by 0.88).
func TestSeasonalFlagsFaults(t *testing.T) {
	for _, tol := range []int{0, 1} {
		got := faults(tol)
		want := []time.Time{drop, spike}
		if len(got) != len(want) {
			t.Errorf("tolerance %d: flagged %v, want %v", tol, got, want)
			continue
		}
		for i := range want {
			if !got[i].Equal(want[i]) {
				t.Errorf("tolerance %d: flagged %v, want %v", tol, got, want)
			}
		}
	}
}

var (
	drop  = day0.Add(24*time.Hour + 10*time.Hour + 30*time.Minute) // a slot start
	spike = day0.Add(24*time.Hour + 12*time.Hour + 37*time.Minute) // mid-slot
)

func faults(tol int) []time.Time {
	d := seasonalDetector(nil, tol)
	feed(d, day0, day0.Add(24*time.Hour), nil)
	return feed(d, day0.Add(24*time.Hour), day0.Add(48*time.Hour), func(at time.Time, x float64) float64 {
		switch {
		case at.Equal(drop):
			return 0
		case at.Equal(spike):
			return 40
		}
		return x
	})
}

// TestSeasonalPhaseTolerance: a burst one minute late is normal with tolerance 1, flagged with 0.
func TestSeasonalPhaseTolerance(t *testing.T) {
	late := func(at time.Time, x float64) float64 { return slotValue(at.Add(-time.Minute)) }
	for _, c := range []struct {
		tol     int
		flagged bool
	}{{1, false}, {0, true}} {
		d := seasonalDetector(nil, c.tol)
		feed(d, day0, day0.Add(24*time.Hour), nil)
		got := feed(d, day0.Add(24*time.Hour), day0.Add(25*time.Hour), late)
		if (len(got) > 0) != c.flagged {
			t.Errorf("tolerance %d: flagged %v", c.tol, got)
		}
	}
}

// TestSeasonalWarmStart: after a restart the reference comes from the store.
func TestSeasonalWarmStart(t *testing.T) {
	mem := memory.New(memory.Options{Clock: clock.NewManual(day0.Add(24 * time.Hour))})
	var pts []store.HistoryPoint
	for at := day0; at.Before(day0.Add(24 * time.Hour)); at = at.Add(time.Minute) {
		pts = append(pts, pt(at, map[string]float64{vNgapIn: slotValue(at)}))
	}
	if err := mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	p := &pub{set: map[string]float64{}, flg: map[string]bool{}}
	d := New(Options{
		Series: []string{store.SeriesCoreKPI}, Mode: ModeSeasonal, PhaseTolerance: 1, Publisher: p,
		Store: mem.History(),
	})
	d.Warm(context.Background(), day0.Add(24*time.Hour))
	next := day0.Add(24 * time.Hour)
	if got := feed(d, next, next.Add(time.Hour), nil); len(got) != 0 {
		t.Fatalf("normal minutes after a warm start flagged: %v", got)
	}
	mid := next.Add(time.Hour + 7*time.Minute)
	if got := feed(d, next.Add(time.Hour), mid.Add(time.Minute), func(at time.Time, x float64) float64 {
		if at.Equal(mid) {
			return 40
		}
		return x
	}); len(got) != 1 || !got[0].Equal(mid) {
		t.Fatalf("burst in a quiet minute after a warm start: flagged %v", got)
	}
	if _, ok := p.set["core_kpi/nfType=SMF,target=smf/ngap_in"]; !ok {
		t.Error("no gauge published")
	}
}

// TestSeasonalForget: a track silent for less than SeasonDays is kept (a value that is absent
// at night); one silent for longer is dropped.
func TestSeasonalForget(t *testing.T) {
	p := &pub{set: map[string]float64{}, flg: map[string]bool{}}
	d := seasonalDetector(p, 1)
	feed(d, day0, day0.Add(time.Hour), nil)
	d.Forget(day0.Add(3 * 24 * time.Hour))
	if len(d.tracks) != 1 {
		t.Fatal("track dropped within SeasonDays")
	}
	d.Forget(day0.Add(8 * 24 * time.Hour))
	if len(d.tracks) != 0 {
		t.Fatal("track kept beyond SeasonDays")
	}
}

// TestSeasonalIntervalChange: a new bucket interval starts the reference again.
func TestSeasonalIntervalChange(t *testing.T) {
	d := seasonalDetector(nil, 1)
	feed(d, day0, day0.Add(24*time.Hour), nil)
	p := pt(day0.Add(24*time.Hour), map[string]float64{vNgapIn: 0})
	p.Interval = 5 * time.Minute
	if sc := d.observe([]store.HistoryPoint{p}, true); len(sc) != 1 || sc[0].Flagged || sc[0].Points != 0 {
		t.Fatalf("scored against another interval's reference: %+v", sc)
	}
}
