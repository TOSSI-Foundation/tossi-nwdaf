// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package anomaly

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Value names the tests repeat.
const (
	vRejects  = "pdu_est_rejects"
	vReports  = "reports"
	vConnMean = "rrc_connmean"
)

type pub struct {
	set map[string]float64
	flg map[string]bool
	del int
}

func (p *pub) SetAnomaly(series, subject, value string, score float64, flagged bool) {
	p.set[series+"/"+subject+"/"+value] = score
	p.flg[series+"/"+subject+"/"+value] = flagged
}
func (p *pub) DeleteAnomaly(series, subject, value string) { p.del++ }

func pt(at time.Time, values map[string]float64) store.HistoryPoint {
	return store.HistoryPoint{
		Series: store.SeriesCoreKPI, Subject: map[string]string{"nfType": "SMF", "target": "smf"},
		Start: at, Interval: time.Minute, Values: values,
	}
}

func TestDetectorFlagsSpikeOnly(t *testing.T) {
	p := &pub{set: map[string]float64{}, flg: map[string]bool{}}
	d := New(Options{Series: []string{store.SeriesCoreKPI}, MinPoints: 30, Threshold: 6, Publisher: p})
	t0 := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 60; i++ {
		// Noisy but normal: 10..14 sessions created a minute, 0 rejects.
		d.ObserveWritten([]store.HistoryPoint{pt(t0.Add(time.Duration(i)*time.Minute), map[string]float64{
			"sm_create_ok": float64(10 + i%5), vRejects: 0, "scrapes": 4,
		})})
	}
	k := "core_kpi/nfType=SMF,target=smf/"
	if p.flg[k+"sm_create_ok"] || p.flg[k+vRejects] {
		t.Fatalf("normal data flagged: %v", p.set)
	}
	if _, ok := p.set[k+"scrapes"]; ok {
		t.Error("collector bookkeeping value scored")
	}
	sc := d.observe([]store.HistoryPoint{pt(t0.Add(60*time.Minute), map[string]float64{"sm_create_ok": 12, vRejects: 9})}, true)
	got := map[string]Score{}
	for _, s := range sc {
		got[s.Value] = s
	}
	if !got[vRejects].Flagged || got["sm_create_ok"].Flagged {
		t.Errorf("scores %+v", got)
	}
	// A small change of a flat counter stays below the threshold (MinScale).
	sc = d.observe([]store.HistoryPoint{pt(t0.Add(61*time.Minute), map[string]float64{vRejects: 2})}, true)
	if sc[0].Flagged {
		t.Errorf("small change flagged: %+v", sc[0])
	}
	// Repeated point ignored.
	if sc := d.observe([]store.HistoryPoint{pt(t0.Add(61*time.Minute), map[string]float64{vRejects: 50})}, true); len(sc) != 0 {
		t.Errorf("repeated point scored: %+v", sc)
	}
	d.Forget(t0.Add(61*time.Minute + 7*time.Hour))
	if p.del == 0 {
		t.Error("stale tracks not removed")
	}
}

func TestDetectorNeedsMinPoints(t *testing.T) {
	d := New(Options{Series: []string{store.SeriesCoreKPI}, MinPoints: 30})
	t0 := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 10; i++ {
		d.ObserveWritten([]store.HistoryPoint{pt(t0.Add(time.Duration(i)*time.Minute), map[string]float64{"x": 1})})
	}
	sc := d.observe([]store.HistoryPoint{pt(t0.Add(10*time.Minute), map[string]float64{"x": 1000})}, true)
	if sc[0].Flagged {
		t.Error("flagged with too few points")
	}
}

func TestDetectorIgnoresOtherSeries(t *testing.T) {
	d := New(Options{Series: []string{store.SeriesCoreKPI}})
	p := pt(time.Unix(0, 0).UTC(), map[string]float64{"x": 1})
	p.Series = store.SeriesNFLoad
	if sc := d.observe([]store.HistoryPoint{p}, true); len(sc) != 0 {
		t.Error("other series scored")
	}
}

func ranPt(at time.Time, values map[string]float64) store.HistoryPoint {
	return store.HistoryPoint{
		Series: store.SeriesRANCell, Subject: map[string]string{store.SubjectCell: "pci-1"},
		Start: at, Interval: time.Minute, Values: values,
	}
}

// TestRANCellScoring: ran_cell values are scored like the others, the RAN PM bookkeeping
// (reports, ues_sampled) is not, and a value missing from the newest minute (suppressed by k, or
// left out of a partial minute) loses its gauge instead of keeping a stale score.
func TestRANCellScoring(t *testing.T) {
	p := &pub{set: map[string]float64{}, flg: map[string]bool{}}
	d := New(Options{Series: []string{store.SeriesRANCell}, MinPoints: 30, Publisher: p})
	t0 := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 40; i++ {
		d.ObserveWritten([]store.HistoryPoint{ranPt(t0.Add(time.Duration(i)*time.Minute), map[string]float64{
			"vs_ocudu_msg3ok": float64(3 + i%2), vConnMean: 1, vReports: 60, "ues_sampled": 1,
		})})
	}
	k := "ran_cell/cell=pci-1/"
	if _, ok := p.set[k+"vs_ocudu_msg3ok"]; !ok {
		t.Fatalf("ran_cell value not scored: %v", p.set)
	}
	for _, n := range []string{vReports, "ues_sampled"} {
		if _, ok := p.set[k+n]; ok {
			t.Errorf("bookkeeping %s scored", n)
		}
	}
	// Partial minute: the sum is left out; its gauge must go.
	d.ObserveWritten([]store.HistoryPoint{ranPt(t0.Add(40*time.Minute), map[string]float64{vConnMean: 1, vReports: 20})})
	if p.del != 1 {
		t.Errorf("stale gauge kept: %d deletions", p.del)
	}
	// It comes back the next minute.
	d.ObserveWritten([]store.HistoryPoint{ranPt(t0.Add(41*time.Minute), map[string]float64{"vs_ocudu_msg3ok": 4, vConnMean: 1})})
	if _, ok := p.set[k+"vs_ocudu_msg3ok"]; !ok {
		t.Error("value not scored again")
	}
}

// TestWarmAfterLive: a live point scored before the warm start finished must not make the warm
// start drop the older history.
func TestWarmAfterLive(t *testing.T) {
	t0 := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	d := New(Options{Series: []string{store.SeriesCoreKPI}, MinPoints: 30})
	d.ObserveWritten([]store.HistoryPoint{pt(t0.Add(60*time.Minute), map[string]float64{"x": 1})})
	var old []store.HistoryPoint
	for i := 0; i < 60; i++ {
		old = append(old, pt(t0.Add(time.Duration(i)*time.Minute), map[string]float64{"x": 1}))
	}
	d.observe(old, false)
	sc := d.observe([]store.HistoryPoint{pt(t0.Add(61*time.Minute), map[string]float64{"x": 50})}, true)
	if len(sc) != 1 || sc[0].Points != 61 || !sc[0].Flagged {
		t.Fatalf("scores %+v", sc)
	}
}
