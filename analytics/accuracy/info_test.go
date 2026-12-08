// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

const infoModel = "hw-1"

// TestTally: the outcomes of every (key, model, horizon bucket) used, each group once, within the
// window when one is given; outcomes without a time count only without a window.
func TestTally(t *testing.T) {
	m := New(Options{})
	g1 := groupKey{key, infoModel, bucketOf(time.Hour)}
	g2 := groupKey{"NSI_LOAD_LEVEL/1-010203/ues_mean", infoModel, bucketOf(time.Hour)}
	m.results[g1] = []outcome{{correct: true, at: t0}, {correct: false, at: t0.Add(time.Hour)}, {correct: true}}
	m.results[g2] = []outcome{{correct: true, at: t0.Add(2 * time.Hour)}}
	refs := []analytics.ModelRef{
		{Key: key, Model: infoModel, Horizon: 50 * time.Minute},
		{Key: key, Model: infoModel, Horizon: 40 * time.Minute}, // same bucket: counted once
		{Key: g2.key, Model: infoModel, Horizon: time.Hour},
		{Key: key, Model: "other", Horizon: time.Hour}, // no outcomes
	}
	if n, c := m.Tally(refs, time.Time{}, time.Time{}); n != 4 || c != 3 {
		t.Errorf("all: %d/%d, want 3/4", c, n)
	}
	if n, c := m.Tally(refs, t0, t0.Add(90*time.Minute)); n != 2 || c != 1 {
		t.Errorf("window: %d/%d, want 1/2", c, n)
	}
}

type tally struct{ n, c int }

func (f tally) Tally([]analytics.ModelRef, time.Time, time.Time) (int, int) { return f.n, f.c }

func TestAccuracyInfo(t *testing.T) {
	refs := []analytics.ModelRef{{Key: key, Model: infoModel, Horizon: time.Hour}}
	thr, minNum := 70, 10
	if AccuracyInfo(tally{0, 0}, refs, &gen.AccuracyReq{}) != nil {
		t.Error("accuracy info without an evaluated prediction")
	}
	if AccuracyInfo(tally{9, 9}, refs, &gen.AccuracyReq{MinNum: &minNum}) != nil {
		t.Error("accuracy info below minNum")
	}
	i := AccuracyInfo(tally{10, 8}, refs, &gen.AccuracyReq{MinNum: &minNum, AccuDevThr: &thr})
	if i == nil || i.AccuracyVal != 80 || *i.AccuSampleNbr != 10 || *i.AnaAccuInd != gen.MEET {
		t.Fatalf("info %+v", i)
	}
	i = AccuracyInfo(tally{10, 6}, refs, &gen.AccuracyReq{AccuDevThr: &thr})
	if i == nil || i.AccuracyVal != 60 || *i.AnaAccuInd != gen.NOTMEET {
		t.Fatalf("info %+v", i)
	}
	if i := AccuracyInfo(tally{3, 1}, refs, &gen.AccuracyReq{}); i == nil || i.AccuracyVal != 33 || i.AnaAccuInd != nil {
		t.Fatalf("info without a threshold %+v", i)
	}
	if AccuracyInfo(nil, refs, &gen.AccuracyReq{}) != nil || AccuracyInfo(tally{1, 1}, nil, &gen.AccuracyReq{}) != nil {
		t.Error("accuracy info without a source or a model")
	}
}

func TestCheckReq(t *testing.T) {
	yes, thr, period, big := true, 50, 60, 101
	win := &gen.TimeWindow{StartTime: t0.Add(time.Hour), StopTime: t0}
	for _, c := range []struct {
		name string
		r    gen.AccuracyReq
		info bool
		bad  int
	}{
		{"subscription, all usable", gen.AccuracyReq{AccuDevThr: &thr, MinNum: &thr}, false, 0},
		{"threshold above 100", gen.AccuracyReq{AccuDevThr: &big}, false, 1},
		{"updated analytics", gen.AccuracyReq{UpdatedAnaFlg: &yes, CorrectionInterval: &period}, false, 2},
		{"reversed window", gen.AccuracyReq{AccuTimeWin: win}, false, 1},
		{"analytics info, minNum", gen.AccuracyReq{MinNum: &thr}, true, 0},
		{"analytics info, threshold", gen.AccuracyReq{AccuDevThr: &thr}, true, 1},
	} {
		if got := CheckReq(&c.r, c.info); len(got) != c.bad {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}
