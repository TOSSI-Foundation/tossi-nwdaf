// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// Model IDs of the test artefacts.
const (
	mShort = "short"
	mFull  = "full"
)

type recordLog []Record

func (l *recordLog) Record(r Record) { *l = append(*l, r) }

// TestModelServedWithinItsHorizon: a model whose artefact was validated up to 15 minutes ahead
// (maxHorizonSeconds 900) answers the periods that end within 15 minutes; a period that ends
// later is the baseline's as a whole, over the predictor's full horizon (not cut to the
// model's), and is recorded under the baseline's name for the accuracy monitor. A model
// validated for the whole 24 h answers as before.
func TestModelServedWithinItsHorizon(t *testing.T) {
	now := day0.Add(3 * 24 * time.Hour)
	clk := clock.NewManual(now)
	mem := memory.New(memory.Options{Clock: clk})
	var pts []store.HistoryPoint
	for i := 0; i < 3*1440; i++ {
		at := day0.Add(time.Duration(i) * time.Minute)
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF, store.SubjectNFInstanceID: tGBTInstance},
			Start: at, Interval: time.Minute, Values: map[string]float64{tLoadMean: daily(at)},
		})
	}
	if err := mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	short, err := ParseArtefact(artefact(t, func(a *Artefact) { a.ModelID = mShort; a.MaxHorizonSeconds = 900 }))
	if err != nil {
		t.Fatal(err)
	}
	full, err := ParseArtefact(artefact(t, func(a *Artefact) { a.ModelID = mFull; a.MaxHorizonSeconds = 86400 }))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name       string
		model      Model
		start, end time.Duration // from now
		want       string
		validEnd   time.Duration
	}{
		{"within the model's horizon", short, 0, 10 * time.Minute, mShort, 10 * time.Minute},
		{"ending at the model's horizon", short, 0, 15 * time.Minute, mShort, 15 * time.Minute},
		{"ending beyond it", short, 0, time.Hour, ModelSeasonalNaive, time.Hour},
		{"starting beyond it", short, 30 * time.Minute, 40 * time.Minute, ModelSeasonalNaive, 40 * time.Minute},
		{"longer than the predictor's horizon", short, 0, 48 * time.Hour, ModelSeasonalNaive, 24 * time.Hour},
		{"a model validated for 24 h", full, 0, 24 * time.Hour, mFull, 24 * time.Hour},
		{"a model validated for 24 h, longer period", full, 10 * time.Minute, 48 * time.Hour, mFull, 24 * time.Hour},
	}
	for _, c := range cases {
		var log recordLog
		req := Request{
			Key: tAMFKey, Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF},
			Value: tLoadMean, Window: analytics.Window{Start: now.Add(c.start), End: now.Add(c.end)},
		}
		p := New(Options{History: mem.History(), Clock: clk, Models: models{tAMFKey: c.model}, Log: &log})
		out, err := p.Predict(context.Background(), req)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if out.Model != c.want || out.Ref.Model != c.want || !out.Valid.End.Equal(now.Add(c.validEnd)) {
			t.Errorf("%s: model %s (ref %s), valid end %s; want %s, now+%s", c.name, out.Model, out.Ref.Model,
				out.Valid.End.Sub(now), c.want, c.validEnd)
		}
		if len(log) != 1 || log[0].Model != c.want {
			t.Errorf("%s: recorded %+v, want one record of %s", c.name, log, c.want)
		}
	}
}

// TestGBTServedWithinItsHorizon: the same rule for a schema-2 artefact: the golden GBT with
// maxHorizonSeconds 1800 answers a 30-minute period, not a 2-hour one.
func TestGBTServedWithinItsHorizon(t *testing.T) {
	g, _ := readGoldenGBT(t)
	var a map[string]any
	if err := json.Unmarshal(g.Artefact, &a); err != nil {
		t.Fatal(err)
	}
	a["maxHorizonSeconds"] = 1800
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseGBT(b)
	if err != nil {
		t.Fatal(err)
	}
	if m.MaxHorizon() != 30*time.Minute {
		t.Fatalf("MaxHorizon %s", m.MaxHorizon())
	}
	_, hist, end := gbtFull(t)
	now := end.Add(40 * time.Second)
	clk := clock.NewManual(now)
	mem := memory.New(memory.Options{Clock: clk})
	var pts []store.HistoryPoint
	for i, v := range hist.Values {
		if math.IsNaN(v) {
			continue
		}
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF, store.SubjectNFInstanceID: tGBTInstance},
			Start: hist.Start.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{tLoadMean: v},
		})
	}
	if err = mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	p := New(Options{History: mem.History(), Clock: clk, Models: models{tAMFKey: m}})
	for _, c := range []struct {
		end  time.Duration
		want string
	}{{30 * time.Minute, m.ID()}, {2 * time.Hour, ModelSeasonalNaive}} {
		out, err := p.Predict(context.Background(), Request{
			Key: tAMFKey, Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF},
			Value: tLoadMean, Window: analytics.Window{Start: now, End: now.Add(c.end)},
		})
		if err != nil || out.Model != c.want || !out.Valid.End.Equal(now.Add(c.end)) {
			t.Errorf("period of %s: %+v %v, want %s", c.end, out.Model, err, c.want)
		}
	}
}
