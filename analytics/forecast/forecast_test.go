// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

var day0 = time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)

// daily is a daily pattern: 10 at night, 50 at midday.
func daily(t time.Time) float64 {
	h := float64(t.Hour()) + float64(t.Minute())/60
	return 30 - 20*math.Cos(2*math.Pi*h/24)
}

func series(days int, f func(time.Time) float64) Series {
	n := days * 1440
	s := Series{Start: day0, Step: time.Minute, Values: make([]float64, n)}
	for i := range s.Values {
		s.Values[i] = f(day0.Add(time.Duration(i) * time.Minute))
	}
	return s
}

func TestSeasonalNaive(t *testing.T) {
	hist := series(3, daily)
	target := []time.Time{hist.End(), hist.End().Add(12 * time.Hour)}
	f, err := SeasonalNaive{}.Forecast(hist, target)
	if err != nil || f.Model != ModelSeasonalNaive {
		t.Fatal(f.Model, err)
	}
	for i, at := range target {
		if math.Abs(f.Mean[i]-daily(at)) > 1e-9 {
			t.Errorf("%s: %v, want %v", at, f.Mean[i], daily(at))
		}
	}
	if !f.HasInterval || f.Lo[0] > f.Mean[0] || f.Hi[0] < f.Mean[0] {
		t.Errorf("interval %v %v %v", f.Lo[0], f.Mean[0], f.Hi[0])
	}
	// One hour of history only: persistence of the recent mean.
	short := Series{Start: day0, Step: time.Minute, Values: make([]float64, 60)}
	for i := range short.Values {
		short.Values[i] = 7
	}
	f, err = SeasonalNaive{}.Forecast(short, []time.Time{short.End()})
	if err != nil || f.Model != ModelPersistence || f.Mean[0] != 7 || f.HasInterval {
		t.Errorf("persistence %+v %v", f, err)
	}
	empty := Series{Start: day0, Step: time.Minute, Values: []float64{math.NaN()}}
	if _, err := (SeasonalNaive{}).Forecast(empty, []time.Time{day0}); err != ErrNoHistory {
		t.Errorf("empty: %v", err)
	}
}

func artefact(t *testing.T, mutate func(*Artefact)) []byte {
	t.Helper()
	var a Artefact
	a.Schema, a.ModelID, a.Key, a.Algorithm = 1, "m1", "NF_LOAD/AMF/load_mean", AlgorithmHoltWinters
	a.StepSeconds, a.SeasonSteps = 60, 1440
	a.Params.Alpha, a.Params.Beta, a.Params.Gamma = 0.2, 0.01, 0.1
	a.State.Time = day0
	a.State.Level = 30
	a.State.Seasonal = make([]float64, 1440)
	for i := range a.State.Seasonal {
		a.State.Seasonal[i] = daily(day0.Add(time.Duration(i)*time.Minute)) - 30
	}
	if mutate != nil {
		mutate(&a)
	}
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestHoltWinters: a model whose state matches the series forecasts it; the state follows a level
// shift in the history; the interval comes from the residual bucket of the horizon.
func TestHoltWinters(t *testing.T) {
	m, err := ParseArtefact(artefact(t, func(a *Artefact) {
		a.Residuals = append(a.Residuals, struct {
			MaxHorizonSteps int     `json:"maxHorizonSteps"`
			Q10             float64 `json:"q10"`
			Q90             float64 `json:"q90"`
		}{60, -1, 1}, struct {
			MaxHorizonSteps int     `json:"maxHorizonSteps"`
			Q10             float64 `json:"q10"`
			Q90             float64 `json:"q90"`
		}{1440, -5, 5})
	}))
	if err != nil {
		t.Fatal(err)
	}
	hist := series(2, daily)
	at := []time.Time{hist.End(), hist.End().Add(6 * time.Hour)}
	f, err := m.Forecast(hist, at)
	if err != nil {
		t.Fatal(err)
	}
	for i, x := range at {
		if math.Abs(f.Mean[i]-daily(x)) > 0.5 {
			t.Errorf("%s: %.3f, want %.3f", x, f.Mean[i], daily(x))
		}
	}
	if f.Hi[0]-f.Mean[0] != 1 || f.Hi[1]-f.Mean[1] != 5 {
		t.Errorf("interval buckets: %v %v", f.Hi[0]-f.Mean[0], f.Hi[1]-f.Mean[1])
	}
	shifted := series(2, func(x time.Time) float64 { return daily(x) + 10 })
	f, err = m.Forecast(shifted, at[:1])
	if err != nil || math.Abs(f.Mean[0]-(daily(at[0])+10)) > 1 {
		t.Errorf("level shift: %.3f, want %.3f (%v)", f.Mean[0], daily(at[0])+10, err)
	}
	for name, mut := range map[string]func(*Artefact){
		"schema":    func(a *Artefact) { a.Schema = 2 },
		"algorithm": func(a *Artefact) { a.Algorithm = "lstm" },
		"seasonal":  func(a *Artefact) { a.State.Seasonal = a.State.Seasonal[:10] },
		"alpha":     func(a *Artefact) { a.Params.Alpha = 2 },
		"no id":     func(a *Artefact) { a.ModelID = "" },
	} {
		if _, err := ParseArtefact(artefact(t, mut)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := ParseArtefact([]byte(`{"schema":1,"extra":true}`)); err == nil {
		t.Error("unknown field accepted")
	}
}

type models map[string]Model

func (m models) Model(k string) Model { return m[k] }

type conf int

func (c conf) Confidence(string, string, time.Duration) (int, bool) { return int(c), true }

// TestPredictor: history from the store, horizon clipping, the model of the key, fallback to the
// baseline when the model fails, confidence from the source.
func TestPredictor(t *testing.T) {
	now := day0.Add(3 * 24 * time.Hour)
	clk := clock.NewManual(now)
	mem := memory.New(memory.Options{Clock: clk})
	var pts []store.HistoryPoint
	for i := 0; i < 3*1440; i++ {
		at := day0.Add(time.Duration(i) * time.Minute)
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: "AMF", store.SubjectNFInstanceID: "913a2f38-d92d-428b-8af2-15cba6eb8d7e"},
			Start: at, Interval: time.Minute, Values: map[string]float64{"load_mean": daily(at)},
		})
	}
	if err := mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	req := Request{
		Key: "NF_LOAD/AMF/load_mean", Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: "AMF"},
		Value: "load_mean", Window: analytics.Window{Start: now.Add(10 * time.Minute), End: now.Add(48 * time.Hour)},
	}
	p := New(Options{History: mem.History(), Clock: clk, Confidence: conf(80)})
	out, err := p.Predict(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if out.Model != ModelSeasonalNaive || !out.Valid.End.Equal(now.Add(24*time.Hour)) || out.Confidence != 80 || out.HistoryPoints != 3*1440 {
		t.Errorf("outcome %+v", out)
	}
	if math.Abs(out.Mean-30) > 0.5 || out.Max < 49 || out.Min > 11 {
		t.Errorf("summary mean %.2f min %.2f max %.2f", out.Mean, out.Min, out.Max)
	}
	broken, err := ParseArtefact(artefact(t, func(a *Artefact) { a.StepSeconds = 30; a.SeasonSteps = 2880; a.State.Seasonal = make([]float64, 2880) }))
	if err != nil {
		t.Fatal(err)
	}
	p = New(Options{History: mem.History(), Clock: clk, Models: models{req.Key: broken}})
	if out, err := p.Predict(context.Background(), req); err != nil || out.Model != ModelSeasonalNaive || out.Confidence != 0 {
		t.Errorf("fallback %+v %v", out, err)
	}
	req.Window = analytics.Window{Start: now.Add(30 * time.Hour), End: now.Add(31 * time.Hour)}
	if _, err := p.Predict(context.Background(), req); err != ErrHorizon {
		t.Errorf("beyond horizon: %v", err)
	}
}

// TestStaleModelState: a model whose state is older than the history it is given is refused
// (ErrStaleState), not advanced across the unknown bins; the predictor then answers with the
// baseline. A model whose state lies inside the history window keeps working, and a key
// without a model uses the baseline.
func TestStaleModelState(t *testing.T) {
	hist := series(3, daily)
	m, err := ParseArtefact(artefact(t, func(a *Artefact) { a.State.Time = day0.Add(-time.Minute); a.State.Trend = 0.5 }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Forecast(hist, []time.Time{hist.End()}); !errors.Is(err, ErrStaleState) {
		t.Errorf("state one step before the history: %v", err)
	}
	if _, err = m.Forecast(Series{Start: day0.Add(24 * time.Hour), Step: time.Minute, Values: hist.Values[1440:]}, []time.Time{hist.End()}); !errors.Is(err, ErrStaleState) {
		t.Errorf("state a day before the history: %v", err)
	}

	now := day0.Add(10 * 24 * time.Hour)
	clk := clock.NewManual(now)
	mem := memory.New(memory.Options{Clock: clk})
	var pts []store.HistoryPoint
	for i := 0; i < 10*1440; i++ {
		at := day0.Add(time.Duration(i) * time.Minute)
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF, store.SubjectNFInstanceID: "913a2f38-d92d-428b-8af2-15cba6eb8d7e"},
			Start: at, Interval: time.Minute, Values: map[string]float64{tLoadMean: daily(at)},
		})
	}
	if err = mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	req := Request{
		Key: tAMFKey, Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF},
		Value: tLoadMean, Window: analytics.Window{Start: now.Add(10 * time.Minute), End: now.Add(time.Hour)},
	}
	// State at day0: 10 days old, older than the 8-day lookback.
	stale, err := ParseArtefact(artefact(t, func(a *Artefact) { a.ModelID = "stale"; a.State.Trend = 0.5 }))
	if err != nil {
		t.Fatal(err)
	}
	p := New(Options{History: mem.History(), Clock: clk, Models: models{req.Key: stale}})
	out, err := p.Predict(context.Background(), req)
	if err != nil || out.Model != ModelSeasonalNaive {
		t.Fatalf("stale model: %+v %v", out, err)
	}
	// With a trend of 0.5 per minute over the 8-day gap, extrapolating would add thousands.
	if math.Abs(out.Mean-daily(now.Add(35*time.Minute))) > 25 {
		t.Errorf("stale model: mean %.1f", out.Mean)
	}
	// A state 2 days old lies inside the window: the model is used.
	fresh, err := ParseArtefact(artefact(t, func(a *Artefact) { a.ModelID = "fresh"; a.State.Time = now.Add(-48 * time.Hour) }))
	if err != nil {
		t.Fatal(err)
	}
	p = New(Options{History: mem.History(), Clock: clk, Models: models{req.Key: fresh}})
	if out, err := p.Predict(context.Background(), req); err != nil || out.Model != "fresh" || out.HistoryPoints == 0 {
		t.Errorf("fresh model: %+v %v", out, err)
	}
	// No model for the key: the baseline.
	p = New(Options{History: mem.History(), Clock: clk, Models: models{}})
	if out, err := p.Predict(context.Background(), req); err != nil || out.Model != ModelSeasonalNaive {
		t.Errorf("no model: %+v %v", out, err)
	}
}
