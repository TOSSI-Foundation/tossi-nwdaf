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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

// tGBTInstance is the NF instance of the history the GBT tests store.
const tGBTInstance = "913a2f38-d92d-428b-8af2-15cba6eb8d7e"

type goldenGBT struct {
	Artefact json.RawMessage `json:"artefact"`
	History  struct {
		Start       time.Time  `json:"start"`
		StepSeconds int64      `json:"stepSeconds"`
		Values      []*float64 `json:"values"`
	} `json:"history"`
	Targets  []time.Time `json:"targets"`
	Expected struct {
		Lo, Mean, Hi []float64
	} `json:"expected"`
	Refused time.Time `json:"refused"`
}

func readGoldenGBT(t *testing.T) (goldenGBT, Series) {
	t.Helper()
	b, err := os.ReadFile("testdata/golden_gbt.json")
	if err != nil {
		t.Fatal(err)
	}
	var g goldenGBT
	if err = json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	hist := Series{Start: g.History.Start, Step: time.Duration(g.History.StepSeconds) * time.Second}
	for _, v := range g.History.Values {
		if v == nil {
			hist.Values = append(hist.Values, math.NaN())
		} else {
			hist.Values = append(hist.Values, *v)
		}
	}
	return g, hist
}

// TestGoldenGBT: the quantiles of a gbt-quantile model fitted by the Python MTLF
// (mtlf/tools/golden_gbt.py) are reproduced here from the same history: the two implementations
// agree on the features (phase, lags, window, level delta, horizon), the tree walk, the sum, the
// sorting and the clip. A target without its one-day lag is refused, as in Python.
func TestGoldenGBT(t *testing.T) {
	g, hist := readGoldenGBT(t)
	p, err := ParseModel(g.Artefact)
	if err != nil {
		t.Fatal(err)
	}
	m, ok := p.(*GBT)
	if !ok || m.Key() != "NSI_LOAD_LEVEL/1-010203/sessions_mean" || m.MaxHorizon() != 24*time.Hour {
		t.Fatalf("parsed %T %+v", p, p)
	}
	f, err := m.Forecast(hist, g.Targets)
	if err != nil {
		t.Fatal(err)
	}
	if !f.HasInterval || f.Model != "golden-gbt-1" {
		t.Errorf("forecast %+v", f)
	}
	for i := range g.Targets {
		for _, c := range []struct {
			name      string
			got, want float64
		}{{"lo", f.Lo[i], g.Expected.Lo[i]}, {"mean", f.Mean[i], g.Expected.Mean[i]}, {"hi", f.Hi[i], g.Expected.Hi[i]}} {
			if c.got != c.want { // bit-identical: the same features, tree walk, sum order, sort and clip
				t.Errorf("target %s %s: Go %.12f, Python %.12f", g.Targets[i], c.name, c.got, c.want)
			}
		}
	}
	if _, err := m.Forecast(hist, []time.Time{g.Refused}); !errors.Is(err, ErrNoHistory) {
		t.Errorf("target without its one-day lag: %v", err)
	}
	if _, err := m.Forecast(hist, []time.Time{g.Targets[len(g.Targets)-1].Add(time.Minute)}); !errors.Is(err, ErrNoHistory) {
		t.Errorf("target beyond a day: %v", err)
	}
}

// TestParseGBTRefuses: an artefact that is not exactly what the evaluator computes is refused.
func TestParseGBTRefuses(t *testing.T) {
	g, _ := readGoldenGBT(t)
	var a map[string]any
	if err := json.Unmarshal(g.Artefact, &a); err != nil {
		t.Fatal(err)
	}
	tree := func(a map[string]any) map[string]any {
		return a["quantiles"].([]any)[1].(map[string]any)["trees"].([]any)[0].(map[string]any)
	}
	for name, change := range map[string]func(map[string]any){
		"unknown attribute":    func(a map[string]any) { a["pickle"] = "x" },
		"other features":       func(a map[string]any) { a["features"] = []any{"minuteOfDay"} },
		"two quantiles":        func(a map[string]any) { a["quantiles"] = a["quantiles"].([]any)[:2] },
		"cycle":                func(a map[string]any) { tree(a)["left"].([]any)[0] = 0.0 },
		"feature out of range": func(a map[string]any) { tree(a)["feature"].([]any)[0] = 9.0 },
		"short arrays":         func(a map[string]any) { tree(a)["value"] = []any{1.0} },
		"no key":               func(a map[string]any) { a["key"] = "" },
	} {
		var c map[string]any
		if err := json.Unmarshal(g.Artefact, &c); err != nil {
			t.Fatal(err)
		}
		change(c)
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseModel(b); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := ParseModel([]byte(strings.Replace(string(g.Artefact), `"learningRate":`, `"learningRate":-`, 1))); err == nil {
		t.Error("negative learning rate accepted")
	}
}

// TestParseModelDispatch: schema 1 is Holt-Winters, schema 2 gbt-quantile.
func TestParseModelDispatch(t *testing.T) {
	b, err := os.ReadFile("testdata/golden_hw.json")
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		Artefact json.RawMessage `json:"artefact"`
	}
	if err = json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	if m, err := ParseModel(g.Artefact); err != nil {
		t.Fatal(err)
	} else if _, ok := m.(*HoltWinters); !ok || m.Key() != tAMFKey {
		t.Errorf("schema 1 parsed as %T", m)
	}
}

// gbtFull is the golden model and history with every one-day lag of the next day known.
func gbtFull(t *testing.T) (*GBT, Series, time.Time) {
	t.Helper()
	g, hist := readGoldenGBT(t)
	p, err := ParseModel(g.Artefact)
	if err != nil {
		t.Fatal(err)
	}
	hist.Values = append([]float64(nil), hist.Values...)
	for i := len(hist.Values) - 1440; i < len(hist.Values); i++ {
		if math.IsNaN(hist.Values[i]) {
			hist.Values[i] = 30
		}
	}
	return p.(*GBT), hist, hist.Start.Add(time.Duration(len(hist.Values)) * hist.Step)
}

// TestGBTServesTheWholeHorizon: the predictor's validity period [now, now+24h] overlaps 1,441
// bins (the current one is horizon 1). The last one, horizon 1,441, has the current bin as its
// one-day lag: the baseline predicts it, the model all the others; the 24 h horizon is kept.
func TestGBTServesTheWholeHorizon(t *testing.T) {
	m, hist, end := gbtFull(t)
	if m.MaxHorizon() != 24*time.Hour {
		t.Fatalf("MaxHorizon %s, want 24h", m.MaxHorizon())
	}
	for _, now := range []time.Time{end, end.Add(40 * time.Second)} {
		at := bins(analytics.Window{Start: now, End: now.Add(m.MaxHorizon())}, time.Minute)
		if len(at) != 1441 {
			t.Fatalf("now %s: %d bins", now, len(at))
		}
		if _, err := m.Forecast(hist, at); !errors.Is(err, ErrNoHistory) {
			t.Errorf("strict Forecast over horizon 1441: %v", err)
		}
		f, err := forecastFilled(m, SeasonalNaive{}, hist, at)
		if err != nil {
			t.Fatalf("now %s: %v", now, err)
		}
		if f.Filled != 1 || f.Model != m.ID() || !f.HasInterval {
			t.Errorf("now %s: filled %d, model %s, interval %v", now, f.Filled, f.Model, f.HasInterval)
		}
		// The filled bin is the baseline's: the value two days before (yesterday's is the current bin).
		last := len(at) - 1
		if want := hist.At(at[last].Add(-48 * time.Hour)); f.Mean[last] != want {
			t.Errorf("filled bin %g, baseline %g", f.Mean[last], want)
		}
		for i := range at {
			if !(f.Lo[i] <= f.Mean[i] && f.Mean[i] <= f.Hi[i]) {
				t.Fatalf("bin %d: quantiles cross: %g %g %g", i, f.Lo[i], f.Mean[i], f.Hi[i])
			}
		}
	}
}

// TestPredictorServesGBT: through the predictor (history from the store, horizon, fill), a
// provisioned GBT answers the whole 24 h validity period under its own name, the last bin
// filled by the baseline; a GBT that cannot answer falls back to the baseline as a whole.
func TestPredictorServesGBT(t *testing.T) {
	m, hist, end := gbtFull(t)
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
	if err := mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	req := Request{
		Key: tAMFKey, Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: tAMF},
		Value: tLoadMean, Window: analytics.Window{Start: now, End: now.Add(48 * time.Hour)},
	}
	p := New(Options{History: mem.History(), Clock: clk, Models: models{req.Key: m}})
	out, err := p.Predict(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if out.Model != m.ID() || out.Steps != 1441 || !out.Valid.End.Equal(now.Add(24*time.Hour)) || !out.HasInterval {
		t.Errorf("outcome %+v", out)
	}
	// An hour of yesterday missing (60 bins > 1 % of 1,441): the GBT refuses as a whole and the
	// baseline answers.
	var keep []store.HistoryPoint
	for _, pt := range pts {
		if d := now.Sub(pt.Start); d > 23*time.Hour || d < 22*time.Hour { // an hour of yesterday missing
			keep = append(keep, pt)
		}
	}
	mem2 := memory.New(memory.Options{Clock: clk})
	if err = mem2.History().Put(context.Background(), keep); err != nil {
		t.Fatal(err)
	}
	out, err = New(Options{History: mem2.History(), Clock: clk, Models: models{req.Key: m}}).Predict(context.Background(), req)
	if err != nil || out.Model != ModelSeasonalNaive {
		t.Errorf("an hour of yesterday missing: %+v %v", out, err)
	}
}

// TestGBTFillIsBounded: a few bins without their one-day lag (gaps in yesterday's history) are
// the baseline's; more than MaxFillShare of the bins refuse the whole forecast, as does a target
// beyond horizon SeasonSteps+1 or one without any known lag.
func TestGBTFillIsBounded(t *testing.T) {
	m, hist, end := gbtFull(t)
	at := bins(analytics.Window{Start: end, End: end.Add(24 * time.Hour)}, time.Minute)
	gap := append([]float64(nil), hist.Values...)
	gap[len(gap)-1440+100] = math.NaN()
	g1 := Series{Start: hist.Start, Step: hist.Step, Values: gap}
	if f, err := forecastFilled(m, SeasonalNaive{}, g1, at); err != nil || f.Filled != 2 {
		t.Errorf("one gap: filled %d, %v", f.Filled, err)
	}
	many := append([]float64(nil), hist.Values...)
	for i := range 14 { // with the structural bin, 15 > 1 % of 1,441
		many[len(many)-1440+200+i] = math.NaN()
	}
	if _, err := forecastFilled(m, SeasonalNaive{}, Series{Start: hist.Start, Step: hist.Step, Values: many}, at); !errors.Is(err, ErrNoHistory) {
		t.Errorf("15 bins to fill: %v", err)
	}
	if _, _, err := m.ForecastPartial(hist, []time.Time{end.Add(1441 * time.Minute)}); !errors.Is(err, ErrNoHistory) {
		t.Errorf("horizon 1442: %v", err)
	}
	if _, _, err := m.ForecastPartial(hist, []time.Time{end.Add(-time.Minute)}); !errors.Is(err, ErrNoHistory) {
		t.Errorf("a target in the history: %v", err)
	}
	if _, _, err := m.ForecastPartial(hist, []time.Time{end.Add(1440 * time.Minute)}); !errors.Is(err, ErrNoHistory) {
		t.Errorf("only the structural bin: %v", err)
	}
}

// TestGBTNonFiniteRefused: finite leaves that overflow are refused (the baseline answers).
func TestGBTNonFiniteRefused(t *testing.T) {
	g, hist := readGoldenGBT(t)
	var a GBTArtefact
	if err := json.Unmarshal(g.Artefact, &a); err != nil {
		t.Fatal(err)
	}
	a.Quantiles[0].LearningRate = math.MaxFloat64
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseGBT(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Forecast(hist, g.Targets[:1]); err == nil {
		t.Error("an overflowing quantile was served")
	}
}

// FuzzParseGBT: no artefact, however malformed, makes the parser or the evaluator panic or loop.
func FuzzParseGBT(f *testing.F) {
	g, hist := readGoldenGBTF(f)
	f.Add([]byte(g.Artefact))
	f.Add([]byte(`{"schema":2}`))
	f.Add([]byte(`{"schema":2,"algorithm":"gbt-quantile","modelId":"m","key":"k","stepSeconds":60,"seasonSteps":1440,` +
		`"features":["minuteOfDay","lag1d","lag2d","lag1dWindowMean","levelDelta","horizonSteps"],"windowHalfSteps":15,` +
		`"levelSteps":60,"maxHorizonSeconds":86400,"quantiles":[{"q":0.1,"init":1,"learningRate":0.1,"trees":` +
		`[{"feature":[0,0,0],"threshold":[1,0,0],"left":[1,-1,-1],"right":[2,-1,-1],"value":[0,1,2]}]},` +
		`{"q":0.5,"init":1,"learningRate":0.1,"trees":[]},{"q":0.9,"init":1,"learningRate":0.1,"trees":[]}]}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := ParseModel(b)
		if err != nil {
			return
		}
		if m, ok := p.(*GBT); ok {
			if f, err := m.Forecast(hist, g.Targets); err == nil && len(f.Mean) != len(g.Targets) {
				t.Errorf("%d predictions for %d targets", len(f.Mean), len(g.Targets))
			}
		}
	})
}

func readGoldenGBTF(f *testing.F) (goldenGBT, Series) {
	f.Helper()
	b, err := os.ReadFile("testdata/golden_gbt.json")
	if err != nil {
		f.Fatal(err)
	}
	var g goldenGBT
	if err = json.Unmarshal(b, &g); err != nil {
		f.Fatal(err)
	}
	hist := Series{Start: g.History.Start, Step: time.Duration(g.History.StepSeconds) * time.Second}
	for _, v := range g.History.Values {
		if v == nil {
			hist.Values = append(hist.Values, math.NaN())
		} else {
			hist.Values = append(hist.Values, *v)
		}
	}
	return g, hist
}
