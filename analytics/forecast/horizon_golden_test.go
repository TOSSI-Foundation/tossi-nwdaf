// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

type goldenHorizon struct {
	Artefact  json.RawMessage `json:"artefact"`
	Validated int             `json:"validatedHorizonSteps"`
	History   struct {
		Start       time.Time  `json:"start"`
		StepSeconds int64      `json:"stepSeconds"`
		Values      []*float64 `json:"values"`
	} `json:"history"`
	Targets  []time.Time `json:"targets"`
	Expected []float64   `json:"expected"`
}

func readGoldenHorizon(t *testing.T) (goldenHorizon, *HoltWinters, Series) {
	t.Helper()
	b, err := os.ReadFile("testdata/golden_hw_horizon.json")
	if err != nil {
		t.Fatal(err)
	}
	var g goldenHorizon
	if err = json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	p, err := ParseModel(g.Artefact)
	if err != nil {
		t.Fatal(err)
	}
	m, ok := p.(*HoltWinters)
	if !ok {
		t.Fatalf("model %T", p)
	}
	hist := Series{Start: g.History.Start, Step: time.Duration(g.History.StepSeconds) * time.Second}
	for _, v := range g.History.Values {
		if v == nil {
			hist.Values = append(hist.Values, math.NaN())
		} else {
			hist.Values = append(hist.Values, *v)
		}
	}
	return g, m, hist
}

// TestGoldenHorizonLimited: an artefact trained horizon-limited by the Python MTLF
// (mtlf/tools/golden_horizon.py). Go reads its served horizon from maxHorizonSeconds, reproduces
// the Python forecasts of every bin it may serve after the same continuation of history, and the
// bins a validity period [now, now+MaxHorizon] reaches lie within the horizon the MTLF validated,
// counted from the end of the data, wherever now falls in its minute (bins are written 10 s
// after they end).
func TestGoldenHorizonLimited(t *testing.T) {
	g, m, hist := readGoldenHorizon(t)
	validated := time.Duration(g.Validated) * time.Minute
	if m.MaxHorizon() >= validated || m.MaxHorizon() <= 0 {
		t.Fatalf("MaxHorizon %s, validated %s", m.MaxHorizon(), validated)
	}
	f, err := m.Forecast(hist, g.Targets)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range g.Expected {
		if math.Abs(f.Mean[i]-want) > 1e-6 {
			t.Errorf("target %s: Go %.9f, Python %.9f", g.Targets[i], f.Mean[i], want)
		}
	}
	end := hist.End()
	for _, off := range []time.Duration{0, 5 * time.Second, 10 * time.Second, 40 * time.Second, 59 * time.Second} {
		now := end.Add(off)
		reach := len(bins(analytics.Window{Start: now, End: now.Add(m.MaxHorizon())}, time.Minute))
		if off < 10*time.Second {
			reach++ // the last ended bin is not written yet
		}
		if reach > g.Validated {
			t.Errorf("now +%s: the period reaches %d bins past the data, validated %d", off, reach, g.Validated)
		}
	}
}

// TestPredictorServesGoldenHorizon: through the predictor, the golden model answers a period
// within its served horizon and the baseline answers one bin more.
func TestPredictorServesGoldenHorizon(t *testing.T) {
	_, m, hist := readGoldenHorizon(t)
	now := hist.End().Add(40 * time.Second)
	clk := clock.NewManual(now)
	mem := memory.New(memory.Options{Clock: clk})
	subject := map[string]string{store.SubjectSnssai: "1-010203"}
	var pts []store.HistoryPoint
	for i, v := range hist.Values {
		if math.IsNaN(v) {
			continue
		}
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: subject,
			Start: hist.Start.Add(time.Duration(i) * time.Minute), Interval: time.Minute, Values: map[string]float64{"sessions_mean": v},
		})
	}
	if err := mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	key := m.Key()
	p := New(Options{History: mem.History(), Clock: clk, Models: models{key: m}})
	for _, c := range []struct {
		d     time.Duration
		model bool
	}{{m.MaxHorizon(), true}, {m.MaxHorizon() + time.Minute, false}} {
		out, err := p.Predict(context.Background(), Request{
			Key: key, Series: store.SeriesSliceSessions, Subject: subject,
			Value: "sessions_mean", Window: analytics.Window{Start: now, End: now.Add(c.d)},
		})
		if err != nil {
			t.Fatalf("period %s: %v", c.d, err)
		}
		if (out.Model == m.ID()) != c.model || !out.Valid.End.Equal(now.Add(c.d)) {
			t.Errorf("period %s: model %s, valid end now+%s", c.d, out.Model, out.Valid.End.Sub(now))
		}
	}
}
