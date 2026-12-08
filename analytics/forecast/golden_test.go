// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"encoding/json"
	"math"
	"os"
	"testing"
	"time"
)

// TestGoldenHoltWinters: the forecasts of a model fitted by the Python MTLF
// (mtlf/tools/golden.py), after updating its state with the same continuation of history, are
// reproduced here: the two implementations agree on the equations, the missing-value rule and
// the seasonal phase.
func TestGoldenHoltWinters(t *testing.T) {
	b, err := os.ReadFile("testdata/golden_hw.json")
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		Artefact json.RawMessage `json:"artefact"`
		History  struct {
			Start       time.Time  `json:"start"`
			StepSeconds int64      `json:"stepSeconds"`
			Values      []*float64 `json:"values"`
		} `json:"history"`
		Targets  []time.Time `json:"targets"`
		Expected []float64   `json:"expected"`
	}
	if err = json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	m, err := ParseArtefact(g.Artefact)
	if err != nil {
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
	f, err := m.Forecast(hist, g.Targets)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range g.Expected {
		if math.Abs(f.Mean[i]-want) > 1e-6 {
			t.Errorf("target %s: Go %.9f, Python %.9f", g.Targets[i], f.Mean[i], want)
		}
	}
}
