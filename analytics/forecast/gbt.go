// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
)

// AlgorithmGBTQuantile is the schema-2 artefact algorithm: gradient-boosted quantile trees
// (mtlf/nwdaf_mtlf/gbt.py), stored as plain data and evaluated here.
const AlgorithmGBTQuantile = "gbt-quantile"

// gbtFeatures are the features, in this order, that the evaluator computes (gbt.py FEATURES).
var gbtFeatures = []string{"minuteOfDay", "lag1d", "lag2d", "lag1dWindowMean", "levelDelta", "horizonSteps"}

// Bounds of an accepted artefact.
const (
	maxGBTTrees = 2000
	maxGBTNodes = 255
)

// GBTTree is one regression tree as parallel arrays: node i is a leaf when Left[i] < 0;
// otherwise a row goes to Left[i] when its Feature[i] value is <= Threshold[i], else to Right[i].
type GBTTree struct {
	Feature   []int     `json:"feature"`
	Threshold []float64 `json:"threshold"`
	Left      []int     `json:"left"`
	Right     []int     `json:"right"`
	Value     []float64 `json:"value"`
}

// GBTQuantile is the ensemble of one quantile: Init + LearningRate * the sum of the leaves.
type GBTQuantile struct {
	Q            float64   `json:"q"`
	Init         float64   `json:"init"`
	LearningRate float64   `json:"learningRate"`
	Trees        []GBTTree `json:"trees"`
}

// GBTArtefact is the schema-2 model file.
type GBTArtefact struct {
	Schema            int           `json:"schema"`
	ModelID           string        `json:"modelId"`
	AnalyticsID       string        `json:"analyticsId"`
	Key               string        `json:"key"`
	Algorithm         string        `json:"algorithm"`
	StepSeconds       int64         `json:"stepSeconds"`
	SeasonSteps       int           `json:"seasonSteps"`
	Features          []string      `json:"features"`
	WindowHalfSteps   int           `json:"windowHalfSteps"`
	LevelSteps        int           `json:"levelSteps"`
	Quantiles         []GBTQuantile `json:"quantiles"`
	MaxHorizonSeconds int64         `json:"maxHorizonSeconds"`
	ClipMin           *float64      `json:"clipMin,omitempty"`
	ClipMax           *float64      `json:"clipMax,omitempty"`
	TrainedFrom       string        `json:"trainedFrom,omitempty"`
	TrainedTo         string        `json:"trainedTo,omitempty"`
	Samples           int           `json:"samples,omitempty"`
}

// Provisioned is a model from an artefact: a Model with the key it predicts.
type Provisioned interface {
	Model
	Key() string
	MaxHorizon() time.Duration
}

// Key implements Provisioned.
func (m *HoltWinters) Key() string { return m.a.Key }

// ParseModel decodes an artefact of either schema: 1 (Holt-Winters) or 2 (gbt-quantile).
func ParseModel(b []byte) (Provisioned, error) {
	var head struct {
		Schema int `json:"schema"`
	}
	if err := json.Unmarshal(b, &head); err != nil {
		return nil, fmt.Errorf("model artefact: %w", err)
	}
	if head.Schema == 2 {
		return ParseGBT(b)
	}
	return ParseArtefact(b)
}

// ParseGBT decodes and checks a schema-2 artefact.
func ParseGBT(b []byte) (*GBT, error) {
	var a GBTArtefact
	dec := json.NewDecoder(bytesReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return nil, fmt.Errorf("model artefact: %w", err)
	}
	switch {
	case a.Schema != 2 || a.Algorithm != AlgorithmGBTQuantile:
		return nil, fmt.Errorf("model artefact: schema %d algorithm %q, want 2 %q", a.Schema, a.Algorithm, AlgorithmGBTQuantile)
	case a.ModelID == "" || a.Key == "":
		return nil, errors.New("model artefact: modelId and key are required")
	case a.StepSeconds <= 0 || a.SeasonSteps <= 1 || a.WindowHalfSteps < 0 || a.LevelSteps < 1:
		return nil, errors.New("model artefact: step, season, window and level must be positive")
	case !slices.Equal(a.Features, gbtFeatures):
		return nil, fmt.Errorf("model artefact: features %v, want %v", a.Features, gbtFeatures)
	case len(a.Quantiles) != 3 || a.Quantiles[0].Q != 0.1 || a.Quantiles[1].Q != 0.5 || a.Quantiles[2].Q != 0.9:
		return nil, errors.New("model artefact: quantiles must be 0.1, 0.5 and 0.9")
	}
	for _, q := range a.Quantiles {
		if !finite(q.Init) || !finite(q.LearningRate) || q.LearningRate <= 0 || len(q.Trees) > maxGBTTrees {
			return nil, fmt.Errorf("model artefact: quantile %g: init, learning rate or tree count", q.Q)
		}
		for i, t := range q.Trees {
			if err := t.check(len(gbtFeatures)); err != nil {
				return nil, fmt.Errorf("model artefact: quantile %g tree %d: %w", q.Q, i, err)
			}
		}
	}
	return &GBT{a: a}, nil
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// check: equal lengths, children after their parent (no cycle) and in range, a feature index
// on every inner node, finite numbers.
func (t GBTTree) check(features int) error {
	n := len(t.Value)
	if n == 0 || n > maxGBTNodes || len(t.Feature) != n || len(t.Threshold) != n || len(t.Left) != n || len(t.Right) != n {
		return errors.New("node arrays")
	}
	for i := range n {
		if !finite(t.Value[i]) || !finite(t.Threshold[i]) {
			return fmt.Errorf("node %d: not finite", i)
		}
		if t.Left[i] < 0 {
			continue
		}
		if t.Left[i] <= i || t.Left[i] >= n || t.Right[i] <= i || t.Right[i] >= n {
			return fmt.Errorf("node %d: children", i)
		}
		if t.Feature[i] < 0 || t.Feature[i] >= features {
			return fmt.Errorf("node %d: feature %d", i, t.Feature[i])
		}
	}
	return nil
}

func (t GBTTree) leaf(x []float64) float64 {
	i := 0
	for t.Left[i] >= 0 {
		if x[t.Feature[i]] <= t.Threshold[i] {
			i = t.Left[i]
		} else {
			i = t.Right[i]
		}
	}
	return t.Value[i]
}

// GBT evaluates a gbt-quantile artefact: Mean is the 0.5 quantile, Lo and Hi the 0.1 and 0.9
// quantiles (sorted per bin, so that they never cross), all clipped to the artefact's range.
type GBT struct{ a GBTArtefact }

func (m *GBT) ID() string            { return m.a.ModelID }
func (m *GBT) Key() string           { return m.a.Key }
func (m *GBT) Artefact() GBTArtefact { return m.a }
func (m *GBT) step() time.Duration   { return time.Duration(m.a.StepSeconds) * time.Second }

// MaxHorizon is the artefact's, at most one season (SeasonSteps steps): the predictor's
// validity period [now, now+MaxHorizon] then overlaps bins up to horizon SeasonSteps+1, the last
// of which ForecastPartial leaves to the baseline (its one-day lag is the current bin).
func (m *GBT) MaxHorizon() time.Duration {
	limit := time.Duration(m.a.SeasonSteps) * m.step()
	if m.a.MaxHorizonSeconds > 0 {
		limit = min(limit, time.Duration(m.a.MaxHorizonSeconds)*time.Second)
	}
	return limit
}

func meanKnown(v []float64) float64 {
	sum, n := 0.0, 0
	for _, x := range v {
		if !math.IsNaN(x) {
			sum += x
			n++
		}
	}
	if n == 0 {
		return math.NaN()
	}
	return sum / float64(n)
}

// features of bin index t from origin o (the end of the history): gbt.py features.
func (m *GBT) features(y []float64, phase0, o, t int) ([]float64, bool) {
	s, w, l := m.a.SeasonSteps, m.a.WindowHalfSteps, m.a.LevelSteps
	h := t - o + 1 // t = o, the first bin after the history, is horizon 1
	if h < 1 || h > s || t-s < 0 {
		return nil, false
	}
	lag1 := y[t-s]
	if math.IsNaN(lag1) {
		return nil, false
	}
	lag2 := math.NaN()
	if t-2*s >= 0 {
		lag2 = y[t-2*s]
	}
	if math.IsNaN(lag2) {
		lag2 = lag1
	}
	lo, hi := max(0, t-s-w), min(o, t-s+w+1)
	win := math.NaN()
	if hi > lo {
		win = meanKnown(y[lo:hi])
	}
	if math.IsNaN(win) {
		win = lag1
	}
	delta := math.NaN()
	if o-l-s >= 0 {
		delta = meanKnown(y[o-l:o]) - meanKnown(y[o-l-s:o-s])
	}
	if math.IsNaN(delta) {
		delta = 0
	}
	return []float64{float64((phase0 + t) % s), lag1, lag2, win, delta, float64(h)}, true
}

// MaxFillShare bounds the bins of a GBT forecast that the baseline may fill (at least one): a
// forecast named after the model is at least 99 % the model's, so its accuracy is the model's.
const MaxFillShare = 0.01

// PartialModel predicts the bins it can: ok[i] is false for a bin it cannot predict, which the
// predictor fills from its baseline. An error refuses the whole forecast.
type PartialModel interface {
	ForecastPartial(hist Series, at []time.Time) (f Forecast, ok []bool, err error)
}

// Forecast predicts every bin at, or refuses the whole forecast (ErrNoHistory) when one of them
// cannot be predicted.
func (m *GBT) Forecast(hist Series, at []time.Time) (Forecast, error) {
	f, ok, err := m.ForecastPartial(hist, at)
	if err != nil {
		return Forecast{}, err
	}
	for i, b := range ok {
		if !b {
			return Forecast{}, fmt.Errorf("model %s: %w (no one-day lag for %s)", m.a.ModelID, ErrNoHistory,
				at[i].UTC().Format(time.RFC3339))
		}
	}
	return f, nil
}

// ForecastPartial predicts the bins at from the history, whose end is the forecast origin (the
// current bin is horizon 1). A bin whose one-day lag is not known cannot be predicted (ok false):
// a missing bin of the history, or, at horizon SeasonSteps+1, the current bin itself. A target
// before the origin or beyond horizon SeasonSteps+1, or more such bins than MaxFillShare of them
// (at least one), refuse the whole forecast (ErrNoHistory).
func (m *GBT) ForecastPartial(hist Series, at []time.Time) (Forecast, []bool, error) {
	if hist.Step != m.step() {
		return Forecast{}, nil, fmt.Errorf("model %s: history step %s, model step %s", m.a.ModelID, hist.Step, m.step())
	}
	stepS := m.a.StepSeconds
	phase0 := int((hist.Start.Unix() / stepS) % int64(m.a.SeasonSteps))
	o := len(hist.Values)
	f := Forecast{
		At: at, Mean: make([]float64, len(at)), Lo: make([]float64, len(at)), Hi: make([]float64, len(at)),
		Model: m.a.ModelID, HasInterval: true, HistoryPoints: hist.Known(),
	}
	ok := make([]bool, len(at))
	fill, maxFill := 0, max(1, int(MaxFillShare*float64(len(at))))
	for i, t := range at {
		ti := hist.Index(t)
		if h := ti - o + 1; h < 1 || h > m.a.SeasonSteps+1 {
			return Forecast{}, nil, fmt.Errorf("model %s: %w (%s is not within a day ahead)", m.a.ModelID, ErrNoHistory,
				t.UTC().Format(time.RFC3339))
		}
		x, known := m.features(hist.Values, phase0, o, ti)
		if !known {
			if fill++; fill > maxFill {
				return Forecast{}, nil, fmt.Errorf("model %s: %w (more than %d bins without a one-day lag)", m.a.ModelID,
					ErrNoHistory, maxFill)
			}
			continue
		}
		var q [3]float64
		for j, e := range m.a.Quantiles {
			// As gbt.py: the leaves are summed first (bit-identical results).
			sum := 0.0
			for _, tr := range e.Trees {
				sum += tr.leaf(x)
			}
			q[j] = e.Init + e.LearningRate*sum
			if !finite(q[j]) { // finite leaves can still overflow: the baseline answers instead
				return Forecast{}, nil, fmt.Errorf("model %s: quantile %g is not finite", m.a.ModelID, e.Q)
			}
		}
		slices.Sort(q[:])
		f.Lo[i], f.Mean[i], f.Hi[i] = m.clip(q[0]), m.clip(q[1]), m.clip(q[2])
		ok[i] = true
	}
	if fill == len(at) {
		return Forecast{}, nil, fmt.Errorf("model %s: %w (no bin has its one-day lag)", m.a.ModelID, ErrNoHistory)
	}
	return f, ok, nil
}

func (m *GBT) clip(v float64) float64 {
	if m.a.ClipMin != nil && v < *m.a.ClipMin {
		v = *m.a.ClipMin
	}
	if m.a.ClipMax != nil && v > *m.a.ClipMax {
		v = *m.a.ClipMax
	}
	return v
}
