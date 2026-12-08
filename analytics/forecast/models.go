// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// Forecast is the prediction for the bins starting at At: the mean and an interval [Lo, Hi]
// (the nominal 10 % and 90 % quantiles; equal to the mean when the model has no interval).
type Forecast struct {
	At            []time.Time
	Mean, Lo, Hi  []float64
	Model         string // the model that produced it (an artefact's modelId, or a baseline)
	HasInterval   bool
	HistoryPoints int // known bins the model used
	Filled        int // bins the baseline predicted for a PartialModel (named Model nonetheless)
}

// Model predicts from the recent history.
type Model interface {
	ID() string
	Forecast(hist Series, at []time.Time) (Forecast, error)
}

// ErrNoHistory: the history holds nothing the model can predict from.
var ErrNoHistory = errors.New("forecast: not enough history")

// Baseline names.
const (
	ModelSeasonalNaive = "seasonal-naive"
	ModelPersistence   = "persistence"
)

// SeasonalNaive predicts the value of the same bin one season earlier (the most recent earlier
// season with a value, up to MaxSeasons back); without any, the mean of the last Recent bins
// (persistence). Its interval is the 10 % and 90 % quantiles of the seasonal errors it would
// have made over the history.
type SeasonalNaive struct {
	Season     time.Duration // default 24h
	MaxSeasons int           // default 7
	Recent     int           // bins for persistence, default 60
}

func (m SeasonalNaive) defaults() SeasonalNaive {
	if m.Season <= 0 {
		m.Season = 24 * time.Hour
	}
	if m.MaxSeasons <= 0 {
		m.MaxSeasons = 7
	}
	if m.Recent <= 0 {
		m.Recent = 60
	}
	return m
}

func (m SeasonalNaive) ID() string { return ModelSeasonalNaive }

func (m SeasonalNaive) Forecast(hist Series, at []time.Time) (Forecast, error) {
	m = m.defaults()
	if hist.Known() == 0 {
		return Forecast{}, ErrNoHistory
	}
	f := Forecast{
		At: at, Mean: make([]float64, len(at)), Lo: make([]float64, len(at)), Hi: make([]float64, len(at)),
		HistoryPoints: hist.Known(),
	}
	errs := m.seasonalErrors(hist)
	var q10, q90 float64
	if len(errs) >= 30 {
		q10, q90 = quantile(errs, 0.1), quantile(errs, 0.9)
		f.HasInterval = true
	}
	recent, nRecent := hist.lastKnown(m.Recent)
	seasonal := 0
	for i, t := range at {
		v := math.NaN()
		for k := 1; k <= m.MaxSeasons && math.IsNaN(v); k++ {
			v = hist.At(t.Add(-time.Duration(k) * m.Season))
		}
		if math.IsNaN(v) {
			if nRecent == 0 {
				return Forecast{}, ErrNoHistory
			}
			f.Mean[i], f.Lo[i], f.Hi[i] = recent, recent, recent
			continue
		}
		seasonal++
		f.Mean[i] = v
		if f.HasInterval {
			f.Lo[i], f.Hi[i] = v+q10, v+q90
		} else {
			f.Lo[i], f.Hi[i] = v, v
		}
	}
	f.Model = ModelSeasonalNaive
	if seasonal == 0 {
		f.Model, f.HasInterval = ModelPersistence, false
	}
	return f, nil
}

// seasonalErrors are y(t) - y(t-season) over the history.
func (m SeasonalNaive) seasonalErrors(hist Series) []float64 {
	lag := int(m.Season / hist.Step)
	var out []float64
	for i := lag; i < len(hist.Values); i++ {
		a, b := hist.Values[i], hist.Values[i-lag]
		if !math.IsNaN(a) && !math.IsNaN(b) {
			out = append(out, a-b)
		}
	}
	return out
}

func quantile(v []float64, q float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	if len(s) == 0 {
		return 0
	}
	pos := q * float64(len(s)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	return s[lo] + (s[hi]-s[lo])*(pos-float64(lo))
}

// ErrStaleState: the model's state is older than the history it is given, so it cannot be
// brought up to date (TS 23.288 leaves model validity to the implementation).
var ErrStaleState = errors.New("the model state is older than the history window")

// Artefact is the JSON model file the MTLF provides (schema 1): a Holt-Winters additive model
// with its state at State.Time. The phase of a bin starting at t is (t.Unix()/StepSeconds) mod
// SeasonSteps, so state and evaluator agree on the seasonal index without an offset.
type Artefact struct {
	Schema      int    `json:"schema"`
	ModelID     string `json:"modelId"`
	AnalyticsID string `json:"analyticsId"`
	Key         string `json:"key"`
	Algorithm   string `json:"algorithm"`
	StepSeconds int64  `json:"stepSeconds"`
	SeasonSteps int    `json:"seasonSteps"`
	Params      struct {
		Alpha float64 `json:"alpha"`
		Beta  float64 `json:"beta"`
		Gamma float64 `json:"gamma"`
	} `json:"params"`
	State struct {
		// Time is the end of the last bin the state includes.
		Time     time.Time `json:"time"`
		Level    float64   `json:"level"`
		Trend    float64   `json:"trend"`
		Seasonal []float64 `json:"seasonal"`
	} `json:"state"`
	// Residuals are the 10 % and 90 % error quantiles measured by the MTLF for forecasts up to
	// MaxHorizonSteps ahead, by increasing horizon.
	Residuals []struct {
		MaxHorizonSteps int     `json:"maxHorizonSteps"`
		Q10             float64 `json:"q10"`
		Q90             float64 `json:"q90"`
	} `json:"residuals"`
	MaxHorizonSeconds int64    `json:"maxHorizonSeconds"`
	ClipMin           *float64 `json:"clipMin,omitempty"`
	ClipMax           *float64 `json:"clipMax,omitempty"`
	TrainedFrom       string   `json:"trainedFrom,omitempty"`
	TrainedTo         string   `json:"trainedTo,omitempty"`
	Samples           int      `json:"samples,omitempty"`
}

// AlgorithmHoltWinters is the only artefact algorithm this evaluator supports.
const AlgorithmHoltWinters = "holt-winters-additive"

// ParseArtefact decodes and checks an artefact.
func ParseArtefact(b []byte) (*HoltWinters, error) {
	var a Artefact
	dec := json.NewDecoder(bytesReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return nil, fmt.Errorf("model artefact: %w", err)
	}
	switch {
	case a.Schema != 1:
		return nil, fmt.Errorf("model artefact: schema %d, want 1", a.Schema)
	case a.Algorithm != AlgorithmHoltWinters:
		return nil, fmt.Errorf("model artefact: algorithm %q is not supported", a.Algorithm)
	case a.ModelID == "" || a.Key == "":
		return nil, errors.New("model artefact: modelId and key are required")
	case a.StepSeconds <= 0 || a.SeasonSteps <= 1 || len(a.State.Seasonal) != a.SeasonSteps:
		return nil, fmt.Errorf("model artefact: step %ds, season %d, %d seasonal values", a.StepSeconds, a.SeasonSteps, len(a.State.Seasonal))
	case a.State.Time.IsZero():
		return nil, errors.New("model artefact: state.time is required")
	case !inUnit(a.Params.Alpha) || !inUnit(a.Params.Beta) || !inUnit(a.Params.Gamma):
		return nil, errors.New("model artefact: alpha, beta and gamma must be in [0, 1]")
	}
	for _, v := range append([]float64{a.State.Level, a.State.Trend}, a.State.Seasonal...) {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, errors.New("model artefact: state values must be finite")
		}
	}
	return &HoltWinters{a: a}, nil
}

func inUnit(v float64) bool { return v >= 0 && v <= 1 }

// HoltWinters evaluates an additive Holt-Winters artefact (ETS(A,A,A)):
//
//	l_t = α(y_t − s_{t−m}) + (1−α)(l_{t−1} + b_{t−1})
//	b_t = β(l_t − l_{t−1}) + (1−β) b_{t−1}
//	s_t = γ(y_t − l_t) + (1−γ) s_{t−m}
//	ŷ_{t+h} = l_t + h·b_t + s_{t+h−m}
//
// A missing observation advances the state without an update (l_t = l_{t−1} + b_{t−1}).
type HoltWinters struct{ a Artefact }

func (m *HoltWinters) ID() string          { return m.a.ModelID }
func (m *HoltWinters) Artefact() Artefact  { return m.a }
func (m *HoltWinters) step() time.Duration { return time.Duration(m.a.StepSeconds) * time.Second }
func (m *HoltWinters) phase(t time.Time) int {
	return int((t.Unix() / m.a.StepSeconds) % int64(m.a.SeasonSteps))
}

func (m *HoltWinters) MaxHorizon() time.Duration {
	if m.a.MaxHorizonSeconds <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(m.a.MaxHorizonSeconds) * time.Second
}

// Forecast updates a copy of the state with the history bins after State.Time, then predicts.
func (m *HoltWinters) Forecast(hist Series, at []time.Time) (Forecast, error) {
	if hist.Step != m.step() {
		return Forecast{}, fmt.Errorf("model %s: history step %s, model step %s", m.a.ModelID, hist.Step, m.step())
	}
	a := m.a
	if a.State.Time.Before(hist.Start) {
		// The state is older than the history: the bins between them are unknown, and advancing
		// level and trend across them would extrapolate the trend without data. The model is
		// unusable for this history (the predictor answers with the baseline).
		return Forecast{}, fmt.Errorf("model %s: %w (state at %s, history from %s)", a.ModelID, ErrStaleState,
			a.State.Time.UTC().Format(time.RFC3339), hist.Start.UTC().Format(time.RFC3339))
	}
	level, trend := a.State.Level, a.State.Trend
	seasonal := append([]float64(nil), a.State.Seasonal...)
	t := a.State.Time.UTC()
	used := 0
	for ; !t.Before(hist.Start) && t.Before(hist.End()); t = t.Add(m.step()) {
		y := hist.At(t)
		p := m.phase(t)
		if math.IsNaN(y) {
			level += trend
			continue
		}
		used++
		prev := level
		level = a.Params.Alpha*(y-seasonal[p]) + (1-a.Params.Alpha)*(level+trend)
		trend = a.Params.Beta*(level-prev) + (1-a.Params.Beta)*trend
		seasonal[p] = a.Params.Gamma*(y-level) + (1-a.Params.Gamma)*seasonal[p]
	}
	f := Forecast{
		At: at, Mean: make([]float64, len(at)), Lo: make([]float64, len(at)), Hi: make([]float64, len(at)),
		Model: a.ModelID, HasInterval: len(a.Residuals) > 0, HistoryPoints: used,
	}
	for i, target := range at {
		h := int(target.Sub(t)/m.step()) + 1
		if h < 1 {
			h = 1
		}
		mean := level + float64(h)*trend + seasonal[m.phase(target)]
		lo, hi := mean, mean
		if f.HasInterval {
			r := a.Residuals[len(a.Residuals)-1]
			for _, x := range a.Residuals {
				if h <= x.MaxHorizonSteps {
					r = x
					break
				}
			}
			lo, hi = mean+r.Q10, mean+r.Q90
		}
		f.Mean[i], f.Lo[i], f.Hi[i] = m.clip(mean), m.clip(lo), m.clip(hi)
	}
	return f, nil
}

func (m *HoltWinters) clip(v float64) float64 {
	if m.a.ClipMin != nil && v < *m.a.ClipMin {
		v = *m.a.ClipMin
	}
	if m.a.ClipMax != nil && v > *m.a.ClipMax {
		v = *m.a.ClipMax
	}
	return v
}

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
