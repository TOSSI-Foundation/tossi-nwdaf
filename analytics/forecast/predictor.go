// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Defaults.
const (
	DefaultStep       = time.Minute
	DefaultLookback   = 8 * 24 * time.Hour // seven daily seasons and the current day
	DefaultMaxHorizon = 24 * time.Hour
	defaultTimeout    = 5 * time.Second
)

// ErrHorizon: the requested period starts beyond the horizon the model can predict.
var ErrHorizon = errors.New("forecast: the period is beyond the prediction horizon")

// Models returns the provisioned model of a key ("NF_LOAD/AMF/load_mean"), or nil.
type Models interface {
	Model(key string) Model
}

// ShadowModels gives the model, if any, evaluated in shadow for a key: its predictions are made
// and recorded, never served (mlmodel.Client: a suspended model or a candidate).
type ShadowModels interface {
	Shadow(key string) Model
}

// ConfidenceSource returns the confidence (0..100) of predictions of key with the given
// horizon, as the accuracy monitor measured it; false when it has not measured enough.
type ConfidenceSource interface {
	// Confidence is that of the given model (an artefact's ID or a baseline) of key.
	Confidence(key, model string, horizon time.Duration) (int, bool)
}

// Record is one prediction, for the accuracy monitor (aggregates only).
type Record struct {
	Key, Series, Value string
	Subject            map[string]string
	Made               time.Time
	Valid              analytics.Window
	Mean, Lo, Hi       float64
	// AvgLo and AvgHi are the means of the bins' interval bounds: the interval of the window mean.
	AvgLo, AvgHi float64
	HasInterval  bool
	Model        string
	Confidence   int
	// Shadow: a shadow model's prediction (not served); the served one is Base.
	Shadow bool
	// Base is the baseline's prediction for the same bins when Model is an MTLF model (served or
	// in shadow): the paired comparison (accuracy).
	Base *BaseRecord
	// Resolution is the step consumers receive the value in (1: integers); 0: as computed.
	Resolution float64
}

// BaseRecord is the baseline's prediction paired with a model's.
type BaseRecord struct {
	Model        string
	Mean         float64
	AvgLo, AvgHi float64
	HasInterval  bool
}

// Log keeps the predictions made (the accuracy monitor implements it).
type Log interface {
	Record(r Record)
}

// Options configures a Predictor.
type Options struct {
	History    store.History
	Models     Models
	Confidence ConfidenceSource
	Log        Log
	Step       time.Duration
	Lookback   time.Duration
	MaxHorizon time.Duration
	Timeout    time.Duration
	Clock      clock.Clock
	Baseline   SeasonalNaive
}

// Predictor predicts history series.
type Predictor struct {
	o     Options
	cache *historyCache // the history read (cache.go)
}

// New returns a Predictor.
func New(o Options) *Predictor {
	if o.Step <= 0 {
		o.Step = DefaultStep
	}
	if o.Lookback <= 0 {
		o.Lookback = DefaultLookback
	}
	if o.MaxHorizon <= 0 {
		o.MaxHorizon = DefaultMaxHorizon
	}
	if o.Timeout <= 0 {
		o.Timeout = defaultTimeout
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	return &Predictor{o: o, cache: newHistoryCache()}
}

// Request is one series to predict over Window (its start in the future).
type Request struct {
	Key     string
	Series  string
	Subject map[string]string
	Value   string
	Window  analytics.Window
	// Resolution is the step consumers receive the value in (the engines round to integers: 1).
	Resolution float64
}

// Outcome summarises the forecast over the valid part of the window.
type Outcome struct {
	Mean, Min, Max, Variance float64
	Lo, Hi                   float64 // lowest Lo and highest Hi over the bins
	AvgLo, AvgHi             float64 // mean of the bins' bounds: the interval of Mean
	HasInterval              bool
	Steps                    int
	Model                    string
	Confidence               int
	Valid                    analytics.Window
	HistoryPoints            int
	DataWindow               analytics.Window
	// Ref names the model for the accuracy information (its horizon is how far ahead the valid
	// period ends, as the accuracy monitor buckets it).
	Ref analytics.ModelRef
}

// MaxHorizon is how far ahead predictions reach (beyond a model's own horizon, the baseline's).
func (p *Predictor) MaxHorizon() time.Duration { return p.o.MaxHorizon }

// Predict forecasts the bins of req.Window. The valid period is the window shortened to the
// horizon (TS 23.288 clause 6.1.3 NOTE 11: a subset of the target period).
func (p *Predictor) Predict(ctx context.Context, req Request) (Outcome, error) {
	now := p.o.Clock.Now().UTC().Truncate(time.Second)
	model := Model(p.o.Baseline)
	if p.o.Models != nil {
		if m := p.o.Models.Model(req.Key); m != nil {
			model = m
		}
	}
	valid := req.Window
	if valid.Start.Before(now) {
		valid.Start = now
	}
	if limit := now.Add(p.o.MaxHorizon); valid.End.After(limit) {
		valid.End = limit
	}
	if valid.Start.After(valid.End) {
		return Outcome{}, ErrHorizon
	}
	// A model answers only within the horizon its artefact was validated for (maxHorizonSeconds:
	// the MTLF backtested it there against the seasonal-naive baseline). A period ending beyond
	// it is predicted by the baseline as a whole, so the answer keeps the predictor's horizon
	// (instead of being cut to the model's) and names the model that actually made it.
	if hm, ok := model.(interface{ MaxHorizon() time.Duration }); ok && valid.End.After(now.Add(hm.MaxHorizon())) {
		model = p.o.Baseline
	}
	at := bins(valid, p.o.Step)
	ctx, cancel := context.WithTimeout(ctx, p.o.Timeout)
	defer cancel()
	from := now.Add(-p.o.Lookback)
	points, err := p.cache.rangeOf(ctx, p.o.History, req.Series, req.Subject, from.Truncate(p.o.Step), now, p.o.Step)
	if err != nil {
		return Outcome{}, err
	}
	hist := FromPoints(points, req.Value, from, now, p.o.Step)
	f, err := forecastFilled(model, p.o.Baseline, hist, at)
	usedModel := model != Model(p.o.Baseline) && err == nil
	if err != nil && model != Model(p.o.Baseline) {
		f, err = p.o.Baseline.Forecast(hist, at) // a model that cannot run falls back to the baseline
	}
	if err != nil {
		return Outcome{}, err
	}
	var base *BaseRecord
	if usedModel {
		if bf, berr := p.o.Baseline.Forecast(hist, at); berr == nil {
			base = baseRecord(summarise(bf))
		}
	}
	out := summarise(f)
	out.Valid = valid
	out.DataWindow = knownWindow(hist)
	out.HistoryPoints = hist.Known()
	out.Ref = analytics.ModelRef{Key: req.Key, Model: out.Model, Horizon: valid.End.Sub(now)}
	if p.o.Confidence != nil {
		if c, ok := p.o.Confidence.Confidence(req.Key, out.Model, valid.End.Sub(now)); ok {
			out.Confidence = c
		}
	}
	if p.o.Log != nil {
		p.o.Log.Record(Record{
			Key: req.Key, Series: req.Series, Value: req.Value, Subject: req.Subject, Made: now, Valid: valid,
			Mean: out.Mean, Lo: out.Lo, Hi: out.Hi, AvgLo: out.AvgLo, AvgHi: out.AvgHi, HasInterval: out.HasInterval,
			Model: out.Model, Confidence: out.Confidence, Base: base, Resolution: req.Resolution,
		})
		if !usedModel {
			p.recordShadow(req, hist, at, now, valid, out)
		}
	}
	return out, nil
}

func baseRecord(o Outcome) *BaseRecord {
	return &BaseRecord{Model: o.Model, Mean: o.Mean, AvgLo: o.AvgLo, AvgHi: o.AvgHi, HasInterval: o.HasInterval}
}

// recordShadow records the prediction of the key's shadow model (if any, within its horizon)
// for the same bins, paired with the served baseline outcome; nothing of it is served.
func (p *Predictor) recordShadow(req Request, hist Series, at []time.Time, now time.Time, valid analytics.Window, served Outcome) {
	src, ok := p.o.Models.(ShadowModels)
	if !ok || p.o.Models == nil {
		return
	}
	sm := src.Shadow(req.Key)
	if sm == nil {
		return
	}
	if hm, ok := sm.(interface{ MaxHorizon() time.Duration }); ok && valid.End.After(now.Add(hm.MaxHorizon())) {
		return
	}
	sf, err := forecastFilled(sm, p.o.Baseline, hist, at)
	if err != nil {
		return
	}
	so := summarise(sf)
	p.o.Log.Record(Record{
		Key: req.Key, Series: req.Series, Value: req.Value, Subject: req.Subject, Made: now, Valid: valid,
		Mean: so.Mean, Lo: so.Lo, Hi: so.Hi, AvgLo: so.AvgLo, AvgHi: so.AvgHi, HasInterval: so.HasInterval,
		Model: so.Model, Shadow: true, Base: baseRecord(served), Resolution: req.Resolution,
	})
}

// forecastFilled is model's forecast; the bins a PartialModel cannot predict (a bounded few) are
// the baseline's, as the whole forecast would be if the model refused it. The interval is kept only
// if the baseline has one too.
func forecastFilled(model, baseline Model, hist Series, at []time.Time) (Forecast, error) {
	pm, ok := model.(PartialModel)
	if !ok {
		return model.Forecast(hist, at)
	}
	f, known, err := pm.ForecastPartial(hist, at)
	if err != nil {
		return Forecast{}, err
	}
	var idx []int
	var missing []time.Time
	for i, k := range known {
		if !k {
			idx = append(idx, i)
			missing = append(missing, at[i])
		}
	}
	if len(idx) == 0 {
		return f, nil
	}
	b, err := baseline.Forecast(hist, missing)
	if err != nil {
		return Forecast{}, fmt.Errorf("model %s: the baseline cannot fill %d bins: %w", f.Model, len(idx), err)
	}
	for j, i := range idx {
		f.Mean[i], f.Lo[i], f.Hi[i] = b.Mean[j], b.Lo[j], b.Hi[j]
	}
	f.HasInterval = f.HasInterval && b.HasInterval
	f.Filled = len(idx)
	return f, nil
}

// bins are the starts of the bins that overlap w (one bin for an instant).
func bins(w analytics.Window, step time.Duration) []time.Time {
	var out []time.Time
	for t := w.Start.Truncate(step); !t.After(w.End); t = t.Add(step) {
		if t.Add(step).After(w.Start) {
			out = append(out, t)
		}
		if len(out) > 100_000 {
			break
		}
	}
	if len(out) == 0 {
		out = append(out, w.Start.Truncate(step))
	}
	return out
}

func summarise(f Forecast) Outcome {
	o := Outcome{
		Model: f.Model, Steps: len(f.Mean), Min: math.Inf(1), Max: math.Inf(-1), Lo: math.Inf(1), Hi: math.Inf(-1),
		HasInterval: f.HasInterval,
	}
	sum, lo, hi := 0.0, 0.0, 0.0
	for i, v := range f.Mean {
		sum += v
		lo += f.Lo[i]
		hi += f.Hi[i]
		o.Min, o.Max = math.Min(o.Min, v), math.Max(o.Max, v)
		o.Lo, o.Hi = math.Min(o.Lo, f.Lo[i]), math.Max(o.Hi, f.Hi[i])
	}
	n := float64(len(f.Mean))
	o.Mean, o.AvgLo, o.AvgHi = sum/n, lo/n, hi/n
	for _, v := range f.Mean {
		o.Variance += (v - o.Mean) * (v - o.Mean)
	}
	o.Variance /= float64(len(f.Mean))
	// A flat forecast differs from its mean by rounding only: report 0, not 1e-29.
	if o.Variance <= 1e-12*math.Max(1, o.Mean*o.Mean) {
		o.Variance = 0
	}
	return o
}

func knownWindow(s Series) analytics.Window {
	var w analytics.Window
	for i, v := range s.Values {
		if math.IsNaN(v) {
			continue
		}
		t := s.Start.Add(time.Duration(i) * s.Step)
		if w.Start.IsZero() {
			w.Start = t
		}
		w.End = t.Add(s.Step)
	}
	return w
}
