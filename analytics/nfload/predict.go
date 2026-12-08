// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package nfload

// NF_LOAD predictions (TS 23.288 V18.13.0 Table 6.5.3-2; TS 29.520 NfLoadLevelInformation with
// confidence), for a future analytics target period:
//   - nfLoadLevelAverage: the mean of the forecast one-minute mean load over the valid period;
//   - nfLoadLevelpeak: the highest upper-interval value of the forecast one-minute peak load
//     (the forecast itself when the model has no interval);
//   - nfStatus: the status shares of the last StatusLookback, carried forward;
//   - confidence: the lower of the two forecasts' confidences (0 until the accuracy monitor has
//     validated enough predictions: TS 29.520 asks for 0 without sufficient data).
//
// The forecasts use the history of the NF type (all its instances), so that a restarted NF,
// which takes a new instance ID, keeps the history of its type. nfCpuUsage and nfMemoryUsage are
// not predicted.

import (
	"context"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// StatusLookback is the period of the status shares carried into a prediction.
const StatusLookback = 5 * time.Minute

// ModelKey is the model registry key of an NF type's load series ("NF_LOAD/AMF/load_mean").
func ModelKey(nfType, value string) string {
	return string(gen.NwdafEventNFLOAD) + "/" + nfType + "/" + value
}

// WithPredictor makes the engine a Predictor; now is the clock of the status lookback.
func (e *Engine) WithPredictor(p *forecast.Predictor, now func() time.Time) *Engine {
	e.predictor, e.now = p, now
	return e
}

// Predicts implements analytics.Predictor.
func (e *Engine) Predicts() bool { return e.predictor != nil }

// Predict implements analytics.Predictor.
func (e *Engine) Predict(q analytics.Query) (analytics.Result, error) {
	if e.predictor == nil {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	now := e.now()
	recent := analytics.Window{Start: now.Add(-StatusLookback), End: now}
	var res analytics.Result
	byType := map[string][2]*forecast.Outcome{}
	for _, inst := range e.nrf.Instances() {
		status := inWindow(e.nrf.StatusSamples(inst.ID), recent)
		if len(status) == 0 || !matches(inst, q) {
			continue
		}
		outs, ok := byType[inst.NFType]
		if !ok {
			outs = e.forecastType(inst.NFType, q.Window)
			byType[inst.NFType] = outs
		}
		mean, peak := outs[0], outs[1]
		if mean == nil {
			continue
		}
		if !ok {
			res.Models = append(res.Models, mean.Ref)
			if peak != nil {
				res.Models = append(res.Models, peak.Ref)
			}
		}
		t := gen.NFType(inst.NFType)
		id := inst.ID
		info := gen.NfLoadLevelInformation{NfType: &t, NfInstanceId: &id, NfStatus: statusShares(status)}
		avg := loadPercent(mean.Mean)
		info.NfLoadLevelAverage = &avg
		conf := mean.Confidence
		if peak != nil {
			hi := peak.Max
			if peak.Hi > hi {
				hi = peak.Hi
			}
			p := loadPercent(math.Max(hi, mean.Max))
			info.NfLoadLevelpeak = &p
			conf = min(conf, peak.Confidence)
		}
		c := conf
		info.Confidence = &c
		res.NfLoad = append(res.NfLoad, info)
		res.Valid = mean.Valid
		res.Samples += mean.HistoryPoints
		widen(&res.DataWindow, mean.DataWindow)
		res.Provenance = append(res.Provenance, analytics.Provenance{
			Subject: id, Input: string(observation.NFLoad), Collector: "history/" + store.SeriesNFLoad,
			Basis: observation.Basis3GPP, Samples: mean.HistoryPoints, From: mean.DataWindow.Start, To: mean.DataWindow.End,
			Note: "prediction by " + mean.Model + " from the one-minute history of the NF type " + inst.NFType,
		})
	}
	if len(res.NfLoad) == 0 {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	sort.Slice(res.NfLoad, func(i, j int) bool {
		a, b := res.NfLoad[i], res.NfLoad[j]
		if *a.NfType != *b.NfType {
			return *a.NfType < *b.NfType
		}
		return *a.NfInstanceId < *b.NfInstanceId
	})
	if q.MaxObjects > 0 && len(res.NfLoad) > q.MaxObjects {
		res.NfLoad = res.NfLoad[:q.MaxObjects]
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// forecastType forecasts the mean and the peak load of an NF type; nil when it has no history.
func (e *Engine) forecastType(nfType string, w analytics.Window) [2]*forecast.Outcome {
	var out [2]*forecast.Outcome
	for i, value := range []string{"load_mean", "load_max"} {
		o, err := e.predictor.Predict(context.Background(), forecast.Request{
			Resolution: 1,
			Key:        ModelKey(nfType, value), Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: nfType},
			Value: value, Window: w,
		})
		if err != nil {
			if !errors.Is(err, forecast.ErrNoHistory) && !errors.Is(err, forecast.ErrHorizon) {
				return [2]*forecast.Outcome{}
			}
			continue
		}
		out[i] = &o
	}
	return out
}

func widen(w *analytics.Window, x analytics.Window) {
	if x.Start.IsZero() {
		return
	}
	if w.Start.IsZero() || x.Start.Before(w.Start) {
		w.Start = x.Start
	}
	if x.End.After(w.End) {
		w.End = x.End
	}
}

// Horizon implements analytics.Horizoned.
func (e *Engine) Horizon() time.Duration {
	if e.predictor == nil {
		return 0
	}
	return e.predictor.MaxHorizon()
}

// loadPercent rounds a predicted load to the integer percent the wire carries, bounded to 0..100
// (TS 29.520 nfLoadLevelAverage / nfLoadLevelpeak, "Minimum = 0. Maximum = 100"; the NRF
// profile load is 0..100, TS 29.510). A model's interval can reach beyond the range the
// measured load can take; that excess is not a load.
func loadPercent(v float64) int {
	return int(math.Round(math.Min(100, math.Max(0, v))))
}
