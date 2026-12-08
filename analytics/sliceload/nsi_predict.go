// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

// NSI_LOAD_LEVEL: the NUM_OF_UE_REG subset and predictions (TS 23.288 V18.13.0 Tables 6.3.3A-3
// and 6.3.3A-4). SLICE_LOAD_LEVEL predicts with the same session model (predict.go).
//
// numOfUes (statistics): the number of UEs registered on the slice as the AMFs report it
// (UES_IN_AREA_REPORT, analytics/uecount), weighted by time over the part of the period where a
// count is known: number = mean, variance = time-weighted population variance.
//
// Predictions, per selected configured slice with history:
//   - loadLevelInformation: round(100 × forecast mean active PDU sessions ÷ capacity), at most 100;
//   - numOfPduSess / numOfUes (subsets): the mean and the variance of the forecast one-minute
//     values over the valid period;
//   - exceedLoadLevelThrInd (threshold subscriptions): whether the forecast level reaches it;
//   - timePeriod and confidence: only when the consumer negotiated NsiLoadExt (TS 29.520 gives
//     both that applicability); confidence 0 until the accuracy monitor has validated enough.

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// UESample is the number of UEs registered on a slice from At on.
type UESample struct {
	At  time.Time
	UEs int
}

// UESource is the UEs-per-slice input (uecount.Counter, adapted by the service: uecount imports
// this package): the counts in effect over [from, to], oldest first.
type UESource interface {
	UESamples(slice gen.Snssai, from, to time.Time) []UESample
}

// WithUEs enables the NUM_OF_UE_REG subset.
func (e *NsiEngine) WithUEs(src UESource) *NsiEngine {
	e.ues = src
	return e
}

// WithPredictor enables predictions.
func (e *NsiEngine) WithPredictor(p *forecast.Predictor) *NsiEngine {
	e.predictor = p
	return e
}

// NsiModelKey is the model registry key of a slice series ("NSI_LOAD_LEVEL/1-010203/sessions_mean").
func NsiModelKey(slice gen.Snssai, value string) string {
	return string(gen.NwdafEventNSILOADLEVEL) + "/" + Key(slice) + "/" + value
}

// Predicts implements analytics.Predictor.
func (e *NsiEngine) Predicts() bool { return e.predictor != nil }

// ueStats returns the time-weighted mean and variance of the UE count of slice over w.
func ueStats(src UESource, slice gen.Snssai, w analytics.Window) (mean, variance float64, n int, ok bool) {
	samples := src.UESamples(slice, w.Start, w.End)
	var weights, values []float64
	for i, x := range samples {
		from := x.At
		if from.Before(w.Start) {
			from = w.Start
		}
		to := w.End
		if i+1 < len(samples) && samples[i+1].At.Before(w.End) {
			to = samples[i+1].At
		}
		if !to.After(from) {
			continue
		}
		weights = append(weights, to.Sub(from).Seconds())
		values = append(values, float64(x.UEs))
	}
	total := 0.0
	for i, wt := range weights {
		total += wt
		mean += wt * values[i]
	}
	if total == 0 {
		return 0, 0, 0, false
	}
	mean /= total
	for i, wt := range weights {
		variance += wt * (values[i] - mean) * (values[i] - mean)
	}
	return mean, variance / total, len(values), true
}

// Predict implements analytics.Predictor.
func (e *NsiEngine) Predict(q analytics.Query) (analytics.Result, error) {
	if e.predictor == nil {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	pduSess := slices.Contains(q.Subsets, gen.AnalyticsSubsetNUMOFPDUSESSESTBL)
	ues := slices.Contains(q.Subsets, gen.AnalyticsSubsetNUMOFUEREG)
	exceed := slices.Contains(q.Subsets, gen.AnalyticsSubsetEXCEEDLOADLEVELTHRIND) && q.LevelThreshold != nil
	ext := q.Features.Has(analytics.FeatureNsiLoadExt)
	var res analytics.Result
	sl := e.src.Slices()
	sort.Slice(sl, func(i, j int) bool { return Key(sl[i].Snssai) < Key(sl[j].Snssai) })
	for _, s := range sl {
		if q.MaxObjects > 0 && len(res.Nsi) >= q.MaxObjects {
			break // not predicted at all: nothing recorded, judged or counted for it
		}
		if !matches(s.Snssai, q) {
			continue
		}
		sess, err := e.predictor.Predict(context.Background(), forecast.Request{
			Resolution: 1,
			Key:        NsiModelKey(s.Snssai, "sessions_mean"), Series: store.SeriesSliceSessions,
			Subject: map[string]string{store.SubjectSnssai: Key(s.Snssai)}, Value: "sessions_mean", Window: q.Window,
		})
		if err != nil {
			if errors.Is(err, forecast.ErrNoHistory) || errors.Is(err, forecast.ErrHorizon) {
				continue
			}
			return analytics.Result{}, err
		}
		level := int(math.Round(math.Min(100, math.Max(0, 100*sess.Mean/float64(s.Capacity)))))
		info := gen.NsiLoadLevelInfo{Snssai: s.Snssai, LoadLevelInformation: level}
		conf := sess.Confidence
		res.Models = append(res.Models, sess.Ref)
		if pduSess {
			info.NumOfPduSess = &gen.NumberAverage{Number: float32(math.Max(0, sess.Mean)), Variance: float32(sess.Variance)}
		}
		if ues {
			u, err := e.predictor.Predict(context.Background(), forecast.Request{
				Resolution: 1,
				Key:        NsiModelKey(s.Snssai, "ues_mean"), Series: store.SeriesSliceUEs,
				Subject: map[string]string{store.SubjectSnssai: Key(s.Snssai)}, Value: "ues_mean", Window: q.Window,
			})
			if err == nil {
				info.NumOfUes = &gen.NumberAverage{Number: float32(math.Max(0, u.Mean)), Variance: float32(u.Variance)}
				conf = min(conf, u.Confidence)
				res.Models = append(res.Models, u.Ref)
			}
		}
		if exceed {
			reached := level >= *q.LevelThreshold
			info.ExceedLoadLevelThrInd = &reached
		}
		if ext {
			info.TimePeriod = &gen.TimeWindow{StartTime: sess.Valid.Start.UTC(), StopTime: sess.Valid.End.UTC()}
			c := conf
			info.Confidence = &c
		}
		res.Nsi = append(res.Nsi, info)
		res.Valid = sess.Valid
		res.Samples += sess.HistoryPoints
		if !sess.DataWindow.Start.IsZero() {
			if res.DataWindow.Start.IsZero() || sess.DataWindow.Start.Before(res.DataWindow.Start) {
				res.DataWindow.Start = sess.DataWindow.Start
			}
			if sess.DataWindow.End.After(res.DataWindow.End) {
				res.DataWindow.End = sess.DataWindow.End
			}
		}
		res.Provenance = append(res.Provenance, analytics.Provenance{
			Subject: Key(s.Snssai), Input: InputSessions, Collector: "history/" + store.SeriesSliceSessions,
			Basis: observation.Basis3GPP, Samples: sess.HistoryPoints, From: sess.DataWindow.Start, To: sess.DataWindow.End,
			Note: "prediction by " + sess.Model + " from the one-minute history of the slice",
		})
	}
	if len(res.Nsi) == 0 {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(res.Nsi) > q.MaxObjects {
		res.Nsi = res.Nsi[:q.MaxObjects]
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// Horizon implements analytics.Horizoned.
func (e *NsiEngine) Horizon() time.Duration {
	if e.predictor == nil {
		return 0
	}
	return e.predictor.MaxHorizon()
}
