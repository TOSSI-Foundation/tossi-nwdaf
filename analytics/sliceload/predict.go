// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

// SLICE_LOAD_LEVEL predictions (TS 23.288 V18.13.0 clause 6.3.3A, Table 6.3.3A-4 "Network Slice
// load predictions": the Load Level of the S-NSSAI), with the model of the same series as
// NSI_LOAD_LEVEL.
//
// Why the NSI_LOAD_LEVEL session model is the right one: both analytics read the one slice
// collector and its configured capacity, and both report round(100 × mean active PDU sessions ÷
// capacity), at most 100 (Compute, NsiEngine.Compute). The history series the model is trained on
// (slice_sessions, value sessions_mean) is the one-minute mean of the same collector samples
// (series.Aggregator.sliceSessions). The prediction therefore applies the statistics' formula to
// the forecast mean of the same quantity; the model key is NsiModelKey(slice, "sessions_mean"),
// shared with NSI_LOAD_LEVEL, so the accuracy monitor pools the judgements of one model of one
// series (a prediction made for both events over the same bins is judged once).
//
// Output: SliceLoadLevelInformation has loadLevelInformation and snssais only (TS 29.520 V18.15.0
// Table 5.1.6.2.6-1): no confidence and no time period are added; the validity of a prediction is
// the notification's start and expiry (Nnwdaf_EventsSubscription) or the AnalyticsData's
// (Nnwdaf_AnalyticsInfo). A threshold subscription compares the predicted level (Crossed).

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

// WithPredictor enables SLICE_LOAD_LEVEL predictions.
func (e *Engine) WithPredictor(p *forecast.Predictor) *Engine {
	e.predictor = p
	return e
}

// Predicts implements analytics.Predictor.
func (e *Engine) Predicts() bool { return e.predictor != nil }

// Horizon implements analytics.Horizoned.
func (e *Engine) Horizon() time.Duration {
	if e.predictor == nil {
		return 0
	}
	return e.predictor.MaxHorizon()
}

// Predict implements analytics.Predictor: one SliceLoadLevelInformation per configured slice
// matching the filters whose session history allows a prediction for q.Window. A slice without
// history, or a window beyond the horizon, is left out; none at all: ErrUnavailable.
func (e *Engine) Predict(q analytics.Query) (analytics.Result, error) {
	if e.predictor == nil {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	sl := e.src.Slices()
	sort.Slice(sl, func(i, j int) bool { return Key(sl[i].Snssai) < Key(sl[j].Snssai) })
	var res analytics.Result
	for _, s := range sl {
		if q.MaxObjects > 0 && len(res.Slices) >= q.MaxObjects {
			break // not predicted at all: nothing recorded, judged or counted for it
		}
		if !matches(s.Snssai, q) || s.Capacity <= 0 {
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
		res.Slices = append(res.Slices, gen.SliceLoadLevelInformation{LoadLevelInformation: level, Snssais: []gen.Snssai{s.Snssai}})
		res.Models = append(res.Models, sess.Ref)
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
			Note: "prediction by " + sess.Model + " from the one-minute history of the slice (the NSI_LOAD_LEVEL session model)",
		})
	}
	if len(res.Slices) == 0 {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(res.Slices) > q.MaxObjects {
		res.Slices = res.Slices[:q.MaxObjects]
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}
