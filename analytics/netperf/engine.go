// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package netperf is the NETWORK_PERFORMANCE analytics (TS 23.288 V18.13.0 clause 6.6), for the
// types this NWDAF has input for: NUM_OF_UE, the number of UEs in an area of interest, from the
// AMFs (Table 6.6.2-2; Namf_EventExposure UES_IN_AREA_REPORT for a tracking area list,
// analytics/uecount), and, with the RAN PM of the OAM collector (Table 6.6.2-1; ran.go),
// GNB_ACTIVE_RATIO and HO_SUCC_RATIO. The other types are refused.
//
// The area of interest is a list of TAIs (networkArea.tais); cells and RAN nodes are refused.
// One NetworkPerfInfo is given per requested TA with UE counts in the period: networkArea that
// TA (an area subset, Table 6.6.3-1), nwPerfType NUM_OF_UE, absoluteNum the average number of
// UEs observed in it (time-weighted over the part of the period where a count is known, rounded).
// A TA is known only when it is configured (dataCollection.amf.events with tai). Predictions
// (Table 6.6.3-2) add confidence, which TS 29.520 makes mandatory for a prediction. anaPeriod
// belongs to the NetworkPerformanceExt_eNA feature, which this NWDAF does not support, and is
// never given. Counts only: no UE identity is involved.
package netperf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Source is the UEs-per-tracking-area input (uecount.Counter), by TAI key (uecount.TAIKey).
type Source interface {
	TASamples(key string, from, to time.Time) []uecount.Sample
}

// Engine implements analytics.Engine, analytics.Checker and analytics.Predictor.
type Engine struct {
	src       Source
	known     map[string]bool // the configured TAI keys
	predictor *forecast.Predictor
	ran       store.History // the ran_cell history; nil without the RAN PM (ran.go)
	ranNodes  []RANNode
	now       func() time.Time
}

// New returns the engine for the configured tracking areas.
func New(src Source, tais []gen.Tai) *Engine {
	e := &Engine{src: src, known: map[string]bool{}, now: time.Now}
	for _, t := range tais {
		e.known[uecount.TAIKey(t)] = true
	}
	return e
}

// WithPredictor enables predictions.
func (e *Engine) WithPredictor(p *forecast.Predictor) *Engine {
	e.predictor = p
	return e
}

// ModelKey is the model registry key of a tracking area series ("NETWORK_PERFORMANCE/001-01-000001/ues_mean").
func ModelKey(taiKey, value string) string {
	return string(gen.NwdafEventNETWORKPERFORMANCE) + "/" + taiKey + "/" + value
}

// The attributes of the requests, by JSON name.
const (
	attrNetworkArea = "networkArea"
	attrNwPerfTypes = "nwPerfTypes"
	attrNwPerfRequs = "nwPerfRequs"
	attrTgtUe       = "tgtUe"
)

// Event implements analytics.Engine.
func (e *Engine) Event() gen.NwdafEvent { return gen.NwdafEventNETWORKPERFORMANCE }

// EventID implements analytics.Engine.
func (e *Engine) EventID() gen.EventId { return gen.EventIdNETWORKPERFORMANCE }

// Filters implements analytics.Engine (EventSubscription attributes).
func (e *Engine) Filters() []string { return []string{attrNetworkArea, attrNwPerfRequs, attrTgtUe} }

// MandatoryIEs implements analytics.MandatoryIEs (TS 29.520 V18.15.0 clause 4.2.2.2.2,
// NETWORK_PERFORMANCE: "tgtUe" and "nwPerfRequs"; "networkArea", "mandatory if "anyUe" attribute is
// set to true", and anyUe is the only target served).
func (e *Engine) MandatoryIEs(bool) []string {
	return []string{attrTgtUe, attrNwPerfRequs, attrNetworkArea}
}

// EventFilters implements analytics.Engine (AnalyticsInfo EventFilter attributes).
func (e *Engine) EventFilters() []string { return []string{attrNetworkArea, attrNwPerfTypes} }

// Predicts implements analytics.Predictor.
func (e *Engine) Predicts() bool { return e.predictor != nil }

var (
	mcc = regexp.MustCompile(`^[0-9]{3}$`)
	mnc = regexp.MustCompile(`^[0-9]{2,3}$`)
	tac = regexp.MustCompile(`^([A-Fa-f0-9]{4}|[A-Fa-f0-9]{6})$`)
)

// checkArea: networkArea is a non-empty list of TAIs only (no NID: SNPNs are not served).
func checkArea(raw json.RawMessage) []gen.InvalidParam {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		return []gen.InvalidParam{problem.Param(attrNetworkArea, "not a NetworkAreaInfo")}
	}
	var bad []gen.InvalidParam
	for k := range keys {
		if k != "tais" {
			bad = append(bad, problem.Param(attrNetworkArea+"/"+k, "only an area of tracking areas (tais) is served: "+
				"cell and RAN node areas need the RAN OAM"))
		}
	}
	var area gen.NpcfBDTPolicyControlNetworkAreaInfo
	if err := json.Unmarshal(raw, &area); err != nil {
		return append(bad, problem.Param(attrNetworkArea, "not a NetworkAreaInfo"))
	}
	if area.Tais == nil || len(*area.Tais) == 0 {
		return append(bad, problem.Param(attrNetworkArea+"/tais", "at least one TAI is required"))
	}
	for i, t := range *area.Tais {
		at := fmt.Sprintf("%s/tais/%d", attrNetworkArea, i)
		switch {
		case !mcc.MatchString(t.PlmnId.Mcc) || !mnc.MatchString(t.PlmnId.Mnc) || !tac.MatchString(t.Tac):
			bad = append(bad, problem.Param(at, "not a TAI"))
		case t.Nid != nil:
			bad = append(bad, problem.Param(at+"/nid", "SNPN tracking areas are not served"))
		}
	}
	return bad
}

func (e *Engine) checkType(t gen.NetworkPerfType, at string) []gen.InvalidParam {
	if e.supports(t) {
		return nil
	}
	provided := "NUM_OF_UE"
	if e.ran != nil && len(e.ranNodes) > 0 {
		provided += ", GNB_ACTIVE_RATIO, HO_SUCC_RATIO"
	}
	return []gen.InvalidParam{problem.Param(at, string(t)+" is not provided: only "+provided+
		" (resource usage and session success need RAN PM inputs the RAN does not report)")}
}

// MissingSelector implements analytics.SelectorChecker: the event-filter of NETWORK_PERFORMANCE
// "shall provide: a) the network performance types via "nwPerfTypes"", and networkArea is
// "mandatory if "anyUe" attribute is set to true" (TS 29.520 V18.15.0 clause 4.3.2.2.2); anyUe is
// the only target this NWDAF serves.
func (e *Engine) MissingSelector(attrs map[string]json.RawMessage) []gen.InvalidParam {
	var missing []gen.InvalidParam
	if _, ok := attrs[attrNwPerfTypes]; !ok {
		missing = append(missing, problem.Param(attrNwPerfTypes, "required for NETWORK_PERFORMANCE: the network performance types"))
	}
	if _, ok := attrs[attrNetworkArea]; !ok {
		missing = append(missing, problem.Param(attrNetworkArea, "required for NETWORK_PERFORMANCE with anyUe: the area of interest"))
	}
	return missing
}

// CheckEventFilter implements analytics.Checker for an AnalyticsInfo event-filter: the values of
// networkArea and nwPerfTypes (their presence is MissingSelector's).
func (e *Engine) CheckEventFilter(attrs map[string]json.RawMessage) []gen.InvalidParam {
	var bad []gen.InvalidParam
	if area, ok := attrs[attrNetworkArea]; ok {
		bad = checkArea(area)
	}
	if raw, ok := attrs[attrNwPerfTypes]; ok {
		var types []gen.NetworkPerfType
		if err := json.Unmarshal(raw, &types); err != nil {
			return append(bad, problem.Param(attrNwPerfTypes, "not a list of NetworkPerfType"))
		}
		for i, t := range types {
			bad = append(bad, e.checkType(t, fmt.Sprintf("%s/%d", attrNwPerfTypes, i))...)
		}
	}
	return bad
}

// CheckSubscription implements analytics.Checker for an EventSubscription: tgtUe (anyUe only),
// networkArea and nwPerfRequs are required (TS 29.520 clause 5.1.6.2.2: tgtUe and nwPerfRequs
// always, networkArea for an any-UE target); each requirement
// is NUM_OF_UE, without a threshold (threshold-based reporting is not supported) and without
// orderCriterion (NetworkPerformanceExt_eNA).
func (e *Engine) CheckSubscription(attrs map[string]json.RawMessage, _ bool) (bad, missing []gen.InvalidParam) {
	if raw, ok := attrs[attrTgtUe]; ok {
		var tgt map[string]json.RawMessage
		if err := json.Unmarshal(raw, &tgt); err != nil || len(tgt) != 1 || string(tgt["anyUe"]) != "true" {
			bad = append(bad, problem.Param(attrTgtUe, "only anyUe=true is supported: UE-level analytics are not provided"))
		}
	} else {
		missing = append(missing, problem.Param(attrTgtUe, "required for NETWORK_PERFORMANCE (anyUe=true)"))
	}
	if area, ok := attrs[attrNetworkArea]; ok {
		bad = append(bad, checkArea(area)...)
	} else {
		missing = append(missing, problem.Param(attrNetworkArea, "required for NETWORK_PERFORMANCE: the area of interest"))
	}
	raw, ok := attrs[attrNwPerfRequs]
	if !ok {
		return bad, append(missing, problem.Param(attrNwPerfRequs, "required for NETWORK_PERFORMANCE"))
	}
	var reqs []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &reqs); err != nil || len(reqs) == 0 {
		return append(bad, problem.Param(attrNwPerfRequs, "a non-empty list of NetworkPerfRequirement")), missing
	}
	for i, r := range reqs {
		at := fmt.Sprintf("%s/%d", attrNwPerfRequs, i)
		var t gen.NetworkPerfType
		if err := json.Unmarshal(r["nwPerfType"], &t); err != nil {
			bad = append(bad, problem.Param(at+"/nwPerfType", "required"))
			continue
		}
		bad = append(bad, e.checkType(t, at+"/nwPerfType")...)
		for _, k := range []string{"relativeRatio", "absoluteNum", "orderCriterion", "rscUsgReq"} {
			if _, ok := r[k]; ok {
				bad = append(bad, problem.Param(at+"/"+k, "not supported by this NWDAF"))
			}
		}
	}
	return bad, missing
}

// areas returns the requested TAIs that are configured, once each, in request order.
func (e *Engine) areas(q analytics.Query) []gen.Tai {
	seen := map[string]bool{}
	var out []gen.Tai
	for _, t := range q.Tais {
		k := uecount.TAIKey(t)
		if e.known[k] && !seen[k] {
			seen[k] = true
			out = append(out, t)
		}
	}
	return out
}

func info(t gen.Tai, ues float64) gen.NetworkPerfInfo {
	n := int(math.Round(math.Max(0, ues)))
	tais := []gen.Tai{t}
	return gen.NetworkPerfInfo{
		NetworkArea: &gen.NpcfBDTPolicyControlNetworkAreaInfo{Tais: &tais},
		NwPerfType:  ptr(gen.NetworkPerfTypeNUMOFUE), AbsoluteNum: &n,
	}
}

func ptr[T any](v T) *T { return &v }

// Compute implements analytics.Engine: one entry per requested, configured TA with counts in
// q.Window. No configured TA with counts at all: ErrUnavailable.
func (e *Engine) Compute(q analytics.Query) (analytics.Result, error) {
	types := e.wanted(q)
	wantUEs, ranTypes := false, []gen.NetworkPerfType(nil)
	for _, t := range types {
		if t == gen.NetworkPerfTypeNUMOFUE {
			wantUEs = true
		} else {
			ranTypes = append(ranTypes, t)
		}
	}
	// ueData: some configured TA has UE counts in the period, so an empty answer for the requested
	// TAs means "no such data" (204), not "the input is unavailable" (500 UNAVAILABLE_DATA).
	ueData := false
	for k := range e.known {
		if !wantUEs || e.src == nil {
			break
		}
		if _, _, ok := stepMean(e.src.TASamples(k, q.Window.Start, q.Window.End), q.Window); ok {
			ueData = true
			break
		}
	}
	var res analytics.Result
	now := e.now()
	for _, t := range e.areas(q) {
		for _, typ := range ranTypes {
			if err := e.computeRAN(&res, t, typ, q.Window, now); err != nil {
				return analytics.Result{}, err
			}
		}
		if !wantUEs || e.src == nil {
			continue
		}
		mean, n, ok := stepMean(e.src.TASamples(uecount.TAIKey(t), q.Window.Start, q.Window.End), q.Window)
		if !ok {
			continue
		}
		res.NwPerf = append(res.NwPerf, info(t, mean))
		res.Samples += n
		res.Provenance = append(res.Provenance, analytics.Provenance{
			Subject: uecount.TAIKey(t), Input: "ta.ues.registered", Collector: "amf/namf-evts UES_IN_AREA_REPORT",
			Basis: observation.Basis3GPP, Samples: n, From: q.Window.Start, To: q.Window.End,
			Note: "time-weighted mean of the UEs registered in the TA, summed over the AMFs",
		})
	}
	if len(res.NwPerf) > 0 {
		res.DataWindow = q.Window
	} else if !ueData {
		// Neither UE counts nor RAN PM for the period (TS 29.520 4.3.2.2: past statistics without
		// the necessary data are rejected with 500 UNAVAILABLE_DATA).
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(res.NwPerf) > q.MaxObjects {
		res.NwPerf = res.NwPerf[:q.MaxObjects]
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// predictsUEs: only NUM_OF_UE is predicted. The RAN types (GNB_ACTIVE_RATIO, HO_SUCC_RATIO) are
// statistics only: a prediction request naming them alone is not answered (not with the UE count).
func predictsUEs(q analytics.Query) bool {
	if len(q.NwPerfTypes) == 0 {
		return true
	}
	for _, t := range q.NwPerfTypes {
		if t == gen.NetworkPerfTypeNUMOFUE {
			return true
		}
	}
	return false
}

// PredictsQuery implements analytics.QueryPredictor.
func (e *Engine) PredictsQuery(q analytics.Query) string {
	if predictsUEs(q) {
		return ""
	}
	return "predictions are provided for NUM_OF_UE only: GNB_ACTIVE_RATIO and HO_SUCC_RATIO are statistics"
}

// Predict implements analytics.Predictor: the forecast mean number of UEs per requested TA with
// history, and its confidence.
func (e *Engine) Predict(q analytics.Query) (analytics.Result, error) {
	if e.predictor == nil || !predictsUEs(q) {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	var res analytics.Result
	for _, t := range e.areas(q) {
		k := uecount.TAIKey(t)
		o, err := e.predictor.Predict(context.Background(), forecast.Request{
			Resolution: 1,
			Key:        ModelKey(k, "ues_mean"), Series: store.SeriesTAUEs,
			Subject: map[string]string{store.SubjectTAI: k}, Value: "ues_mean", Window: q.Window,
		})
		if err != nil {
			if errors.Is(err, forecast.ErrNoHistory) || errors.Is(err, forecast.ErrHorizon) {
				continue
			}
			return analytics.Result{}, err
		}
		in := info(t, o.Mean)
		res.Models = append(res.Models, o.Ref)
		c := o.Confidence
		in.Confidence = &c
		res.NwPerf = append(res.NwPerf, in)
		res.Valid = o.Valid
		res.Samples += o.HistoryPoints
		if !o.DataWindow.Start.IsZero() {
			if res.DataWindow.Start.IsZero() || o.DataWindow.Start.Before(res.DataWindow.Start) {
				res.DataWindow.Start = o.DataWindow.Start
			}
			if o.DataWindow.End.After(res.DataWindow.End) {
				res.DataWindow.End = o.DataWindow.End
			}
		}
		res.Provenance = append(res.Provenance, analytics.Provenance{
			Subject: k, Input: "ta.ues.registered", Collector: "history/" + store.SeriesTAUEs,
			Basis: observation.Basis3GPP, Samples: o.HistoryPoints, From: o.DataWindow.Start, To: o.DataWindow.End,
			Note: "prediction by " + o.Model + " from the one-minute history of the TA",
		})
	}
	if len(res.NwPerf) == 0 {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(res.NwPerf) > q.MaxObjects {
		res.NwPerf = res.NwPerf[:q.MaxObjects]
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// Crossed implements analytics.Engine: threshold-based reporting is not supported.
func (e *Engine) Crossed(analytics.Result, analytics.Threshold) []analytics.Crossing { return nil }

// stepMean is the time-weighted mean of a step function over the part of w where it is known,
// and the number of samples used.
func stepMean(samples []uecount.Sample, w analytics.Window) (float64, int, bool) {
	var weighted, known float64
	n := 0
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
		d := to.Sub(from).Seconds()
		weighted += float64(x.UEs) * d
		known += d
		n++
	}
	if known == 0 {
		return 0, 0, false
	}
	return weighted / known, n, true
}

// Horizon implements analytics.Horizoned.
func (e *Engine) Horizon() time.Duration {
	if e.predictor == nil {
		return 0
	}
	return e.predictor.MaxHorizon()
}
