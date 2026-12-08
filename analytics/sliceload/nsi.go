// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

// NSI_LOAD_LEVEL (TS 29.520 NsiLoadLevelInfo), from the slice collector's samples, the same input
// as SLICE_LOAD_LEVEL.
//
// Request:
//   - the slice: nsiIdInfos (each with its snssai) or anySlice true (TS 29.520 EventSubscription
//     and EventFilter NOTE 1). snssais and snssaia are not applicable to NsiLoad and are refused,
//     as are nsiIds: network slice instances are not supported;
//   - listOfAnaSubsets: NUM_OF_PDU_SESS_ESTBL, NUM_OF_UE_REG (with the AMF UE counts), and
//     in a THRESHOLD subscription EXCEED_LOAD_LEVEL_THR_IND; every other subset (RES_USAGE, the
//     resource thresholds) is refused;
//   - nsiLevelThrds (THRESHOLD subscriptions only): exactly one value, for every selected slice.
//
// Result, one NsiLoadLevelInfo per selected slice with samples in the window:
//   - snssai, and loadLevelInformation, the SLICE_LOAD_LEVEL value of the same window;
//   - numOfPduSess when NUM_OF_PDU_SESS_ESTBL is asked for: number = mean active PDU sessions of
//     the samples, variance = their population variance (Σ(x−mean)² ÷ n);
//   - exceedLoadLevelThrInd when EXCEED_LOAD_LEVEL_THR_IND is asked for: whether
//     loadLevelInformation reached the threshold.
//
// Not provided: nsiId, resUsage, networkArea, the threshold-crossing series. Predictions,
// numOfUes, and timePeriod and confidence (NsiLoadExt) are in nsi_predict.go.

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Attribute names of the NSI_LOAD_LEVEL requests.
const (
	attrNsiIdInfos    = "nsiIdInfos"
	attrAnySlice      = "anySlice"
	attrNsiLevelThrds = "nsiLevelThrds"
	attrSubsets       = "listOfAnaSubsets"
)

// NsiEngine computes NSI_LOAD_LEVEL (both APIs use the same name).
type NsiEngine struct {
	src       Source
	ues       UESource            // nil: NUM_OF_UE_REG refused (nsi_predict.go)
	predictor *forecast.Predictor // nil: statistics only
}

// NewNsiEngine returns the engine over src.
func NewNsiEngine(src Source) *NsiEngine { return &NsiEngine{src: src} }

func (e *NsiEngine) Event() gen.NwdafEvent { return gen.NwdafEventNSILOADLEVEL }
func (e *NsiEngine) EventID() gen.EventId  { return gen.EventIdNSILOADLEVEL }

// Filters: the EventSubscription attributes of a subscription.
func (e *NsiEngine) Filters() []string {
	return []string{attrNsiIdInfos, attrAnySlice, attrNsiLevelThrds, attrSubsets}
}

// MandatoryIEs implements analytics.MandatoryIEs (TS 29.520 V18.15.0 clause 4.2.2.2.2,
// NSI_LOAD_LEVEL: "nsiIdInfos" or "anySlice"; "nsiLevelThrds" for a threshold-based event).
func (e *NsiEngine) MandatoryIEs(periodic bool) []string {
	if periodic {
		return []string{attrNsiIdInfos, attrAnySlice}
	}
	return []string{attrNsiIdInfos, attrAnySlice, attrNsiLevelThrds}
}

// EventFilters: the EventFilter attributes of an AnalyticsInfo event-filter (EventFilter has no
// nsiLevelThrds).
func (e *NsiEngine) EventFilters() []string {
	return []string{attrNsiIdInfos, attrAnySlice, attrSubsets}
}

// nsiRequest is what the value checks read of a request.
type nsiRequest struct {
	NsiIdInfos []struct {
		Snssai *gen.Snssai      `json:"snssai"`
		NsiIds *json.RawMessage `json:"nsiIds"`
	} `json:"nsiIdInfos"`
	AnySlice *bool                 `json:"anySlice"`
	Subsets  []gen.AnalyticsSubset `json:"listOfAnaSubsets"`
}

// decodeNsi reads the attributes; one that does not decode is refused (the request was decoded
// into its generated type before, so this does not happen for a request that got here).
func decodeNsi(attrs map[string]json.RawMessage) (nsiRequest, []gen.InvalidParam) {
	var r nsiRequest
	var bad []gen.InvalidParam
	for name, into := range map[string]any{attrNsiIdInfos: &r.NsiIdInfos, attrAnySlice: &r.AnySlice, attrSubsets: &r.Subsets} {
		if v, ok := attrs[name]; ok {
			if err := json.Unmarshal(v, into); err != nil {
				bad = append(bad, problem.Param(name, "not the JSON type of the attribute"))
			}
		}
	}
	return r, bad
}

// checkSlices: nsiIdInfos entries need snssai and have no nsiIds; one of nsiIdInfos and
// anySlice=true identifies the slices.
func (r nsiRequest) checkSlices() (bad []gen.InvalidParam, identified bool) {
	for i, n := range r.NsiIdInfos {
		if n.Snssai == nil {
			bad = append(bad, problem.Param(fmt.Sprintf("%s/%d/snssai", attrNsiIdInfos, i), "the S-NSSAI is required"))
		}
		if n.NsiIds != nil {
			bad = append(bad, problem.Param(fmt.Sprintf("%s/%d/nsiIds", attrNsiIdInfos, i),
				"network slice instances are not supported: name the slice by its S-NSSAI only"))
		}
	}
	return bad, len(r.NsiIdInfos) > 0 || (r.AnySlice != nil && *r.AnySlice)
}

// checkSubsets refuses every subset but NUM_OF_PDU_SESS_ESTBL, NUM_OF_UE_REG (with a UE count
// source) and, where a threshold can be given, EXCEED_LOAD_LEVEL_THR_IND.
func (r nsiRequest) checkSubsets(threshold, ues bool) []gen.InvalidParam {
	var bad []gen.InvalidParam
	for i, s := range r.Subsets {
		at := fmt.Sprintf("%s/%d", attrSubsets, i)
		switch {
		case s == gen.AnalyticsSubsetNUMOFPDUSESSESTBL:
		case s == gen.AnalyticsSubsetNUMOFUEREG && ues:
		case s == gen.AnalyticsSubsetEXCEEDLOADLEVELTHRIND && threshold:
		case s == gen.AnalyticsSubsetEXCEEDLOADLEVELTHRIND:
			bad = append(bad, problem.Param(at, "EXCEED_LOAD_LEVEL_THR_IND needs nsiLevelThrds, which only a threshold-based subscription carries"))
		default:
			bad = append(bad, problem.Param(at, string(s)+" is not provided for NSI_LOAD_LEVEL"))
		}
	}
	return bad
}

// CheckEventFilter implements analytics.Checker for an AnalyticsInfo event-filter.
func (e *NsiEngine) CheckEventFilter(attrs map[string]json.RawMessage) []gen.InvalidParam {
	r, bad := decodeNsi(attrs)
	if len(bad) > 0 {
		return bad
	}
	bad, _ = r.checkSlices()
	return append(bad, r.checkSubsets(false, e.ues != nil)...)
}

// MissingSelector implements analytics.SelectorChecker: nsiIdInfos or anySlice=true is
// mandatory in the event-filter (TS 29.520 EventFilter NOTE 1).
func (e *NsiEngine) MissingSelector(attrs map[string]json.RawMessage) []gen.InvalidParam {
	r, bad := decodeNsi(attrs)
	if len(bad) > 0 {
		return nil // refused as a wrong type by CheckEventFilter
	}
	if _, identified := r.checkSlices(); identified {
		return nil
	}
	return []gen.InvalidParam{problem.Param("", "nsiIdInfos or anySlice=true is required for NSI_LOAD_LEVEL")}
}

// CheckSubscription implements analytics.Checker for an EventSubscription; the threshold itself
// is checked with the other thresholds (subscriptions.Build).
func (e *NsiEngine) CheckSubscription(attrs map[string]json.RawMessage, periodic bool) (bad, missing []gen.InvalidParam) {
	r, bad := decodeNsi(attrs)
	if len(bad) > 0 {
		return bad, nil
	}
	bad, identified := r.checkSlices()
	if !identified && len(bad) == 0 {
		missing = append(missing, problem.Param(attrNsiIdInfos, "nsiIdInfos or anySlice=true is required for NSI_LOAD_LEVEL"))
	}
	if _, ok := attrs[attrNsiLevelThrds]; ok && periodic {
		bad = append(bad, problem.Param(attrNsiLevelThrds, "only a threshold-based subscription carries nsiLevelThrds (TS 29.520 NOTE 4)"))
	}
	return append(bad, r.checkSubsets(!periodic, e.ues != nil)...), missing
}

// Compute returns one NsiLoadLevelInfo per configured slice with samples in q.Window that matches
// the filters. No slice at all with samples in the window: ErrUnavailable; slices, but none
// matching: an empty result.
func (e *NsiEngine) Compute(q analytics.Query) (analytics.Result, error) {
	stats, anyData := windowStats(e.src, q)
	if !anyData {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(stats) > q.MaxObjects {
		stats = stats[:q.MaxObjects]
	}
	pduSess := slices.Contains(q.Subsets, gen.AnalyticsSubsetNUMOFPDUSESSESTBL)
	ues := slices.Contains(q.Subsets, gen.AnalyticsSubsetNUMOFUEREG) && e.ues != nil
	exceed := slices.Contains(q.Subsets, gen.AnalyticsSubsetEXCEEDLOADLEVELTHRIND) && q.LevelThreshold != nil
	var res analytics.Result
	for _, st := range stats {
		info := gen.NsiLoadLevelInfo{Snssai: st.slice.Snssai, LoadLevelInformation: st.level}
		if pduSess {
			info.NumOfPduSess = &gen.NumberAverage{Number: float32(st.mean), Variance: float32(st.variance)}
		}
		if ues {
			if mean, variance, n, ok := ueStats(e.ues, st.slice.Snssai, q.Window); ok {
				info.NumOfUes = &gen.NumberAverage{Number: float32(mean), Variance: float32(variance)}
				addProvenance(&res, analytics.Provenance{
					Subject: Key(st.slice.Snssai), Input: "slice.ues.registered", Collector: "amf/namf-evts UES_IN_AREA_REPORT",
					Basis: observation.Basis3GPP, Samples: n, From: q.Window.Start, To: q.Window.End,
					Note: "time-weighted mean and variance of the UEs registered on the slice, summed over the AMFs",
				})
			}
		}
		if exceed {
			reached := st.level >= *q.LevelThreshold
			info.ExceedLoadLevelThrInd = &reached
		}
		res.Nsi = append(res.Nsi, info)
		addProvenance(&res, st.provenance())
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// Crossed returns the slices whose level reached the nsiLevelThrds threshold.
func (e *NsiEngine) Crossed(r analytics.Result, t analytics.Threshold) []analytics.Crossing {
	if t.LoadLevel == nil {
		return nil
	}
	var out []analytics.Crossing
	for i := range r.Nsi {
		info := &r.Nsi[i]
		if info.LoadLevelInformation >= *t.LoadLevel {
			out = append(out, analytics.Crossing{
				Key: fmt.Sprintf("nsi|%s|level>=%d", Key(info.Snssai), *t.LoadLevel),
				Nsi: info, Snssais: []gen.Snssai{info.Snssai},
			})
		}
	}
	return out
}
