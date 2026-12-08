// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package abnormal is the ABNORMAL_BEHAVIOUR analytics (TS 23.288 V18.13.0 clause 6.7.5) in its
// aggregate any-UE form, for one exception: PING_PONG_ACROSS_CELLS (mobility related). The engine
// runs only when configured; then the AbnormalBehaviour feature (EventsSubscription 5,
// AnalyticsInfo 6) is supported, registered in the NRF, and the event is served only for a
// subscription or request that negotiated it (analytics.RequiredFeature).
//
// Request (TS 29.520 EventSubscription / EventFilter, Rel-18 YAML):
//   - tgtUe anyUe=true (subscription; the AnalyticsInfo tgt-ue is checked by the producer);
//   - excepRequs (subscription) / excepIds (event-filter) naming PING_PONG_ACROSS_CELLS only.
//     exptAnaType is refused: MOBILITY obliges the NWDAF to evaluate all four mobility exceptions
//     (TS 29.520 clause 4.2.2.2 list a)), and three of them need per-UE expected behaviour or
//     cross-window history, so answering MOBILITY with ping-pong alone would claim more
//     than is computed. excepLevel/excepTrend thresholds in excepRequs are refused
//     (threshold-based reporting is not provided; PERIODIC only);
//   - networkArea with tais (any UE, mobility related: "at least one of ... networkArea ... and
//     ... snssais should be provided"; snssais is not provided: it would need a per-UE slice join).
//
// Result: one AbnormalBehaviour per requested TA with a released count (ueprivate.Released: whole
// complete windows, k = 5 affected and k = 5 not affected per window):
//   - excep.excepId PING_PONG_ACROSS_CELLS;
//   - ratio: the percentage of the UEs observed in the TA that ping-ponged (each UE counts 0 or 1:
//     no UE dominates), 1..100 (an exception with no affected UE is not an observed exception and
//     no entry is given);
//   - excep.excepTrend: UP / DOWN / STABLE from the last two released windows (±5 points), UNKNOW
//     (the Rel-18 spelling) with one;
//   - addtMeasInfo.circums[0]: locArea the TA (mandatory for PING_PONG_ACROSS_CELLS, TS 29.520
//     V18.15.0 Table 5.1.6.2.29-1). No frequency (a per-UE magnitude).
//
// Left out:
//   - supis: TS 29.520 Table 5.1.6.2.15-1 says it "shall be present if the subscription request
//     applies to more than one UE". It is never given: a documented standards deviation required by
//     the privacy rule (aggregates only; no SUPI leaves the NWDAF). ratio carries the result.
//   - excep.excepLevel: "measured level, compared to the threshold" (Table 5.1.6.2.16-1). No
//     threshold is defined for it (excepRequs thresholds are refused, and the per-UE ping-pong
//     criterion is not a threshold on the level), so no meaningful comparison exists. TS 23.288
//     V18.13.0 clause 6.7.5.3 says the NWDAF "shall provide the Exception Level"; the stage 3
//     attribute is optional, and the deviation from stage 2 is documented.
//   - circums[0].tm: "time when UE enters the location". The windows keep no per-UE time (by
//     design: no timestamp, no trajectory), so the actual entry time is not available. The end of
//     the window is not that time and is not given; the time covered is anaMeta DATA_WINDOW.
//   - TS 23.288 Table 6.7.5.3-1 "Amount" (number of UEs affected, any UE) has no attribute in the
//     TS 29.520 V18.15.0 (or V19.8.0) AbnormalBehaviour schema; none is invented.
//
// Time coverage: whole windows only, each counted in the period it ends in, so the data can begin up
// to one window before the requested start. The response's start/expiry stay the analytics target
// period; the time the data really covers is AnalyticsMetadataInfo.dataWindow (anaMeta
// DATA_WINDOW) and the provenance, both set from the first and last window summed.
// Statistics only. The per-UE criterion (dataCollection: minimum returns) is configuration, never
// a request parameter.
package abnormal

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// ExceptionPingPong is the classifier key of PING_PONG_ACROSS_CELLS in ueprivate.
const ExceptionPingPong = string(gen.PINGPONGACROSSCELLS)

const (
	attrTgtUe       = "tgtUe"
	attrExcepRequs  = "excepRequs"
	attrExcepIds    = "excepIds"
	attrExptAnaType = "exptAnaType"
	attrNetworkArea = "networkArea"
	trendBand       = 0.05
)

// areaRestriction is the reason given when an any-UE request has no networkArea. TS 29.520 V18.15.0
// clause 4.2.2.2.2 says the area "should be provided" for mobility exceptions with anyUe; this
// implementation computes ping-pong per tracking area only and never widens the scope to the whole
// network, so it refuses the request: a capability restriction of this NWDAF, not a Release 18
// mandatory IE. It is answered with MANDATORY_IE_MISSING / _QUERY_PARAM_*.
const areaRestriction = "networkArea (tais) is required by this NWDAF for an any-UE target: an implementation " +
	"capability restriction (no whole-network ping-pong analytics), not a Rel-18 mandatory IE (TS 29.520 V18.15.0 " +
	"clause 4.2.2.2.2: it \"should be provided\")"

// Source is the released counts (ueprivate.Windows).
type Source interface {
	Released(id, tai string, from, to time.Time) ueprivate.Counts
}

// Engine implements analytics.Engine, analytics.Checker and analytics.SelectorChecker; with a
// FrequencySource (WithFrequency) also analytics.Activator and analytics.Unavailable for the
// limited TOO_FREQUENT_SERVICE_ACCESS (toofrequent.go).
type Engine struct {
	src  Source
	freq FrequencySource
}

// New returns the engine over src.
func New(src Source) *Engine { return &Engine{src: src} }

func (e *Engine) Event() gen.NwdafEvent { return gen.NwdafEventABNORMALBEHAVIOUR }
func (e *Engine) EventID() gen.EventId  { return gen.EventIdABNORMALBEHAVIOUR }

// Filters lists exptAnaType too, so that it is refused with its reason rather than as unknown; with
// TOO_FREQUENT_SERVICE_ACCESS enabled also dnns and exptUeBehav, and snssaia and appIds so that they
// are refused with the DNN-only reason.
func (e *Engine) Filters() []string {
	f := []string{attrTgtUe, attrExcepRequs, attrExptAnaType, attrNetworkArea}
	if e.freq != nil {
		f = append(f, attrDnns, attrExptUeBehav, attrSnssaia, attrAppIds)
	}
	return f
}

// MandatoryIEs implements analytics.MandatoryIEs (TS 29.520 V18.15.0 clause 4.2.2.2.2,
// ABNORMAL_BEHAVIOUR: "tgtUe", and either "exptAnaType" or "excepRequs"). "networkArea" is
// "should be provided" for an any-UE mobility request, so it is not listed.
func (e *Engine) MandatoryIEs(bool) []string {
	return []string{attrTgtUe, attrExptAnaType, attrExcepRequs}
}

func (e *Engine) EventFilters() []string {
	return []string{attrExcepIds, attrExptAnaType, attrNetworkArea}
}

func checkArea(raw json.RawMessage) []gen.InvalidParam {
	var area map[string]json.RawMessage
	if err := json.Unmarshal(raw, &area); err != nil {
		return []gen.InvalidParam{problem.Param(attrNetworkArea, "not a NetworkAreaInfo")}
	}
	var bad []gen.InvalidParam
	for k := range area {
		if k != "tais" {
			bad = append(bad, problem.Param(attrNetworkArea+"/"+k, "only tracking areas (tais) are supported"))
		}
	}
	var tais []gen.Tai
	if err := json.Unmarshal(area["tais"], &tais); err != nil || len(tais) == 0 {
		bad = append(bad, problem.Param(attrNetworkArea+"/tais", "a non-empty list of TAIs is required"))
	}
	return bad
}

// checkExceptions checks excepRequs / excepIds: PING_PONG_ACROSS_CELLS only, and (excepRequs) no
// threshold.
func checkExceptions(raw json.RawMessage, attr string, requs bool) []gen.InvalidParam {
	var list []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &list); err != nil || len(list) == 0 {
		if requs {
			return []gen.InvalidParam{problem.Param(attr, "a non-empty list of Exception")}
		}
		var ids []gen.ExceptionId
		if err := json.Unmarshal(raw, &ids); err != nil || len(ids) == 0 {
			return []gen.InvalidParam{problem.Param(attr, "a non-empty list of ExceptionId")}
		}
		var bad []gen.InvalidParam
		for i, id := range ids {
			if id != gen.PINGPONGACROSSCELLS {
				bad = append(bad, problem.Param(fmt.Sprintf("%s/%d", attr, i), string(id)+" is not provided: only PING_PONG_ACROSS_CELLS"))
			}
		}
		return bad
	}
	var bad []gen.InvalidParam
	for i, ex := range list {
		at := fmt.Sprintf("%s/%d", attr, i)
		var id gen.ExceptionId
		if err := json.Unmarshal(ex["excepId"], &id); err != nil || id != gen.PINGPONGACROSSCELLS {
			bad = append(bad, problem.Param(at+"/excepId", "only PING_PONG_ACROSS_CELLS is provided"))
		}
		for k := range ex {
			if k != "excepId" {
				bad = append(bad, problem.Param(at+"/"+k, "threshold-based reporting is not provided: use a PERIODIC subscription"))
			}
		}
	}
	return bad
}

const anaTypeReason = "exptAnaType is not provided: MOBILITY asks for all four mobility exceptions; " +
	"name PING_PONG_ACROSS_CELLS in excepRequs (excepIds)"

// CheckEventFilter implements analytics.Checker for an AnalyticsInfo event-filter.
func (e *Engine) CheckEventFilter(attrs map[string]json.RawMessage) []gen.InvalidParam {
	var bad []gen.InvalidParam
	if _, ok := attrs[attrExptAnaType]; ok {
		bad = append(bad, problem.Param(attrExptAnaType, anaTypeReason))
	}
	if raw, ok := attrs[attrExcepIds]; ok {
		bad = append(bad, checkExceptions(raw, attrExcepIds, false)...)
	}
	if raw, ok := attrs[attrNetworkArea]; ok {
		bad = append(bad, checkArea(raw)...)
	}
	return bad
}

// MissingSelector implements analytics.SelectorChecker: the event-filter must name the exception
// and the area (TS 29.520 clause 4.3.2.2 for ABNORMAL_BEHAVIOUR with an any-UE target).
func (e *Engine) MissingSelector(attrs map[string]json.RawMessage) []gen.InvalidParam {
	var missing []gen.InvalidParam
	_, ids := attrs[attrExcepIds]
	_, ana := attrs[attrExptAnaType]
	if !ids && !ana {
		missing = append(missing, problem.Param(attrExcepIds, "excepIds (PING_PONG_ACROSS_CELLS) is required"))
	}
	if _, ok := attrs[attrNetworkArea]; !ok {
		missing = append(missing, problem.Param(attrNetworkArea, areaRestriction))
	}
	return missing
}

// CheckSubscription implements analytics.Checker for an EventSubscription.
func (e *Engine) CheckSubscription(attrs map[string]json.RawMessage, periodic bool) (bad, missing []gen.InvalidParam) {
	if e.freq != nil {
		if wantsTooFrequent(attrs) {
			return e.checkTooFrequent(attrs, periodic)
		}
		for _, k := range []string{attrDnns, attrExptUeBehav, attrSnssaia, attrAppIds} {
			if _, ok := attrs[k]; ok {
				bad = append(bad, problem.Param(k, "not provided with PING_PONG_ACROSS_CELLS"))
			}
		}
	}
	if raw, ok := attrs[attrTgtUe]; ok {
		var tgt map[string]json.RawMessage
		if err := json.Unmarshal(raw, &tgt); err != nil || len(tgt) != 1 || string(tgt["anyUe"]) != "true" {
			bad = append(bad, problem.Param(attrTgtUe, "only anyUe=true is supported: per-UE outputs are not provided"))
		}
	} else {
		missing = append(missing, problem.Param(attrTgtUe, "required for ABNORMAL_BEHAVIOUR (anyUe=true)"))
	}
	if _, ok := attrs[attrExptAnaType]; ok {
		bad = append(bad, problem.Param(attrExptAnaType, anaTypeReason))
	} else if raw, ok := attrs[attrExcepRequs]; ok {
		bad = append(bad, checkExceptions(raw, attrExcepRequs, true)...)
	} else {
		missing = append(missing, problem.Param(attrExcepRequs, "excepRequs (PING_PONG_ACROSS_CELLS) is required"))
	}
	if raw, ok := attrs[attrNetworkArea]; ok {
		bad = append(bad, checkArea(raw)...)
	} // absent: a valid Rel-18 request this NWDAF cannot serve (SubscriptionUnavailable: OTHER)
	if !periodic {
		bad = append(bad, problem.Param("notificationMethod", "threshold-based reporting is not provided: PERIODIC only"))
	}
	return bad, missing
}

// SubscriptionUnavailable implements analytics.Unavailable. PING_PONG_ACROSS_CELLS without
// networkArea is a valid Rel-18 request (the area "should be provided", TS 29.520 V18.15.0 clause
// 4.2.2.2.2 b)) that this NWDAF cannot serve: whole-network ping-pong analytics are not provided (a
// capability restriction, see areaRestriction). It is refused per event in failEventReports with
// failureCode OTHER ("rejected due to other reasons"), never answered as a missing mandatory IE and
// never widened to the whole network.
func (e *Engine) SubscriptionUnavailable(q analytics.Query) (gen.NwdafFailureCode, string) {
	if code, why, handled := e.tooFrequentUnavailable(q); handled {
		return code, why
	}
	if len(q.Tais) == 0 {
		return gen.NwdafFailureCodeOTHER, "PING_PONG_ACROSS_CELLS needs networkArea (tais) in this NWDAF: whole-network " +
			"ping-pong analytics are not provided (a capability restriction)"
	}
	return "", ""
}

// Compute returns one AbnormalBehaviour per requested TA with released counts. No complete
// window of the period at all: ErrUnavailable; windows, but none released (the guard): empty.
func (e *Engine) Compute(q analytics.Query) (analytics.Result, error) {
	if e.freq != nil && tooFrequent(q.Exceptions) {
		return e.computeTooFrequent(q)
	}
	var res analytics.Result
	var covered analytics.Window // the time the released windows cover (AnalyticsMetadataInfo.dataWindow)
	seen := map[string]bool{}
	anyWindow := false
	for _, t := range q.Tais {
		key := uecount.TAIKey(t)
		if seen[key] {
			continue
		}
		seen[key] = true
		c := e.src.Released(ExceptionPingPong, key, q.Window.Start, q.Window.End)
		if c.Windows > 0 || c.Suppressed > 0 {
			anyWindow = true
		}
		if c.Windows == 0 || c.Affected == 0 {
			continue
		}
		pct := int(math.Round(100 * float64(c.Affected) / float64(c.Observed)))
		pct = min(100, max(1, pct))
		trend := trendOf(c)
		ratio, end := pct, c.End
		tais := []gen.Tai{t}
		res.Abnormal = append(res.Abnormal, gen.AbnormalBehaviour{
			Excep: gen.Exception{ExcepId: gen.PINGPONGACROSSCELLS, ExcepTrend: &trend},
			Ratio: &ratio,
			AddtMeasInfo: &gen.AdditionalMeasurement{Circums: &[]gen.CircumstanceDescription{{
				LocArea: &gen.NpcfBDTPolicyControlNetworkAreaInfo{Tais: &tais},
			}}},
		})
		res.Samples += c.Observed
		if covered.Start.IsZero() || c.Start.Before(covered.Start) {
			covered.Start = c.Start
		}
		if c.End.After(covered.End) {
			covered.End = c.End
		}
		res.Provenance = append(res.Provenance, analytics.Provenance{
			Subject: key, Input: "ue.cell.changes", Collector: "amf/namf-evts LOCATION_REPORT (CELL_ID) via ueprivate",
			Basis: observation.Basis3GPP, Samples: c.Observed, From: c.Start, To: end,
			Note: fmt.Sprintf("%d complete %s windows released, %d withheld by the k=%d guard; UE-windows counted",
				c.Windows, "aligned", c.Suppressed, ueprivate.K),
		})
	}
	if !anyWindow {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(res.Abnormal) > q.MaxObjects {
		res.Abnormal = res.Abnormal[:q.MaxObjects]
	}
	if len(res.Abnormal) > 0 {
		res.DataWindow = covered // the windows actually summed, which may start before q.Window.Start
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// Crossed implements analytics.Engine: no threshold-based reporting.
func (e *Engine) Crossed(analytics.Result, analytics.Threshold) []analytics.Crossing { return nil }
