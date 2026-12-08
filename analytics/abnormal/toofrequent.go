// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package abnormal

// TOO_FREQUENT_SERVICE_ACCESS, the limited v1. It is a
// PDU-session-establishment-based interpretation, not complete application-service access
// detection. No feature names it (it is part of ABNORMAL_BEHAVIOUR, feature AbnormalBehaviour):
// the engine serves it only when configured with a FrequencySource
// (analytics.abnormal.tooFrequent.enabled, default false), and never through Nnwdaf_AnalyticsInfo
// (subscriptions only).
//
// Request (EventSubscription, Rel-18 YAML; TS 29.520 V18.15.0 clause 4.2.2.2.2):
//   - tgtUe anyUe=true;
//   - excepRequs naming TOO_FREQUENT_SERVICE_ACCESS only, without thresholds. A mobility
//     exception in the same request is refused: for anyUe the request "shall not" ask for
//     mobility and communication related analytics at the same time (a));
//   - dnns, required by this NWDAF: DNN-only scope, a capability restriction. Rel-18 says "at least
//     one of networkArea, appIds, dnns ... should be provided" (c)). networkArea, snssaia and appIds
//     are refused, never ignored or broadened: the SMF event stream carries no S-NSSAI;
//   - exptUeBehav.periodicTime T (TS 23.502 V18.14.0 clause 4.15.6.3, optional): absent, or
//     longer than the window (the observation sufficiency requirement), it gives failEventReports
//     UNAVAILABLE_DATA. There is no default threshold. Other expected-behaviour attributes are
//     refused (not used);
//   - PERIODIC reporting only.
//
// One T per DNN at a time (ueprivate.Frequency); subscriptions with the same T share it, and a
// different T is refused (400 OPTIONAL_IE_INCORRECT on exptUeBehav/periodicTime).
//
// Result: withheld. TS 29.520 V18.15.0 Table 5.1.6.2.29-1: the
// circumstance's "vol" (the traffic volume) "shall be present" for TOO_FREQUENT_SERVICE_ACCESS, and
// no valid volume source exists for the UEs counted as affected:
//   - Nupf USER_DATA_USAGE_MEASURES carry no UE identity in this NWDAF; joining them to the
//     affected UEs would need the UE address (privacy rule: aggregates only), and they are about
//     2.15 % low (the last up to 30 s of each session is never reported);
//   - the UPF's exact slice counters (core KPI) cover the whole slice, not the affected UEs;
//   - SMF PDU_SES_EST carries no volume.
// A volume of another population would be a substitute, which the rules forbid. So no entry is ever
// given: windows that would be released give nothing (as windows the guard withholds). The
// subscription lifecycle, the Periodic Time leases and the release checks are unchanged. Were a
// valid source added, an entry would be one AbnormalBehaviour per requested DNN: ratio (the
// percentage of the UEs with an establishment on the DNN that established sessions closer than T),
// trend as for ping-pong, dnn, and circums[0] with vol; no excepLevel and no tm (as for ping-pong),
// nothing per UE.

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

const (
	attrDnns        = "dnns"
	attrExptUeBehav = "exptUeBehav"
	attrSnssaia     = "snssaia"
	attrAppIds      = "appIds"
	attrPeriodic    = attrExptUeBehav + "/periodicTime"

	dnnRestriction = "dnns is required by this NWDAF for TOO_FREQUENT_SERVICE_ACCESS: DNN-only scope, an implementation " +
		"capability restriction (TS 29.520 V18.15.0 clause 4.2.2.2.2: at least one of networkArea, appIds, dnns \"should be provided\")"
	noSlice = "not provided for TOO_FREQUENT_SERVICE_ACCESS: DNN-only scope (the SMF event stream carries no S-NSSAI); " +
		"the request is not broadened"
)

// FrequencySource is ueprivate.Frequency.
type FrequencySource interface {
	Activate(dnn string, period time.Duration) (func(), error)
	Released(dnn string, period time.Duration, from, to time.Time) ueprivate.FrequencyCounts
	Step() time.Duration
}

// WithFrequency enables the limited TOO_FREQUENT_SERVICE_ACCESS over f.
func (e *Engine) WithFrequency(f FrequencySource) *Engine {
	e.freq = f
	return e
}

func tooFrequent(ids []gen.ExceptionId) bool {
	return slices.Contains(ids, gen.TOOFREQUENTSERVICEACCESS)
}

// wantsTooFrequent: the excepRequs of a subscription name TOO_FREQUENT_SERVICE_ACCESS.
func wantsTooFrequent(attrs map[string]json.RawMessage) bool {
	var list []struct {
		ExcepID gen.ExceptionId `json:"excepId"`
	}
	if json.Unmarshal(attrs[attrExcepRequs], &list) != nil {
		return false
	}
	for _, ex := range list {
		if ex.ExcepID == gen.TOOFREQUENTSERVICEACCESS {
			return true
		}
	}
	return false
}

func (e *Engine) checkTooFrequent(attrs map[string]json.RawMessage, periodic bool) (bad, missing []gen.InvalidParam) {
	if raw, ok := attrs[attrTgtUe]; ok {
		var tgt map[string]json.RawMessage
		if err := json.Unmarshal(raw, &tgt); err != nil || len(tgt) != 1 || string(tgt["anyUe"]) != "true" {
			bad = append(bad, problem.Param(attrTgtUe, "only anyUe=true is supported: per-UE outputs are not provided"))
		}
	} else {
		missing = append(missing, problem.Param(attrTgtUe, "required for ABNORMAL_BEHAVIOUR (anyUe=true)"))
	}
	if _, ok := attrs[attrExptAnaType]; ok {
		bad = append(bad, problem.Param(attrExptAnaType, "exptAnaType is not provided: COMMUN asks for all five communication "+
			"exceptions; name TOO_FREQUENT_SERVICE_ACCESS in excepRequs"))
	}
	var list []map[string]json.RawMessage
	if err := json.Unmarshal(attrs[attrExcepRequs], &list); err != nil { // wantsTooFrequent decoded it
		bad = append(bad, problem.Param(attrExcepRequs, "a non-empty list of Exception"))
	}
	for i, ex := range list {
		at := fmt.Sprintf("%s/%d", attrExcepRequs, i)
		var id gen.ExceptionId
		if err := json.Unmarshal(ex["excepId"], &id); err != nil {
			bad = append(bad, problem.Param(at+"/excepId", "an ExceptionId is required"))
			continue
		}
		switch id {
		case gen.TOOFREQUENTSERVICEACCESS:
		case gen.PINGPONGACROSSCELLS, gen.UNEXPECTEDUELOCATION, gen.UNEXPECTEDWAKEUP, gen.UNEXPECTEDRADIOLINKFAILURES:
			bad = append(bad, problem.Param(at+"/excepId", "a mobility exception cannot be requested together with a "+
				"communication exception for any UE (TS 29.520 V18.15.0 clause 4.2.2.2.2 a))"))
		default:
			bad = append(bad, problem.Param(at+"/excepId", "only TOO_FREQUENT_SERVICE_ACCESS (limited) is provided among the communication exceptions"))
		}
		for k := range ex {
			if k != "excepId" {
				bad = append(bad, problem.Param(at+"/"+k, "threshold-based reporting is not provided: use a PERIODIC subscription"))
			}
		}
	}
	if raw, ok := attrs[attrDnns]; ok {
		var dnns []string
		if err := json.Unmarshal(raw, &dnns); err != nil || len(dnns) == 0 || slices.Contains(dnns, "") {
			bad = append(bad, problem.Param(attrDnns, "a non-empty list of DNNs is required"))
		}
	} else {
		missing = append(missing, problem.Param(attrDnns, dnnRestriction))
	}
	for _, k := range []string{attrNetworkArea, attrSnssaia, attrAppIds} {
		if _, ok := attrs[k]; ok {
			bad = append(bad, problem.Param(k, noSlice))
		}
	}
	if raw, ok := attrs[attrExptUeBehav]; ok {
		var beh map[string]json.RawMessage
		if json.Unmarshal(raw, &beh) == nil {
			for k := range beh {
				if k != "periodicTime" {
					bad = append(bad, problem.Param(attrExptUeBehav+"/"+k, "not used: only periodicTime is evaluated"))
				}
			}
			var t int
			if pt, ok := beh["periodicTime"]; ok && (json.Unmarshal(pt, &t) != nil || t <= 0) {
				bad = append(bad, problem.Param(attrPeriodic, "a positive DurationSec is required"))
			}
		}
	}
	if !periodic {
		bad = append(bad, problem.Param("notificationMethod", "threshold-based reporting is not provided: PERIODIC only"))
	}
	return bad, missing
}

// tooFrequentUnavailable is the TOO_FREQUENT_SERVICE_ACCESS part of SubscriptionUnavailable: without
// a usable Periodic Time (absent, or longer than the window) there is no criterion and no default:
// UNAVAILABLE_DATA in failEventReports. handled is false for any other request.
func (e *Engine) tooFrequentUnavailable(q analytics.Query) (code gen.NwdafFailureCode, why string, handled bool) {
	if e.freq == nil || !tooFrequent(q.Exceptions) {
		return "", "", false
	}
	if q.PeriodicTime <= 0 || q.PeriodicTime > e.freq.Step() {
		return gen.NwdafFailureCodeUNAVAILABLEDATA, "TOO_FREQUENT_SERVICE_ACCESS needs exptUeBehav.periodicTime of at most " +
			e.freq.Step().String() + "; it is absent or unusable, and no default threshold is applied", true
	}
	return "", "", true
}

// Activate implements analytics.Activator: the subscription's T for each of its DNNs.
func (e *Engine) Activate(q analytics.Query) (func(), *gen.InvalidParam) {
	if e.freq == nil || !tooFrequent(q.Exceptions) {
		return nil, nil
	}
	var rels []func()
	undo := func() {
		for _, r := range rels {
			r()
		}
	}
	seen := map[string]bool{}
	for _, dnn := range q.Dnns {
		if seen[dnn] {
			continue
		}
		seen[dnn] = true
		rel, err := e.freq.Activate(dnn, q.PeriodicTime)
		if err != nil {
			undo()
			reason := "not usable for DNN " + dnn
			if errors.Is(err, ueprivate.ErrPeriodConflict) {
				reason = "another periodicTime is active for DNN " + dnn + ": one Periodic Time per DNN at a time (subscriptions with the same value share it)"
			}
			p := problem.Param(attrPeriodic, reason)
			return nil, &p
		}
		rels = append(rels, rel)
	}
	return undo, nil
}

// CanReplace implements analytics.Replacer: per DNN of next, its T must be the active one, or the
// active T must be held only by this subscription (prev), and next must not ask two values for one
// DNN. It mirrors the checks of Activate without taking anything.
func (e *Engine) CanReplace(prev, next []analytics.Query) (bool, int, *gen.InvalidParam) {
	if e.freq == nil {
		return true, -1, nil
	}
	act, ok := e.freq.(activeReader)
	if !ok {
		return false, -1, nil // a source without Active: no dry run
	}
	own := map[string]int{}
	for _, q := range prev {
		if !tooFrequent(q.Exceptions) {
			continue
		}
		for _, dnn := range distinct(q.Dnns) {
			own[dnn]++
		}
	}
	want := map[string]time.Duration{}
	for i, q := range next {
		if !tooFrequent(q.Exceptions) {
			continue
		}
		for _, dnn := range distinct(q.Dnns) {
			if dnn == "" || q.PeriodicTime <= 0 || q.PeriodicTime > e.freq.Step() {
				p := problem.Param(attrPeriodic, "not usable for DNN "+dnn)
				return true, i, &p
			}
			if w, ok := want[dnn]; ok && w != q.PeriodicTime {
				p := problem.Param(attrPeriodic, "the request asks two periodicTime values for DNN "+dnn+": one Periodic Time per DNN at a time")
				return true, i, &p
			}
			want[dnn] = q.PeriodicTime
			period, refs := act.Active(dnn)
			if refs == 0 || period == q.PeriodicTime || refs <= own[dnn] {
				continue
			}
			p := problem.Param(attrPeriodic, "another periodicTime is active for DNN "+dnn+": one Periodic Time per DNN at a time (subscriptions with the same value share it)")
			return true, i, &p
		}
	}
	return true, -1, nil
}

// activeReader is the read-only view of the active Periodic Times (ueprivate.Frequency.Active).
type activeReader interface {
	Active(dnn string) (time.Duration, int)
}

func distinct(dnns []string) []string {
	var out []string
	for _, d := range dnns {
		if !slices.Contains(out, d) {
			out = append(out, d)
		}
	}
	return out
}

// Hold implements analytics.Holder: the subscription's T for each of its DNNs where it does not
// conflict with the active one.
func (e *Engine) Hold(q analytics.Query) func() {
	if e.freq == nil || !tooFrequent(q.Exceptions) {
		return nil
	}
	var rels []func()
	seen := map[string]bool{}
	for _, dnn := range q.Dnns {
		if seen[dnn] {
			continue
		}
		seen[dnn] = true
		if rel, err := e.freq.Activate(dnn, q.PeriodicTime); err == nil {
			rels = append(rels, rel)
		}
	}
	return func() {
		for _, r := range rels {
			r()
		}
	}
}

// computeTooFrequent evaluates the release checks per requested DNN and gives no entry: the result
// is withheld for want of a volume source (see the file comment). ErrUnavailable when no window of
// the period was evaluated at all, as before.
func (e *Engine) computeTooFrequent(q analytics.Query) (analytics.Result, error) {
	anyWindow := false
	seen := map[string]bool{}
	for _, dnn := range q.Dnns {
		if seen[dnn] {
			continue
		}
		seen[dnn] = true
		c := e.freq.Released(dnn, q.PeriodicTime, q.Window.Start, q.Window.End)
		if c.Windows > 0 || c.Suppressed > 0 || c.Withheld > 0 {
			anyWindow = true
		}
		if c.Windows == 0 || c.Affected == 0 {
			continue
		}
		// The windows pass every release check, but the mandatory vol has no valid source: the
		// result is withheld (see the file comment).
		if ueprivate.VMTrustBuild() {
			logger.ProducerLog.Warnf("%s (DNN %s, %d window(s) up to %s withheld: no volume source)",
				ueprivate.VMTrustWarning, dnn, c.Windows, c.End.Format(time.RFC3339))
		}
	}
	if !anyWindow {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	return analytics.Result{}, nil
}

// trendOf: UP / DOWN / STABLE from the last two released windows (±trendBand), UNKNOW with one.
func trendOf(c ueprivate.Counts) gen.ExceptionTrend {
	if c.Last == nil || c.Prev == nil {
		return gen.UNKNOW
	}
	switch d := *c.Last - *c.Prev; {
	case d > trendBand:
		return gen.UP
	case d < -trendBand:
		return gen.DOWN
	}
	return gen.STABLE
}
