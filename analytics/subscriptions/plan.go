// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package subscriptions keeps the Nnwdaf_EventsSubscription subscriptions of the provided
// analytics (TS 29.520 §4.2.2; Rel-18 YAML 1.3.3) and sends their notifications.
package subscriptions

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/extensible"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

// Attributes honoured besides the engine's own target filters (Engine.Filters). Any other
// attribute present in a request is rejected (400 OPTIONAL_IE_INCORRECT), never ignored.
var (
	commonEventAttrs = []string{"event", "notificationMethod", "repetitionPeriod", "extraReportReq"}
	evtReqAttrs      = []string{"immRep", "notifMethod", "maxReportNbr", "monDur", "repPeriod"}
	extraReportAttrs = []string{"anaMeta", "maxObjectNbr", "startTs", "endTs", "offsetPeriod"}
	// accuracyAttrs are accepted with the AnalyticsAccuracy feature.
	accuracyAttrs  = []string{"accuReq", "pauseFlg", "resumeFlg"}
	thresholdAttrs = []string{"nfLoadLevel", "nfCpuUsage", "nfMemoryUsage"}
	topLevelAttrs  = []string{"eventSubscriptions", "evtReq", "notificationURI", "notifCorrId", "supportedFeatures"}
)

// Plan is a subscription request as this NWDAF serves it.
type Plan struct {
	Request gen.NnwdafEventsSubscription
	Events  []EventPlan
	// Failed lists the events no engine provides (failEventReports, cause OTHER).
	Failed          []gen.FailureEventInfo
	Expiry          time.Time // evtReq.monDur; zero: none
	MaxReports      int       // evtReq.maxReportNbr, 1 for ONE_TIME; 0: no limit
	ImmediateReport bool      // evtReq.immRep
	// Features are the features negotiated for this subscription resource (TS 29.500 V18.10.0
	// clause 6.6.2): what the request's supportedFeatures offers of the engines' supported
	// features. Each create and update negotiates them again.
	Features features.Set
}

// EventPlan is one eventSubscriptions entry with an engine.
type EventPlan struct {
	Index      int
	Sub        gen.EventSubscription
	Engine     analytics.Engine
	Query      analytics.Query // target filters; the window is set at each evaluation
	Periodic   bool
	Period     time.Duration
	Thresholds []analytics.Threshold
	AnaMeta    *[]gen.AnalyticsMetadata
	// Offset is extraReportReq.offsetPeriod (TS 29.520 Table 5.1.6.2.7-1, feature EneNA): positive,
	// each report predicts the next Offset; negative, it gives statistics of the last -Offset.
	// Zero: statistics of the last period, as before.
	Offset time.Duration
	// Accu is accuReq (feature AnalyticsAccuracy): the accuracy of the predictions is reported
	// with each notification, or, with accuReq.accuPeriod (AccuPeriod), in separate accuracy
	// notifications every AccuPeriod (TS 23.288 V18.13.0 clause 6.2D.2 step 4c).
	Accu       *gen.AccuracyReq
	AccuPeriod time.Duration
	// Paused is pauseFlg (TS 29.520 V18.15.0 Table 5.1.6.2.3-1): the consumer asked the NWDAF to
	// stop including this event's analytics in its notifications without cancelling the
	// subscription (TS 23.288 clause 6.2D.2 step 6). It is part of the stored request, so it
	// holds across restarts until an update without it (resumeFlg, step 8). ResumeFlg is the
	// consumer's resume request; it only confirms that the event is not paused.
	Paused, ResumeFlg bool
}

// rawRequest holds the attribute names present, by position.
type rawRequest struct {
	top    map[string]json.RawMessage
	evtReq map[string]json.RawMessage
	events []rawEvent
}

type rawEvent struct {
	attrs      map[string]json.RawMessage
	extra      map[string]json.RawMessage
	thresholds []map[string]json.RawMessage
}

func decodeRaw(raw []byte) (rawRequest, error) {
	var r rawRequest
	if err := json.Unmarshal(raw, &r.top); err != nil {
		return r, err
	}
	if v, ok := r.top["evtReq"]; ok {
		if err := json.Unmarshal(v, &r.evtReq); err != nil {
			return r, err
		}
	}
	var events []map[string]json.RawMessage
	if v, ok := r.top["eventSubscriptions"]; ok {
		if err := json.Unmarshal(v, &events); err != nil {
			return r, err
		}
	}
	for _, e := range events {
		re := rawEvent{attrs: e}
		if v, ok := e["extraReportReq"]; ok {
			if err := json.Unmarshal(v, &re.extra); err != nil {
				return r, err
			}
		}
		if v, ok := e["nfLoadLvlThds"]; ok {
			if err := json.Unmarshal(v, &re.thresholds); err != nil {
				return r, err
			}
		}
		r.events = append(r.events, re)
	}
	return r, nil
}

func unsupported(m map[string]json.RawMessage, allowed ...[]string) []string {
	var out []string
	for k := range m {
		ok := false
		for _, a := range allowed {
			ok = ok || slices.Contains(a, k)
		}
		if !ok {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// Build plans a request already checked by the producer's structural validation. It
// returns 400 for what this NWDAF does not serve:
//   - for an attribute it does not support (the engines' targets, thresholds and reporting
//     options only), a repetitionPeriod below minPeriod, a threshold-based event without its
//     thresholds' valid shape, or any fixed analytics target period (extraReportReq
//     startTs/endTs: a subscription reports each period as it ends):
//     MANDATORY_IE_INCORRECT when one of the entries is a mandatory IE of its event ("event",
//     "repetitionPeriod" of a PERIODIC event, analytics.MandatoryIEs), OPTIONAL_IE_INCORRECT
//     otherwise (TS 29.500 V18.10.0 Table 5.2.7.2-1);
//   - MANDATORY_IE_MISSING for a mandatory IE that is absent, e.g. a threshold-based event
//     without thresholds (TS 29.520: the thresholds "shall be supplied");
//   - BOTH_STAT_PRED_NOT_ALLOWED for a period spanning the past and the future.
//
// Events no engine provides are listed in Plan.Failed; the caller rejects a request in
// which every event is such.
func Build(raw []byte, engines *analytics.Set, now time.Time, minPeriod time.Duration) (*Plan, *gen.ProblemDetails) {
	// Members no Rel-18 schema defines (vendor-specific ones included) are ignored, TS 29.500
	// V18.10.0 clauses 6.6.2 and 6.6.3; defined members this NWDAF does not serve are still
	// refused below. The stored record keeps the request as received.
	raw, _ = extensible.Prune(raw, reflect.TypeFor[gen.NnwdafEventsSubscription]())
	var req gen.NnwdafEventsSubscription
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, err.Error())
	}
	rr, err := decodeRaw(raw)
	if err != nil || len(rr.events) != len(req.EventSubscriptions) {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the request body could not be decoded")
	}
	p := &Plan{Request: req, Features: negotiated(req.SupportedFeatures, engines)}
	var bad, missing []gen.InvalidParam
	mandatory := []string{} // paths of the mandatory IEs of this request (mandatoryIE)
	for _, k := range unsupported(rr.top, topLevelAttrs) {
		bad = append(bad, problem.Param("/"+k, "not supported by this NWDAF"))
	}
	for _, k := range unsupported(rr.evtReq, evtReqAttrs) {
		bad = append(bad, problem.Param("/evtReq/"+k, "not supported by this NWDAF"))
	}
	defaultPeriodic, defaultPeriod := false, time.Duration(0)
	if er := req.EvtReq; er != nil {
		if er.ImmRep != nil {
			p.ImmediateReport = *er.ImmRep
		}
		if er.MaxReportNbr != nil {
			p.MaxReports = *er.MaxReportNbr
		}
		if er.MonDur != nil {
			p.Expiry = er.MonDur.UTC()
			if !p.Expiry.After(now) {
				bad = append(bad, problem.Param("/evtReq/monDur", "not in the future"))
			}
		}
		if er.NotifMethod != nil {
			switch *er.NotifMethod {
			case gen.NsmfNotificationMethodPERIODIC:
				defaultPeriodic = true
				if er.RepPeriod == nil {
					missing = append(missing, problem.Param("/evtReq/repPeriod", "required with notifMethod PERIODIC"))
				}
			case gen.NsmfNotificationMethodONETIME:
				p.MaxReports = 1
			case gen.NsmfNotificationMethodONEVENTDETECTION:
			default:
				// A value the enumeration does not define (its anyOf string alternative is for
				// future values only) is ignored, TS 29.500 V18.10.0 clause 6.6.2: the request is
				// planned as one without notifMethod, which TS 29.520 table 5.1.6.2.2-1 NOTE 1
				// defines (evtReq.notifMethod takes precedence only when present). The answer
				// leaves it out, as it does for ignored members; the stored record keeps the
				// request as received, and the load plans it the same way.
				er.NotifMethod = nil
			}
		}
		if er.RepPeriod != nil {
			defaultPeriod = durationSec(*er.RepPeriod)
		}
	}

	for i, es := range req.EventSubscriptions {
		at := fmt.Sprintf("/eventSubscriptions/%d", i)
		engine := engines.ByEvent(es.Event)
		if engine == nil {
			p.Failed = append(p.Failed, gen.FailureEventInfo{Event: es.Event, FailureCode: gen.NwdafFailureCodeOTHER})
			continue
		}
		if f, gated := analytics.RequiredFeature(es.Event); gated && !p.Features.Has(f) {
			// Not supported for this resource: the consumer did not offer the event's feature
			// (TS 29.500 V18.10.0 clause 6.6.2), so the event is not provided, as for an event
			// without an engine.
			p.Failed = append(p.Failed, gen.FailureEventInfo{Event: es.Event, FailureCode: gen.NwdafFailureCodeOTHER})
			continue
		}
		re := rr.events[i]
		allowed := [][]string{commonEventAttrs, engine.Filters()}
		accuracyOn := p.Features.Has(analytics.FeatureAnalyticsAccuracy)
		if accuracyOn {
			allowed = append(allowed, accuracyAttrs)
		}
		unknown := unsupported(re.attrs, allowed...)
		for _, k := range unknown {
			bad = append(bad, problem.Param(at+"/"+k, "not supported for "+string(es.Event)))
		}
		for _, k := range unsupported(re.extra, extraReportAttrs) {
			bad = append(bad, problem.Param(at+"/extraReportReq/"+k, "not supported by this NWDAF"))
		}
		ep := EventPlan{Index: i, Sub: es, Engine: engine, Query: queryOf(es)}
		ep.Query.Features = p.Features
		if x := es.ExtraReportReq; x != nil {
			ep.AnaMeta = x.AnaMeta
			if x.OffsetPeriod != nil {
				ep.Offset = durationSec(*x.OffsetPeriod)
				pe, predicts := engine.(analytics.Predictor)
				switch {
				case ep.Offset == 0:
					bad = append(bad, problem.Param(at+"/extraReportReq/offsetPeriod", "must not be 0"))
				case x.StartTs != nil || x.EndTs != nil:
					bad = append(bad, problem.Param(at+"/extraReportReq/offsetPeriod", "not with startTs or endTs"))
				case ep.Offset > 0 && (!predicts || !pe.Predicts()):
					bad = append(bad, problem.Param(at+"/extraReportReq/offsetPeriod",
						"a positive offset asks for predictions, which are not provided for "+string(es.Event)))
				case ep.Offset > 0:
					if pq, ok := engine.(analytics.QueryPredictor); ok {
						if why := pq.PredictsQuery(ep.Query); why != "" {
							bad = append(bad, problem.Param(at+"/extraReportReq/offsetPeriod", why))
						}
					}
				}
			}
			if x.StartTs != nil || x.EndTs != nil {
				// A subscription reports statistics of each period as it ends; a fixed period
				// (statistics of the past, or predictions) is not served (AnalyticsInfo serves
				// the past).
				if _, perr := analytics.TargetPeriod(x.StartTs, x.EndTs, now, time.Minute, 0); perr != nil {
					var pe *analytics.PeriodError
					if asPeriod(perr, &pe) && pe.Cause == problem.BothStatPredNotAllowed {
						return nil, problem.New(http.StatusBadRequest, problem.BothStatPredNotAllowed, pe.Reason,
							problem.Param(at+"/extraReportReq", pe.Reason))
					}
				}
				bad = append(bad, problem.Param(at+"/extraReportReq/startTs",
					"a fixed analytics target period is not supported in subscriptions: use Nnwdaf_AnalyticsInfo for past statistics"))
			}
		}
		if accuracyOn {
			ep.Accu = es.AccuReq
			ep.Paused = es.PauseFlg != nil && *es.PauseFlg
			ep.ResumeFlg = es.ResumeFlg != nil && *es.ResumeFlg
			for _, b := range accuracy.CheckReq(es.AccuReq, false) {
				b.Param = strings.TrimSuffix(at+"/accuReq/"+b.Param, "/")
				bad = append(bad, b)
			}
			if es.AccuReq != nil && es.AccuReq.AccuPeriod != nil && *es.AccuReq.AccuPeriod > 0 {
				ep.AccuPeriod = durationSec(*es.AccuReq.AccuPeriod)
				if ep.AccuPeriod < minPeriod {
					bad = append(bad, problem.Param(at+"/accuReq/accuPeriod", fmt.Sprintf("must be at least %s", minPeriod)))
				}
			}
			switch {
			case (es.AccuReq != nil || ep.Paused || ep.ResumeFlg) && ep.Offset <= 0:
				// The accuracy is that of predictions (TS 23.288 clause 3.1; TS 29.520 Table
				// 5.1.6.2.89-1), and the pause concerns the accuracy of the analytics.
				bad = append(bad, problem.Param(at+"/accuReq",
					"accuracy information is provided for predictions only (extraReportReq.offsetPeriod > 0)"))
			case ep.Paused && ep.ResumeFlg:
				bad = append(bad, problem.Param(at+"/resumeFlg", "not with pauseFlg"))
			}
		}
		method := es.NotificationMethod
		periodic := (method != nil && *method == gen.NotificationMethodPERIODIC) || (method == nil && defaultPeriodic)
		mandatory = append(mandatory, at+"/event")
		if periodic {
			mandatory = append(mandatory, at+"/repetitionPeriod")
		}
		if m, ok := engine.(analytics.MandatoryIEs); ok {
			for _, a := range m.MandatoryIEs(periodic) {
				mandatory = append(mandatory, at+"/"+a)
			}
		}
		if checker, ok := engine.(analytics.Checker); ok && len(unknown) == 0 {
			cbad, cmissing := checker.CheckSubscription(re.attrs, periodic)
			bad, missing = append(bad, prefixed(at, cbad)...), append(missing, prefixed(at, cmissing)...)
		}
		switch {
		case periodic:
			ep.Periodic = true
			ep.Period = defaultPeriod
			if es.RepetitionPeriod != nil {
				ep.Period = durationSec(*es.RepetitionPeriod)
			}
			if ep.Period < minPeriod {
				bad = append(bad, problem.Param(at+"/repetitionPeriod", fmt.Sprintf("below the minimum of %s", minPeriod)))
			}
		default: // THRESHOLD, the default
			th, tbad, tmissing := thresholds(es, re, at)
			ep.Thresholds = th
			bad, missing = append(bad, tbad...), append(missing, tmissing...)
		}
		if u, ok := engine.(analytics.Unavailable); ok && len(bad) == 0 && len(missing) == 0 {
			if code, _ := u.SubscriptionUnavailable(ep.Query); code != "" {
				p.Failed = append(p.Failed, gen.FailureEventInfo{Event: es.Event, FailureCode: code})
				continue
			}
		}
		p.Events = append(p.Events, ep)
	}
	switch {
	case len(missing) > 0:
		return nil, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "mandatory IEs are missing", missing...)
	case len(bad) > 0:
		cause := problem.OptionalIEIncorrect
		if mandatoryIE(bad, mandatory) {
			cause = problem.MandatoryIEIncorrect // one cause per answer: the mandatory one
		}
		return nil, problem.New(http.StatusBadRequest, cause,
			"the request asks for what this NWDAF does not provide", bad...)
	}
	return p, nil
}

// prefixed puts the event's path in front of an engine's relative invalidParams.
func prefixed(at string, params []gen.InvalidParam) []gen.InvalidParam {
	out := make([]gen.InvalidParam, 0, len(params))
	for _, p := range params {
		param := at
		if p.Param != "" {
			param += "/" + p.Param
		}
		out = append(out, gen.InvalidParam{Param: param, Reason: p.Reason})
	}
	return out
}

func asPeriod(err error, pe **analytics.PeriodError) bool {
	v, ok := err.(*analytics.PeriodError)
	if ok {
		*pe = v
	}
	return ok
}

// durationSec converts a DurationSec checking the raw integer first: a value whose nanoseconds do
// not fit a time.Duration saturates to the largest Duration (it is longer than any window and is
// refused as such) instead of wrapping to an arbitrary, possibly valid, duration.
func durationSec(v gen.DurationSec) time.Duration {
	if v > math.MaxInt64/int(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	if v < math.MinInt64/int(time.Second) {
		return time.Duration(math.MinInt64)
	}
	return time.Duration(v) * time.Second
}

// queryOf returns the target filters of an event subscription.
func queryOf(es gen.EventSubscription) analytics.Query {
	q := analytics.Query{}
	if es.NfTypes != nil {
		q.NfTypes = *es.NfTypes
	}
	if es.NfInstanceIds != nil {
		q.NfInstanceIDs = *es.NfInstanceIds
	}
	if es.NfSetIds != nil {
		q.NfSetIDs = *es.NfSetIds
	}
	if es.Snssaia != nil {
		q.Snssais = *es.Snssaia
	}
	if es.NsiIdInfos != nil {
		for _, n := range *es.NsiIdInfos {
			q.Snssais = append(q.Snssais, n.Snssai)
		}
	}
	if es.ListOfAnaSubsets != nil {
		q.Subsets = *es.ListOfAnaSubsets
	}
	if es.NsiLevelThrds != nil && len(*es.NsiLevelThrds) == 1 {
		v := (*es.NsiLevelThrds)[0]
		q.LevelThreshold = &v
	}
	q.AnySlice = es.AnySlice != nil && *es.AnySlice
	if es.ExcepRequs != nil {
		for _, ex := range *es.ExcepRequs {
			q.Exceptions = append(q.Exceptions, ex.ExcepId)
		}
	}
	if es.Dnns != nil {
		q.Dnns = append(q.Dnns, *es.Dnns...)
	}
	if es.ExptUeBehav != nil && es.ExptUeBehav.PeriodicTime != nil {
		q.PeriodicTime = durationSec(*es.ExptUeBehav.PeriodicTime)
	}
	if es.NetworkArea != nil && es.NetworkArea.Tais != nil {
		q.Tais = *es.NetworkArea.Tais
	}
	if es.NwPerfRequs != nil {
		for _, r := range *es.NwPerfRequs {
			q.NwPerfTypes = append(q.NwPerfTypes, r.NwPerfType)
		}
	}
	if es.ExtraReportReq != nil && es.ExtraReportReq.MaxObjectNbr != nil {
		q.MaxObjects = *es.ExtraReportReq.MaxObjectNbr
	}
	return q
}

// mandatoryIE reports whether an invalidParams entry is, or lies inside, one of the mandatory IEs
// (TS 29.500 V18.10.0 Table 5.2.7.2-1: MANDATORY_IE_INCORRECT for a semantically incorrect
// mandatory IE, OPTIONAL_IE_INCORRECT for an optional one).
func mandatoryIE(bad []gen.InvalidParam, mandatory []string) bool {
	for _, b := range bad {
		for _, m := range mandatory {
			if b.Param == m || strings.HasPrefix(b.Param, m+"/") {
				return true
			}
		}
	}
	return false
}

// thresholds returns the thresholds of a threshold-based event: nfLoadLvlThds entries with
// exactly one of nfLoadLevel, nfCpuUsage, nfMemoryUsage (NF_LOAD), loadLevelThreshold
// (SLICE_LOAD_LEVEL), or one nsiLevelThrds value (NSI_LOAD_LEVEL: how several values pair with
// the slices is not settled by TS 29.520, so exactly one is served, for every selected slice).
func thresholds(es gen.EventSubscription, re rawEvent, at string) ([]analytics.Threshold, []gen.InvalidParam, []gen.InvalidParam) {
	var out []analytics.Threshold
	var bad, missing []gen.InvalidParam
	switch es.Event {
	case gen.NwdafEventNFLOAD:
		if es.NfLoadLvlThds == nil {
			missing = append(missing, problem.Param(at+"/nfLoadLvlThds", "required for threshold-based reporting"))
			break
		}
		for j, t := range *es.NfLoadLvlThds {
			tat := fmt.Sprintf("%s/nfLoadLvlThds/%d", at, j)
			for _, k := range unsupported(re.thresholds[j], thresholdAttrs) {
				bad = append(bad, problem.Param(tat+"/"+k, "not supported for NF_LOAD"))
			}
			set := 0
			for _, v := range []*int{t.NfLoadLevel, t.NfCpuUsage, t.NfMemoryUsage} {
				if v != nil {
					set++
					if *v < 0 || *v > 100 {
						bad = append(bad, problem.Param(tat, "a percentage between 0 and 100 is required"))
					}
				}
			}
			if set != 1 {
				bad = append(bad, problem.Param(tat, "exactly one of nfLoadLevel, nfCpuUsage, nfMemoryUsage is required"))
				continue
			}
			out = append(out, analytics.Threshold{NfLoadLevel: t.NfLoadLevel, NfCPUUsage: t.NfCpuUsage, NfMemoryUsage: t.NfMemoryUsage})
		}
	case gen.NwdafEventSLICELOADLEVEL:
		if es.LoadLevelThreshold == nil {
			missing = append(missing, problem.Param(at+"/loadLevelThreshold", "required for threshold-based reporting"))
			break
		}
		if v := *es.LoadLevelThreshold; v < 0 || v > 100 {
			bad = append(bad, problem.Param(at+"/loadLevelThreshold", "a load level between 0 and 100 is required"))
		}
		out = append(out, analytics.Threshold{LoadLevel: es.LoadLevelThreshold})
	case gen.NwdafEventNSILOADLEVEL:
		switch {
		case es.NsiLevelThrds == nil:
			missing = append(missing, problem.Param(at+"/nsiLevelThrds", "required for threshold-based reporting"))
		case len(*es.NsiLevelThrds) != 1:
			bad = append(bad, problem.Param(at+"/nsiLevelThrds",
				"exactly one threshold is supported: it applies to every selected slice (the pairing of several thresholds with slices is not settled)"))
		case (*es.NsiLevelThrds)[0] < 0 || (*es.NsiLevelThrds)[0] > 100:
			bad = append(bad, problem.Param(at+"/nsiLevelThrds/0", "a load level between 0 and 100 is required"))
		default:
			v := (*es.NsiLevelThrds)[0]
			out = append(out, analytics.Threshold{LoadLevel: &v})
		}
	default:
		bad = append(bad, problem.Param(at+"/notificationMethod", "threshold-based reporting is not supported for "+string(es.Event)))
	}
	return out, bad, missing
}

// negotiated is what the consumer offers of the features this NWDAF supports with engines (an
// offer that is not hexadecimal was refused before).
func negotiated(offer *string, engines *analytics.Set) features.Set {
	if offer == nil {
		return features.Set{}
	}
	set, err := features.Parse(*offer)
	if err != nil {
		return features.Set{}
	}
	return set.Intersect(engines.SupportedFeatures())
}
