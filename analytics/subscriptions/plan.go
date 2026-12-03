// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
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
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

// Attributes honoured besides the engine's own target filters (Engine.Filters). Any other
// attribute present in a request is rejected (400 OPTIONAL_IE_INCORRECT), never ignored.
var (
	commonEventAttrs = []string{"event", "notificationMethod", "repetitionPeriod", "extraReportReq"}
	evtReqAttrs      = []string{"immRep", "notifMethod", "maxReportNbr", "monDur", "repPeriod"}
	extraReportAttrs = []string{"anaMeta", "maxObjectNbr", "startTs", "endTs"}
	thresholdAttrs   = []string{"nfLoadLevel", "nfCpuUsage", "nfMemoryUsage"}
	topLevelAttrs    = []string{"eventSubscriptions", "evtReq", "notificationURI", "notifCorrId", "supportedFeatures"}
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
//   - OPTIONAL_IE_INCORRECT for an attribute it does not support (the engines' targets,
//     thresholds and reporting options only), a repetitionPeriod below minPeriod,
//     a threshold-based event without its thresholds' valid shape, or any fixed analytics
//     target period (extraReportReq startTs/endTs: a subscription reports each period as
//     it ends);
//   - MANDATORY_IE_MISSING for a threshold-based event without thresholds (TS 29.520: the
//     thresholds "shall be supplied");
//   - BOTH_STAT_PRED_NOT_ALLOWED for a period spanning the past and the future.
//
// Events no engine provides are listed in Plan.Failed; the caller rejects a request in
// which every event is such.
func Build(raw []byte, engines *analytics.Set, now time.Time, minPeriod time.Duration) (*Plan, *gen.ProblemDetails) {
	var req gen.NnwdafEventsSubscription
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, err.Error())
	}
	rr, err := decodeRaw(raw)
	if err != nil || len(rr.events) != len(req.EventSubscriptions) {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the request body could not be decoded")
	}
	p := &Plan{Request: req}
	var bad, missing []gen.InvalidParam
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
				bad = append(bad, problem.Param("/evtReq/notifMethod", "not supported by this NWDAF"))
			}
		}
		if er.RepPeriod != nil {
			defaultPeriod = time.Duration(*er.RepPeriod) * time.Second
		}
	}

	for i, es := range req.EventSubscriptions {
		at := fmt.Sprintf("/eventSubscriptions/%d", i)
		engine := engines.ByEvent(es.Event)
		if engine == nil {
			p.Failed = append(p.Failed, gen.FailureEventInfo{Event: es.Event, FailureCode: gen.NwdafFailureCodeOTHER})
			continue
		}
		re := rr.events[i]
		unknown := unsupported(re.attrs, commonEventAttrs, engine.Filters())
		for _, k := range unknown {
			bad = append(bad, problem.Param(at+"/"+k, "not supported for "+string(es.Event)))
		}
		for _, k := range unsupported(re.extra, extraReportAttrs) {
			bad = append(bad, problem.Param(at+"/extraReportReq/"+k, "not supported by this NWDAF"))
		}
		ep := EventPlan{Index: i, Sub: es, Engine: engine, Query: queryOf(es)}
		if x := es.ExtraReportReq; x != nil {
			ep.AnaMeta = x.AnaMeta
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
		method := es.NotificationMethod
		periodic := (method != nil && *method == gen.NotificationMethodPERIODIC) || (method == nil && defaultPeriodic)
		if checker, ok := engine.(analytics.Checker); ok && len(unknown) == 0 {
			cbad, cmissing := checker.CheckSubscription(re.attrs, periodic)
			bad, missing = append(bad, prefixed(at, cbad)...), append(missing, prefixed(at, cmissing)...)
		}
		switch {
		case periodic:
			ep.Periodic = true
			ep.Period = defaultPeriod
			if es.RepetitionPeriod != nil {
				ep.Period = time.Duration(*es.RepetitionPeriod) * time.Second
			}
			if ep.Period < minPeriod {
				bad = append(bad, problem.Param(at+"/repetitionPeriod", fmt.Sprintf("below the minimum of %s", minPeriod)))
			}
		default: // THRESHOLD, the default
			th, tbad, tmissing := thresholds(es, re, at)
			ep.Thresholds = th
			bad, missing = append(bad, tbad...), append(missing, tmissing...)
		}
		p.Events = append(p.Events, ep)
	}
	switch {
	case len(missing) > 0:
		return nil, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "mandatory IEs are missing", missing...)
	case len(bad) > 0:
		return nil, problem.New(http.StatusBadRequest, problem.OptionalIEIncorrect,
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
	if es.ExtraReportReq != nil && es.ExtraReportReq.MaxObjectNbr != nil {
		q.MaxObjects = *es.ExtraReportReq.MaxObjectNbr
	}
	return q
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
