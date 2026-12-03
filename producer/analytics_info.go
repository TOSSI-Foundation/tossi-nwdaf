// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package producer

// Nnwdaf_AnalyticsInfo_Request (GET /analytics; TS 29.520 §4.3.2.2, §5.2;
// TS29520_Nnwdaf_AnalyticsInfo.yaml 1.3.5; clause numbers from the Rel-19 text).

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// Query parameters of GET /analytics (YAML :34-69).
const (
	ParamEventID           = "event-id"
	ParamAnaReq            = "ana-req"
	ParamEventFilter       = "event-filter"
	ParamSupportedFeatures = "supported-features"
	ParamTgtUe             = "tgt-ue"
)

// ReasonAnalyticsNotSupported is the invalidParams reason for an event-id this NWDAF does
// not provide.
const ReasonAnalyticsNotSupported = "analytics not supported by this NWDAF"

// AnalyticsQuery is a decoded GET /analytics query.
type AnalyticsQuery struct {
	EventID           gen.EventId
	AnaReq            *gen.EventReportingRequirement
	EventFilter       *gen.EventFilter
	TgtUe             *gen.TargetUeInformation
	SupportedFeatures features.Set
	// The attribute names present in each JSON-encoded parameter, to reject the ones the
	// engine does not support rather than ignore them.
	AnaReqKeys, EventFilterKeys, TgtUeKeys []string
	// EventFilterAttrs is the event-filter by attribute as received, for the engine's value
	// checks (analytics.Checker); nil without an event-filter.
	EventFilterAttrs map[string]json.RawMessage
}

// Answer is the response to send: Problem, or Status with Body (nil for 204) and, for a
// created subscription, Location.
type Answer struct {
	Status   int
	Body     any
	Location string
	Problem  *gen.ProblemDetails
}

func problemAnswer(pd *gen.ProblemDetails) Answer {
	return Answer{Status: *pd.Status, Problem: pd}
}

// Analytics handles Nnwdaf_AnalyticsInfo_Request. Requests for analytics no engine
// provides get the answers of GetAnalytics. For an engine's analytics:
//   - 400 OPTIONAL_QUERY_PARAM_INCORRECT for an event-filter, ana-req or tgt-ue attribute the
//     engine does not support (it is never silently ignored), for a tgt-ue other than any
//     UE (UE-level analytics are out of scope), and for an analytics target period this
//     NWDAF does not serve (a future one: statistics only);
//   - 400 BOTH_STAT_PRED_NOT_ALLOWED for a period spanning the past and the future;
//   - 500 UNAVAILABLE_DATA when no input covers the period;
//   - 204 when inputs exist but no entry matches the filters ("the requested NWDAF
//     Analytics data does not exist");
//   - 200 AnalyticsData otherwise: start/expiry = the period the statistics apply to,
//     timeStampGen = now, the info list of the event, and anaMetaInfo if ana-req.anaMeta
//     asks for NUM_OF_SAMPLES and/or DATA_WINDOW.
func (p *Producer) Analytics(rawQuery string) Answer {
	q, pd := ParseAnalyticsQuery(rawQuery)
	if pd != nil {
		return problemAnswer(pd)
	}
	engine := p.engines.ByID(q.EventID)
	if engine == nil {
		phase1 := p.GetAnalytics(rawQuery)
		if phase1 == nil {
			phase1 = notImplemented("providing analytics")
		}
		return problemAnswer(phase1)
	}
	event := string(q.EventID)
	query, pd := p.analyticsQuery(engine, q)
	if pd != nil {
		p.observe(event, "rejected")
		return problemAnswer(pd)
	}
	res, err := engine.Compute(query)
	switch {
	case errors.Is(err, analytics.ErrUnavailable):
		p.observe(event, "unavailable")
		return problemAnswer(problem.New(http.StatusInternalServerError, problem.UnavailableData,
			"no input data covers the analytics target period"))
	case err != nil:
		p.observe(event, "error")
		return problemAnswer(problem.New(http.StatusInternalServerError, problem.SystemFailure, err.Error()))
	case res.Empty():
		p.observe(event, "no_content")
		return Answer{Status: http.StatusNoContent}
	}
	now := p.clock.Now().UTC()
	start, expiry := query.Window.Start.UTC(), query.Window.End.UTC()
	data := gen.AnalyticsData{Start: &start, Expiry: &expiry, TimeStampGen: &now}
	if len(res.NfLoad) > 0 {
		data.NfLoadLevelInfos = &res.NfLoad
	}
	if len(res.Slices) > 0 {
		data.SliceLoadLevelInfos = &res.Slices
	}
	if len(res.Nsi) > 0 {
		data.NsiLoadLevelInfos = &res.Nsi
	}
	if q.AnaReq != nil {
		data.AnaMetaInfo = metaInfo(q.AnaReq.AnaMeta, res)
	}
	p.observe(event, "ok")
	return Answer{Status: http.StatusOK, Body: data}
}

// analyticsQuery turns the checked parameters into an engine query.
func (p *Producer) analyticsQuery(engine analytics.Engine, q *AnalyticsQuery) (analytics.Query, *gen.ProblemDetails) {
	var bad []gen.InvalidParam
	for _, k := range unsupportedKeys(q.EventFilterKeys, engine.EventFilters()) {
		bad = append(bad, problem.Param(ParamEventFilter+"/"+k, "not supported for "+string(q.EventID)))
	}
	for _, k := range unsupportedKeys(q.AnaReqKeys, supportedAnaReq) {
		bad = append(bad, problem.Param(ParamAnaReq+"/"+k, "not supported by this NWDAF"))
	}
	if q.TgtUe != nil && !anyUEOnly(q.TgtUe, q.TgtUeKeys) {
		bad = append(bad, problem.Param(ParamTgtUe, "only anyUe is supported: UE-level analytics are not provided"))
	}
	if checker, ok := engine.(analytics.Checker); ok && len(bad) == 0 {
		for _, p := range checker.CheckEventFilter(q.EventFilterAttrs) {
			param := ParamEventFilter
			if p.Param != "" {
				param += "/" + p.Param
			}
			bad = append(bad, gen.InvalidParam{Param: param, Reason: p.Reason})
		}
	}
	if len(bad) > 0 {
		return analytics.Query{}, problem.New(http.StatusBadRequest, problem.OptionalQueryParamIncorrect,
			"the request asks for what this NWDAF does not provide", bad...)
	}
	var start, end *time.Time
	query := analytics.Query{}
	if q.AnaReq != nil {
		start, end = q.AnaReq.StartTs, q.AnaReq.EndTs
		if q.AnaReq.MaxObjectNbr != nil {
			query.MaxObjects = *q.AnaReq.MaxObjectNbr
		}
	}
	w, err := analytics.TargetPeriod(start, end, p.clock.Now(), p.window, p.instant)
	if err != nil {
		return analytics.Query{}, periodProblem(err, ParamAnaReq)
	}
	query.Window = w
	if f := q.EventFilter; f != nil {
		query.NfTypes = deref(f.NfTypes)
		query.NfInstanceIDs = deref(f.NfInstanceIds)
		query.NfSetIDs = deref(f.NfSetIds)
		query.Snssais = deref(f.Snssais)
		for _, n := range deref(f.NsiIdInfos) {
			query.Snssais = append(query.Snssais, n.Snssai)
		}
		query.AnySlice = f.AnySlice != nil && *f.AnySlice
		query.Subsets = deref(f.ListOfAnaSubsets)
	}
	return query, nil
}

// supportedAnaReq are the EventReportingRequirement attributes this NWDAF honours.
var supportedAnaReq = []string{"startTs", "endTs", "anaMeta", "maxObjectNbr"}

func unsupportedKeys(present, supported []string) []string {
	var out []string
	for _, k := range present {
		ok := false
		for _, s := range supported {
			ok = ok || k == s
		}
		if !ok {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func anyUEOnly(t *gen.TargetUeInformation, keys []string) bool {
	return len(keys) == 1 && keys[0] == "anyUe" && t.AnyUe != nil && *t.AnyUe
}

func deref[T any](p *[]T) []T {
	if p == nil {
		return nil
	}
	return *p
}

// periodProblem maps an analytics target period error to its ProblemDetails.
func periodProblem(err error, param string) *gen.ProblemDetails {
	var pe *analytics.PeriodError
	if errors.As(err, &pe) && pe.Cause == problem.BothStatPredNotAllowed {
		return problem.New(http.StatusBadRequest, problem.BothStatPredNotAllowed, pe.Reason, problem.Param(param, pe.Reason))
	}
	return problem.New(http.StatusBadRequest, problem.OptionalQueryParamIncorrect, err.Error(), problem.Param(param, err.Error()))
}

// metaInfo returns the analytics metadata asked for (NUM_OF_SAMPLES, DATA_WINDOW), or nil.
func metaInfo(asked *[]gen.AnalyticsMetadata, res analytics.Result) *gen.AnalyticsMetadataInfo {
	if asked == nil {
		return nil
	}
	var info gen.AnalyticsMetadataInfo
	set := false
	for _, a := range *asked {
		switch a {
		case gen.NUMOFSAMPLES:
			n := res.Samples
			info.NumSamples, set = &n, true
		case gen.DATAWINDOW:
			if !res.DataWindow.Start.IsZero() {
				start, stop := res.DataWindow.Start.UTC(), res.DataWindow.End.UTC()
				info.DataWindow, set = &gen.TimeWindow{StartTime: start, StopTime: stop}, true
			}
		}
	}
	if !set {
		return nil
	}
	return &info
}

// GetAnalytics handles Nnwdaf_AnalyticsInfo_Request. rawQuery is the request's query
// string as received. It returns the error to send; there always is one:
//   - 400 MANDATORY_QUERY_PARAM_MISSING without event-id;
//   - 400 INVALID_MSG_FORMAT for a query that is not valid URL encoding, or for ana-req,
//     event-filter or tgt-ue that is not the JSON encoding of its type (the YAML gives
//     them "content: application/json"; OPTIONAL_QUERY_PARAM_INCORRECT is for
//     semantically incorrect values);
//   - 400 OPTIONAL_QUERY_PARAM_INCORRECT for supported-features that is not hexadecimal;
//   - 400 MANDATORY_QUERY_PARAM_INCORRECT for an empty event-id, and for an analytics the
//     registry does not support (with analytics.None, every one). The
//     alternative, 204 "the requested NWDAF Analytics data does not exist"
//     (§4.3.2.2), would hide from the consumer that this NWDAF never provides the
//     analytics.
//
// A parameter given more than once is incorrect (each is a single value in the YAML).
// Unknown parameters are ignored, as TS 29.500 §5.2.9 allows for GET.
func (p *Producer) GetAnalytics(rawQuery string) *gen.ProblemDetails {
	q, pd := ParseAnalyticsQuery(rawQuery)
	if pd != nil {
		return pd
	}
	if !p.registry.SupportsAnalytics(q.EventID) {
		logger.ProducerLog.Debugw("Nnwdaf_AnalyticsInfo_Request rejected not supported", "event_id", q.EventID)
		return problem.New(http.StatusBadRequest, problem.MandatoryQueryParamIncorrect,
			"the requested analytics is not supported by this NWDAF",
			problem.Param(ParamEventID, ReasonAnalyticsNotSupported))
	}
	return notImplemented("providing analytics")
}

// ParseAnalyticsQuery decodes and checks the GET /analytics query; see GetAnalytics for
// the errors.
func ParseAnalyticsQuery(rawQuery string) (*AnalyticsQuery, *gen.ProblemDetails) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the query string is not valid URL encoding")
	}
	ids, ok := values[ParamEventID]
	if !ok {
		return nil, problem.New(http.StatusBadRequest, problem.MandatoryQueryParamMissing, "event-id is missing",
			problem.Param(ParamEventID, "missing"))
	}

	q := &AnalyticsQuery{}
	var format []gen.InvalidParam
	for _, jp := range []struct {
		name string
		into any
	}{
		{ParamAnaReq, &gen.EventReportingRequirement{}},
		{ParamEventFilter, &gen.EventFilter{}},
		{ParamTgtUe, &gen.TargetUeInformation{}},
	} {
		vs, present := values[jp.name]
		switch {
		case !present:
			continue
		case len(vs) > 1:
			format = append(format, problem.Param(jp.name, "given more than once"))
			continue
		}
		var keys map[string]json.RawMessage
		if decodeErr := json.Unmarshal([]byte(vs[0]), jp.into); decodeErr != nil || json.Unmarshal([]byte(vs[0]), &keys) != nil {
			format = append(format, problem.Param(jp.name, "not a JSON-encoded value of the parameter's type"))
			continue
		}
		names := make([]string, 0, len(keys))
		for k := range keys {
			names = append(names, k)
		}
		sort.Strings(names)
		switch jp.name {
		case ParamAnaReq:
			q.AnaReqKeys = names
		case ParamEventFilter:
			q.EventFilterKeys, q.EventFilterAttrs = names, keys
		case ParamTgtUe:
			q.TgtUeKeys = names
		}
		switch v := jp.into.(type) {
		case *gen.EventReportingRequirement:
			q.AnaReq = v
		case *gen.EventFilter:
			q.EventFilter = v
		case *gen.TargetUeInformation:
			q.TgtUe = v
		}
	}
	if len(format) > 0 {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat,
			"JSON-encoded query parameters are malformed", format...)
	}

	if vs, present := values[ParamSupportedFeatures]; present {
		var set features.Set
		if len(vs) == 1 {
			set, err = features.Parse(vs[0])
		}
		if len(vs) > 1 || err != nil {
			return nil, problem.New(http.StatusBadRequest, problem.OptionalQueryParamIncorrect,
				"supported-features is not a hexadecimal supportedFeatures value",
				problem.Param(ParamSupportedFeatures, "not hexadecimal, or given more than once"))
		}
		q.SupportedFeatures = set
	}

	if len(ids) > 1 || strings.TrimSpace(ids[0]) == "" {
		return nil, problem.New(http.StatusBadRequest, problem.MandatoryQueryParamIncorrect,
			"event-id must be given once and not be empty", problem.Param(ParamEventID, "empty or given more than once"))
	}
	q.EventID = gen.EventId(ids[0])
	return q, nil
}
