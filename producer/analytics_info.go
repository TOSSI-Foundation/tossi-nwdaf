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
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/extensible"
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
	// SupportedFeaturesGiven: supported-features was in the query (AnalyticsData.suppFeat is
	// then answered, TS 29.520 V18.15.0 Table 5.2.6.2.2-1 and TS 29.500 V18.10.0 clause 6.6.4).
	SupportedFeaturesGiven bool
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
	if f, gated := analytics.RequiredFeature(engine.Event()); gated &&
		!analytics.InfoFeatures(q.SupportedFeatures).Intersect(p.engines.SupportedFeatures()).Has(f) {
		// The feature is not supported for this request (TS 29.500 V18.10.0 clause 6.6.2): the
		// analytics is not provided, answered as for an event-id this NWDAF does not support.
		p.observe(event, "rejected")
		return problemAnswer(problem.New(http.StatusBadRequest, problem.MandatoryQueryParamIncorrect,
			"the requested analytics is not supported for this request: its feature is not in supported-features",
			problem.Param(ParamEventID, fmt.Sprintf("%s: %s (feature %d of Nnwdaf_AnalyticsInfo) not in supported-features",
				ReasonAnalyticsNotSupported, featureName[f], analytics.InfoNumber(f)))))
	}
	query, pd := p.analyticsQuery(engine, q)
	if pd != nil {
		p.observe(event, "rejected")
		return problemAnswer(pd)
	}
	var res analytics.Result
	var err error
	if query.Prediction {
		res, err = engine.(analytics.Predictor).Predict(query)
	} else {
		res, err = engine.Compute(query)
	}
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
	if query.Prediction {
		// The validity period of the predictions (TS 29.520 AnalyticsData NOTE 4).
		start, expiry = res.Valid.Start.UTC(), res.Valid.End.UTC()
	}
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
	if len(res.NwPerf) > 0 {
		data.NwPerfs = &res.NwPerf
	}
	if len(res.Abnormal) > 0 {
		data.AbnorBehavrs = &res.Abnormal
	}
	if q.AnaReq != nil {
		data.AnaMetaInfo = metaInfo(q.AnaReq.AnaMeta, res)
	}
	if query.Features.Has(analytics.FeatureAnalyticsAccuracy) && q.EventFilter != nil && q.EventFilter.AccuReq != nil {
		// Shall be provided when requested (TS 29.520 Table 5.2.6.2.2-1); left out while fewer
		// than minNum predictions were evaluated: the accuracy is not known yet.
		data.AccuInfo = accuracy.AccuracyInfo(p.accuracy, res.Models, q.EventFilter.AccuReq)
	}
	if q.SupportedFeaturesGiven {
		// The features supported for this request, in the AnalyticsInfo numbering; "0" when none.
		set := analytics.InfoNumbering(query.Features).String()
		if set == "" {
			set = "0"
		}
		data.SuppFeat = &set
	}
	p.observe(event, "ok")
	return Answer{Status: http.StatusOK, Body: data}
}

// tgtUeRequired are the events whose request must identify the target UEs in "tgt-ue" (TS 29.520
// V18.15.0 clause 4.3.2.2.2: "it shall provide: 1) identification of target UE(s) ... in the
// "tgt-ue" attribute" for NF_LOAD, NETWORK_PERFORMANCE and ABNORMAL_BEHAVIOUR).
var tgtUeRequired = map[gen.EventId]bool{
	gen.EventIdNFLOAD:             true,
	gen.EventIdNETWORKPERFORMANCE: true,
	gen.EventIdABNORMALBEHAVIOUR:  true,
}

// mandatoryParam reports whether an invalidParams entry belongs to a query parameter that is
// mandatory, or conditional but required, for this request: the event-filter of an engine that
// requires one (analytics.SelectorChecker) and the tgt-ue of tgtUeRequired. TS 29.500 V18.10.0
// Table 5.2.7.2-1 answers a semantically incorrect value of such a parameter with
// MANDATORY_QUERY_PARAM_INCORRECT, of an optional one with OPTIONAL_QUERY_PARAM_INCORRECT.
func mandatoryParam(param string, engine analytics.Engine, event gen.EventId) bool {
	_, filterRequired := engine.(analytics.SelectorChecker)
	switch {
	case param == ParamEventFilter || strings.HasPrefix(param, ParamEventFilter+"/"):
		return filterRequired
	case param == ParamTgtUe || strings.HasPrefix(param, ParamTgtUe+"/"):
		return tgtUeRequired[event]
	}
	return false
}

// analyticsQuery turns the checked parameters into an engine query.
func (p *Producer) analyticsQuery(engine analytics.Engine, q *AnalyticsQuery) (analytics.Query, *gen.ProblemDetails) {
	if q.TgtUe == nil && tgtUeRequired[q.EventID] {
		return analytics.Query{}, problem.New(http.StatusBadRequest, problem.MandatoryQueryParamMissing,
			"tgt-ue is required for "+string(q.EventID),
			problem.Param(ParamTgtUe, "required: identification of the target UEs (anyUe=true)"))
	}
	var bad []gen.InvalidParam
	filters := engine.EventFilters()
	accuracyOn := analytics.InfoFeatures(q.SupportedFeatures).Intersect(p.engines.SupportedFeatures()).Has(analytics.FeatureAnalyticsAccuracy)
	if accuracyOn {
		filters = append(append([]string(nil), filters...), "accuReq")
	}
	for _, k := range unsupportedKeys(q.EventFilterKeys, filters) {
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
	if accuracyOn && q.EventFilter != nil {
		for _, b := range accuracy.CheckReq(q.EventFilter.AccuReq, true) {
			b.Param = strings.TrimSuffix(ParamEventFilter+"/accuReq/"+b.Param, "/")
			bad = append(bad, b)
		}
	}
	// A mandatory target selector missing is reported on its own, with the TS 29.500 cause for a
	// conditional-but-required query parameter: absent, or present without the selector.
	if sc, ok := engine.(analytics.SelectorChecker); ok && len(bad) == 0 {
		if missing := sc.MissingSelector(q.EventFilterAttrs); len(missing) > 0 {
			cause := problem.MandatoryQueryParamIncorrect
			if q.EventFilterAttrs == nil {
				cause = problem.MandatoryQueryParamMissing
			}
			params := make([]gen.InvalidParam, 0, len(missing))
			for _, m := range missing {
				param := ParamEventFilter
				if m.Param != "" {
					param += "/" + m.Param
				}
				params = append(params, gen.InvalidParam{Param: param, Reason: m.Reason})
			}
			return analytics.Query{}, problem.New(http.StatusBadRequest, cause,
				"the event-filter lacks information required for "+string(q.EventID), params...)
		}
	}
	if len(bad) > 0 {
		cause := problem.OptionalQueryParamIncorrect
		for _, b := range bad {
			if mandatoryParam(b.Param, engine, q.EventID) {
				cause = problem.MandatoryQueryParamIncorrect // one cause per answer: the mandatory one
				break
			}
		}
		return analytics.Query{}, problem.New(http.StatusBadRequest, cause,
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
	w, prediction, err := analytics.ResolvePeriod(start, end, p.clock.Now(), p.window, p.instant)
	if err != nil {
		return analytics.Query{}, periodProblem(err, ParamAnaReq)
	}
	if pe, ok := engine.(analytics.Predictor); prediction && (!ok || !pe.Predicts()) {
		return analytics.Query{}, periodProblem(&analytics.PeriodError{
			Reason: "the period is in the future: predictions are not provided for " + string(q.EventID),
		}, ParamAnaReq)
	}
	if h, ok := engine.(analytics.Horizoned); prediction && ok && h.Horizon() > 0 && w.Start.After(p.clock.Now().Add(h.Horizon())) {
		return analytics.Query{}, periodProblem(&analytics.PeriodError{
			Reason: fmt.Sprintf("the period starts beyond the prediction horizon (%s)", h.Horizon()),
		}, ParamAnaReq)
	}
	if !prediction && accuracyOn && q.EventFilter != nil && q.EventFilter.AccuReq != nil {
		return analytics.Query{}, problem.New(http.StatusBadRequest, problem.OptionalQueryParamIncorrect,
			"accuracy information is provided for predictions only",
			problem.Param(ParamEventFilter+"/accuReq", "the analytics target period is not in the future"))
	}
	query.Window, query.Prediction = w, prediction
	// supported-features uses the AnalyticsInfo numbering (TS 29.520 Table 5.2.8-1).
	query.Features = analytics.InfoFeatures(q.SupportedFeatures).Intersect(p.engines.SupportedFeatures())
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
		if f.NetworkArea != nil {
			query.Tais = deref(f.NetworkArea.Tais)
		}
		query.NwPerfTypes = deref(f.NwPerfTypes)
	}
	if pq, ok := engine.(analytics.QueryPredictor); prediction && ok {
		if why := pq.PredictsQuery(query); why != "" {
			return analytics.Query{}, problem.New(http.StatusBadRequest, problem.OptionalQueryParamIncorrect, why,
				problem.Param(ParamEventFilter+"/nwPerfTypes", why))
		}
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
		logger.ProducerLog.Debugf("Nnwdaf_AnalyticsInfo_Request rejected: event-id %q not supported", q.EventID)
		return problem.New(http.StatusBadRequest, problem.MandatoryQueryParamIncorrect,
			"the requested analytics is not supported by this NWDAF",
			problem.Param(ParamEventID, ReasonAnalyticsNotSupported))
	}
	return notImplemented("providing analytics")
}

// featureName names the gated features (Nnwdaf_EventsSubscription numbering) in answers.
var featureName = map[int]string{analytics.FeatureAbnormalBehaviour: "AbnormalBehaviour"}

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
		// Members no Rel-18 schema defines are ignored (TS 29.500 V18.10.0 clauses 6.6.2, 6.6.3).
		value, _ := extensible.Prune([]byte(vs[0]), reflect.TypeOf(jp.into).Elem())
		var keys map[string]json.RawMessage
		if decodeErr := json.Unmarshal(value, jp.into); decodeErr != nil || json.Unmarshal(value, &keys) != nil {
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
		q.SupportedFeatures, q.SupportedFeaturesGiven = set, true
	}

	if len(ids) > 1 || strings.TrimSpace(ids[0]) == "" {
		return nil, problem.New(http.StatusBadRequest, problem.MandatoryQueryParamIncorrect,
			"event-id must be given once and not be empty", problem.Param(ParamEventID, "empty or given more than once"))
	}
	q.EventID = gen.EventId(ids[0])
	return q, nil
}
