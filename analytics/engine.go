// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package analytics

import (
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// The engines compute statistics on demand from the collected data, and, when they implement
// Predictor, predictions for a future analytics target period from the historical aggregates
// (analytics/forecast). An engine never invents data: a value without input is left out of the
// result, and a request no input covers is ErrUnavailable.

// ErrUnavailable: the input data for the requested analytics target period does not exist
// (TS 29.520: 500 UNAVAILABLE_DATA for past statistics without data).
var ErrUnavailable = errors.New("analytics input data unavailable")

// Window is an analytics target period, both ends inclusive.
type Window struct {
	Start, End time.Time
}

// Contains reports whether t is in the window.
func (w Window) Contains(t time.Time) bool { return !t.Before(w.Start) && !t.After(w.End) }

// Query is what an engine computes for: the target period and the target filters of the
// request (TS 29.520 EventFilter / EventSubscription), already checked against EventFilters() /
// Filters().
type Query struct {
	Window        Window
	NfTypes       []gen.NFType
	NfInstanceIDs []string
	NfSetIDs      []string
	Snssais       []gen.Snssai
	AnySlice      bool
	// Tais is the area of interest as tracking areas (networkArea.tais, NETWORK_PERFORMANCE),
	// NwPerfTypes the network performance types asked for (nwPerfTypes; nwPerfRequs nwPerfType).
	Tais        []gen.Tai
	NwPerfTypes []gen.NetworkPerfType
	// Subsets are the analytics subsets asked for (listOfAnaSubsets), already checked by the
	// engine (Checker); empty: none.
	Subsets []gen.AnalyticsSubset
	// LevelThreshold is the load level threshold a result is compared with when the
	// EXCEED_LOAD_LEVEL_THR_IND subset is asked for (NSI_LOAD_LEVEL nsiLevelThrds); nil: none.
	LevelThreshold *int
	// MaxObjects bounds the number of entries (EventReportingRequirement.maxObjectNbr); 0: no
	// bound.
	MaxObjects int
	// Exceptions are the exception IDs asked for (ABNORMAL_BEHAVIOUR excepRequs), Dnns the DNNs
	// (dnns), PeriodicTime the consumer's expected periodic time (exptUeBehav.periodicTime; 0:
	// absent).
	Exceptions   []gen.ExceptionId
	Dnns         []string
	PeriodicTime time.Duration
	// Prediction marks a future Window: the engine must be a Predictor.
	Prediction bool
	// Features are the supportedFeatures negotiated with the consumer (TS 29.520 clause 5.1.8):
	// attributes that belong to an optional feature are given only when it is negotiated.
	Features features.Set
}

// Provenance says where one input of a result came from.
type Provenance struct {
	Subject   string // NF instance ID, or S-NSSAI
	Input     string // for example "nf.load", "nf.status", "nf.resource.cpu.usage"
	Collector string
	Basis     observation.Basis
	Samples   int
	From, To  time.Time // source times of the first and last sample used
	Quality   observation.Quality
	Note      string // why an input is missing or limited
}

// Result is an engine's answer. Exactly one of the info lists is set, by event.
type Result struct {
	NfLoad []gen.NfLoadLevelInformation
	Slices []gen.SliceLoadLevelInformation
	Nsi    []gen.NsiLoadLevelInfo
	NwPerf []gen.NetworkPerfInfo
	// Samples is the number of input samples used (AnalyticsMetadataInfo.numSamples), and
	// DataWindow the span of their source times (AnalyticsMetadataInfo.dataWindow).
	Samples    int
	DataWindow Window
	Provenance []Provenance
	// Valid is, for a prediction, the period the predictions apply to: a subset of the requested
	// period (TS 23.288 clause 6.1.3 NOTE 11). Zero for statistics.
	Valid Window
	// Abnormal is ABNORMAL_BEHAVIOUR in its aggregate any-UE form (analytics/abnormal).
	Abnormal []gen.AbnormalBehaviour
	// Models are the forecast models a prediction used (one per series and value), for the
	// analytics accuracy information (TS 29.520 AccuracyInfo); empty for statistics.
	Models []ModelRef
}

// ModelRef names a forecast model a prediction used: its model key, model ID and how far ahead
// it reached.
type ModelRef struct {
	Key, Model string
	Horizon    time.Duration
}

// Empty reports whether the result has no entries ("the requested analytics data does not
// exist").
func (r Result) Empty() bool {
	return len(r.NfLoad) == 0 && len(r.Slices) == 0 && len(r.Nsi) == 0 && len(r.NwPerf) == 0 && len(r.Abnormal) == 0
}

// Threshold is one consumer threshold of a threshold-based subscription, and Crossing an
// entry whose value reached it.
type Threshold struct {
	// NF_LOAD (ThresholdLevel): at most one of the three is set per threshold.
	NfLoadLevel, NfCPUUsage, NfMemoryUsage *int
	// SLICE_LOAD_LEVEL (loadLevelThreshold), NSI_LOAD_LEVEL (nsiLevelThrds).
	LoadLevel *int
}

// Engine computes one analytics.
type Engine interface {
	// Event is the Nnwdaf_EventsSubscription analytics event, EventID the
	// Nnwdaf_AnalyticsInfo one (they differ for slice load: SLICE_LOAD_LEVEL and
	// LOAD_LEVEL_INFORMATION).
	Event() gen.NwdafEvent
	EventID() gen.EventId
	// Filters lists the EventSubscription attributes (JSON names) the engine supports in a
	// Nnwdaf_EventsSubscription subscription, EventFilters the EventFilter attributes it supports
	// in a Nnwdaf_AnalyticsInfo event-filter. TS 29.520 defines different sets (snssais in
	// EventFilter, snssaia and the thresholds in EventSubscription); a request with any other
	// target attribute is rejected, not ignored.
	Filters() []string
	EventFilters() []string
	// Compute returns the statistics for q; ErrUnavailable when no input covers q.Window.
	Compute(q Query) (Result, error)
	// Crossed returns the entries of r whose value reached t, each with a key that
	// identifies the entry and the threshold (for edge detection by the notifier).
	Crossed(r Result, t Threshold) []Crossing
}

// Predictor is implemented by an engine that provides predictions: Predict answers a Query with
// Prediction set (its Window in the future) and sets Result.Valid.
type Predictor interface {
	// Predicts reports whether predictions are enabled (an engine built without a forecast
	// source answers future periods as before: not provided).
	Predicts() bool
	Predict(q Query) (Result, error)
}

// QueryPredictor is implemented by a Predictor that predicts some of its queries only (by
// their content, such as the NETWORK_PERFORMANCE types): PredictsQuery returns why q is not
// predicted, "" when it is. A refused prediction request is a client error, not a failure.
type QueryPredictor interface {
	PredictsQuery(q Query) string
}

// Horizoned is implemented by a Predictor with a prediction horizon: a target period that starts
// beyond now + Horizon is refused (400) instead of computed.
type Horizoned interface {
	Horizon() time.Duration
}

// Feature numbers of Nnwdaf_EventsSubscription (TS 29.520 Table 5.1.8-1) this NWDAF supports.
// Query.Features is always in this numbering; Nnwdaf_AnalyticsInfo numbers the same features
// differently (Table 5.2.8-1), see InfoFeatures.
const (
	FeatureNfLoad             = 7
	FeatureNetworkPerformance = 8
	FeatureNsiLoad            = 9
	FeatureEneNA              = 11
	FeatureNsiLoadExt         = 14
	// FeatureAnalyticsAccuracy: EventsSubscription 47, AnalyticsInfo 36 (TS 29.520 Tables 5.1.8-1
	// and 5.2.8-1; numbers checked in V19.8.0, where the tables carry them).
	FeatureAnalyticsAccuracy = 47
	// FeatureAbnormalBehaviour (EventsSubscription 5, AnalyticsInfo 6, TS 29.520 V18.15.0 Tables
	// 5.1.8-1 and 5.2.8-1) is supported only when the ABNORMAL_BEHAVIOUR engine is configured
	// (Set.SupportedFeatures, FeaturesFor), and the event is served only for a resource or request
	// that negotiated it (RequiredFeature). EnAbnormalBehaviour is not implemented and never
	// supported.
	FeatureAbnormalBehaviour = 5
	// InfoFeatureAbnormalBehaviour is AbnormalBehaviour in the Nnwdaf_AnalyticsInfo numbering.
	InfoFeatureAbnormalBehaviour = 6
)

// gatedEvents are the events served only when their feature (Nnwdaf_EventsSubscription numbering)
// is supported for the resource or request: TS 29.520 V18.15.0 clauses 4.2.2.2.2 and 4.3.2.2.2 ("if
// the feature "AbnormalBehaviour" is supported and the event is "ABNORMAL_BEHAVIOUR""), TS 29.500
// V18.10.0 clause 6.6.2 ("such procedures shall only be applied if the corresponding feature is
// supported"). The other events keep their earlier behaviour (served without negotiation).
var gatedEvents = map[gen.NwdafEvent]int{
	gen.NwdafEventABNORMALBEHAVIOUR: FeatureAbnormalBehaviour,
}

// RequiredFeature returns the feature (Nnwdaf_EventsSubscription numbering) without which ev is
// not served, and whether there is one.
func RequiredFeature(ev gen.NwdafEvent) (int, bool) {
	f, ok := gatedEvents[ev]
	return f, ok
}

// FeaturesFor returns the features this NWDAF supports (Nnwdaf_EventsSubscription numbering) when
// it provides the given events: SupportedFeatures, plus the feature of each gated event provided.
func FeaturesFor(events ...gen.NwdafEvent) features.Set {
	numbers := []int{FeatureNfLoad, FeatureNetworkPerformance, FeatureNsiLoad, FeatureEneNA, FeatureNsiLoadExt, FeatureAnalyticsAccuracy}
	for _, ev := range events {
		if f, ok := gatedEvents[ev]; ok {
			numbers = append(numbers, f)
		}
	}
	return features.Of(numbers...)
}

// InfoNumber returns the Nnwdaf_AnalyticsInfo number of feature f (Nnwdaf_EventsSubscription
// numbering), 0 when it has none.
func InfoNumber(f int) int {
	for n, es := range infoFeatures {
		if es == f {
			return n
		}
	}
	return 0
}

// InfoNumbering returns the Nnwdaf_AnalyticsInfo numbering (TS 29.520 Table 5.2.8-1) of a set in
// the Nnwdaf_EventsSubscription numbering; features without an AnalyticsInfo number are left out.
func InfoNumbering(es features.Set) features.Set {
	var out []int
	for n, f := range infoFeatures {
		if es.Has(f) {
			out = append(out, n)
		}
	}
	return features.Of(out...)
}

// infoFeatures maps the Nnwdaf_AnalyticsInfo feature numbers (TS 29.520 Table 5.2.8-1) of the
// supported features to their Nnwdaf_EventsSubscription numbers.
var infoFeatures = map[int]int{
	3:                            FeatureNetworkPerformance,
	8:                            FeatureNfLoad,
	9:                            FeatureNsiLoad,
	10:                           FeatureEneNA,
	13:                           FeatureNsiLoadExt,
	InfoFeatureAbnormalBehaviour: FeatureAbnormalBehaviour,
	36:                           FeatureAnalyticsAccuracy,
}

// InfoFeatures returns the supported features of an Nnwdaf_AnalyticsInfo supported-features
// value, in the Nnwdaf_EventsSubscription numbering of Query.Features.
func InfoFeatures(info features.Set) features.Set {
	var out []int
	for n, f := range infoFeatures {
		if info.Has(n) {
			out = append(out, f)
		}
	}
	return features.Of(out...)
}

// SupportedFeatures is what this NWDAF supports of the TS 29.520 features whatever engines are
// configured (the gated features are added by Set.SupportedFeatures).
func SupportedFeatures() features.Set {
	return features.Of(FeatureNfLoad, FeatureNetworkPerformance, FeatureNsiLoad, FeatureEneNA, FeatureNsiLoadExt,
		FeatureAnalyticsAccuracy)
}

// Checker is implemented by an engine that checks the values of the target attributes it
// accepts, beyond their presence (Filters, EventFilters). attrs are the attributes of the
// AnalyticsInfo event-filter (nil without one) or of the EventSubscription, by JSON name, as
// received. The params returned are relative to that object ("nsiIdInfos/0/nsiIds"; "" for the
// object itself); the caller adds its path. A value it refuses is answered 400, never ignored.
type Checker interface {
	CheckEventFilter(attrs map[string]json.RawMessage) []gen.InvalidParam
	// CheckSubscription returns the attributes refused and the mandatory ones missing; periodic
	// is a PERIODIC event (otherwise THRESHOLD).
	CheckSubscription(attrs map[string]json.RawMessage, periodic bool) (bad, missing []gen.InvalidParam)
}

// MandatoryIEs is implemented by an engine to name the EventSubscription attributes that TS 29.520
// V18.15.0 clause 4.2.2.2.2 makes mandatory for its event ("shall provide"), for a periodic or a
// threshold-based event (periodic false). The subscription plan answers a semantically incorrect
// value of one of them, or of "event" and of "repetitionPeriod" of a PERIODIC event, with
// MANDATORY_IE_INCORRECT, and of any other attribute with OPTIONAL_IE_INCORRECT (TS 29.500
// V18.10.0 Table 5.2.7.2-1). An attribute that is one of several alternatives ("snssais" or
// "anySlice") is listed with the others.
type MandatoryIEs interface {
	MandatoryIEs(periodic bool) []string
}

// Activator is implemented by an engine that keeps state per subscription (TOO_FREQUENT_SERVICE_ACCESS:
// the Periodic Time of each DNN). The subscription manager calls Activate for every event of the
// engine when a subscription is created, updated or loaded, and the release function when it ends.
// bad names the attribute that conflicts with the state of this NWDAF (relative to the
// EventSubscription), answered 400 OPTIONAL_IE_INCORRECT.
type Activator interface {
	Activate(q Query) (release func(), bad *gen.InvalidParam)
}

// Holder is an Activator that can also take whatever part of q the current state allows, skipping
// what conflicts; it never fails. The subscription manager holds the new request this way while an
// update gives back the old state, so the state both requests share (for TOO_FREQUENT_SERVICE_ACCESS
// the Periodic Time of a DNN that keeps its T) never drops to no user in between and its open
// windows keep their data.
type Holder interface {
	Hold(q Query) (release func())
}

// Replacer is an Activator that can tell, without changing its state, whether the state of next
// could be taken once the same subscription gives back the state of prev (what it holds now:
// its references count as its own). The subscription manager runs it before an update's store
// write, and changes the state only after the write succeeded, so a refused or failed update
// leaves the old state and its data untouched. ok is false when this instance cannot run the dry
// run; index is the position in next of the query that cannot be served; bad is nil when next can
// be taken.
type Replacer interface {
	CanReplace(prev, next []Query) (ok bool, index int, bad *gen.InvalidParam)
}

// Unavailable is implemented by an engine that can receive a valid subscription event it cannot serve
// with the inputs given (an optional input absent or unusable, or a capability restriction): it
// returns the NwdafFailureCode for failEventReports (TS 29.520 V18.15.0 clause 4.2.2.2.2) and a
// human-readable reason, "" when the event is served.
type Unavailable interface {
	SubscriptionUnavailable(q Query) (gen.NwdafFailureCode, string)
}

// SelectorChecker is implemented by an engine whose AnalyticsInfo request must name its target in
// the event-filter (TS 29.520 EventFilter NOTE 1: LOAD_LEVEL_INFORMATION needs "snssais" or
// "anySlice" set to true, NSI_LOAD_LEVEL "nsiIdInfos" or "anySlice" set to true; TS 23.288
// V18.13.0 clause 6.3.1: the consumer "shall indicate ... Analytics Filter Information: S-NSSAI").
// attrs are the event-filter attributes (nil without one). It returns the selector missing, with
// a reason; empty when the target is named. The producer answers 400
// MANDATORY_QUERY_PARAM_MISSING without an event-filter and MANDATORY_QUERY_PARAM_INCORRECT with
// one that names no target (TS 29.500 Table 5.2.7.2-1).
type SelectorChecker interface {
	MissingSelector(attrs map[string]json.RawMessage) []gen.InvalidParam
}

// Crossing is one entry that reached a threshold.
type Crossing struct {
	Key     string
	NfLoad  *gen.NfLoadLevelInformation
	Slice   *gen.SliceLoadLevelInformation
	Nsi     *gen.NsiLoadLevelInfo
	Snssais []gen.Snssai
}

// Set is the registry of the configured engines; it implements Registry.
type Set struct {
	byEvent map[gen.NwdafEvent]Engine
	byID    map[gen.EventId]Engine
}

// NewSet registers engines; later ones replace earlier ones for the same event.
func NewSet(engines ...Engine) *Set {
	s := &Set{byEvent: map[gen.NwdafEvent]Engine{}, byID: map[gen.EventId]Engine{}}
	for _, e := range engines {
		s.byEvent[e.Event()] = e
		s.byID[e.EventID()] = e
	}
	return s
}

// SupportedFeatures is what this NWDAF supports of the TS 29.520 features with these engines
// (Nnwdaf_EventsSubscription numbering): FeaturesFor the events provided.
func (s *Set) SupportedFeatures() features.Set {
	if s == nil {
		return FeaturesFor()
	}
	return FeaturesFor(s.Events()...)
}

func (s *Set) SupportsEvent(ev gen.NwdafEvent) bool  { return s.ByEvent(ev) != nil }
func (s *Set) SupportsAnalytics(id gen.EventId) bool { return s.ByID(id) != nil }

// ByEvent returns the engine of an Nnwdaf_EventsSubscription event, or nil.
func (s *Set) ByEvent(ev gen.NwdafEvent) Engine {
	if s == nil {
		return nil
	}
	return s.byEvent[ev]
}

// ByID returns the engine of an Nnwdaf_AnalyticsInfo event-id, or nil.
func (s *Set) ByID(id gen.EventId) Engine {
	if s == nil {
		return nil
	}
	return s.byID[id]
}

// Events and EventIDs list the supported analytics (NRF nwdafInfo), sorted.
func (s *Set) Events() []gen.NwdafEvent {
	out := make([]gen.NwdafEvent, 0, len(s.byEvent))
	for ev := range s.byEvent {
		out = append(out, ev)
	}
	slices.Sort(out)
	return out
}

func (s *Set) EventIDs() []gen.EventId {
	out := make([]gen.EventId, 0, len(s.byID))
	for id := range s.byID {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// PeriodError says why an analytics target period cannot be served.
type PeriodError struct {
	// Cause is the TS 29.520 cause: BOTH_STAT_PRED_NOT_ALLOWED, or "" for a period this
	// NWDAF does not serve (predictions, an inverted period).
	Cause  string
	Reason string
}

func (e *PeriodError) Error() string { return e.Reason }

// TargetPeriod resolves an analytics target period (EventReportingRequirement startTs and
// endTs) for statistics (TS 29.520 V19.8.0 text):
//   - neither given: the most recent defaultWindow, ending now (an implementation choice:
//     the specification starts the period now, with no end, which only predictions could
//     serve);
//   - both in the past (end ≤ now): that period; start == end asks for that instant, served
//     from the samples of the instant tolerance before it;
//   - start in the past and end in the future: BOTH_STAT_PRED_NOT_ALLOWED;
//   - start in the future: a prediction, not provided (statistics only);
//   - only one given, or start after end: rejected.
func TargetPeriod(start, end *time.Time, now time.Time, defaultWindow, instant time.Duration) (Window, error) {
	w, prediction, err := ResolvePeriod(start, end, now, defaultWindow, instant)
	if err == nil && prediction {
		return Window{}, &PeriodError{Reason: "the period is in the future: predictions are not provided by this NWDAF"}
	}
	return w, err
}

// ResolvePeriod is TargetPeriod with predictions: a period that starts in the future is
// returned with prediction true (start == end asks for that instant: the bin that contains it).
func ResolvePeriod(start, end *time.Time, now time.Time, defaultWindow, instant time.Duration) (Window, bool, error) {
	if start != nil && end != nil && !start.After(*end) && start.After(now) {
		return Window{Start: *start, End: *end}, true, nil
	}
	w, err := statisticsPeriod(start, end, now, defaultWindow, instant)
	return w, false, err
}

func statisticsPeriod(start, end *time.Time, now time.Time, defaultWindow, instant time.Duration) (Window, error) {
	switch {
	case start == nil && end == nil:
		return Window{Start: now.Add(-defaultWindow), End: now}, nil
	case start == nil || end == nil:
		return Window{}, &PeriodError{Reason: "startTs and endTs must be given together"}
	case start.After(*end):
		return Window{}, &PeriodError{Reason: "startTs is after endTs"}
	case start.After(now):
		return Window{}, &PeriodError{Reason: "the period is in the future: predictions are not provided by this NWDAF"}
	case end.After(now):
		return Window{}, &PeriodError{Cause: "BOTH_STAT_PRED_NOT_ALLOWED", Reason: "the period covers both the past and the future"}
	case start.Equal(*end):
		return Window{Start: start.Add(-instant), End: *end}, nil
	}
	return Window{Start: *start, End: *end}, nil
}

// SortProvenance orders provenance by subject then input, for stable output.
func SortProvenance(p []Provenance) {
	sort.Slice(p, func(i, j int) bool {
		if p[i].Subject != p[j].Subject {
			return p[i].Subject < p[j].Subject
		}
		return p[i].Input < p[j].Input
	})
}
