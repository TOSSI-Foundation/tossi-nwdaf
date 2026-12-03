// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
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

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// The engines compute statistics only, on demand from the collected data. An engine never
// invents data: a value without input is left out of the result, and a request no input
// covers is ErrUnavailable.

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
	// Subsets are the analytics subsets asked for (listOfAnaSubsets), already checked by the
	// engine (Checker); empty: none.
	Subsets []gen.AnalyticsSubset
	// LevelThreshold is the load level threshold a result is compared with when the
	// EXCEED_LOAD_LEVEL_THR_IND subset is asked for (NSI_LOAD_LEVEL nsiLevelThrds); nil: none.
	LevelThreshold *int
	// MaxObjects bounds the number of entries (EventReportingRequirement.maxObjectNbr); 0: no
	// bound.
	MaxObjects int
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
	// Samples is the number of input samples used (AnalyticsMetadataInfo.numSamples), and
	// DataWindow the span of their source times (AnalyticsMetadataInfo.dataWindow).
	Samples    int
	DataWindow Window
	Provenance []Provenance
}

// Empty reports whether the result has no entries ("the requested analytics data does not
// exist").
func (r Result) Empty() bool { return len(r.NfLoad) == 0 && len(r.Slices) == 0 && len(r.Nsi) == 0 }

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
