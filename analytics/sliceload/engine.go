// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// InputSessions names the input of every slice analytics in their provenance: the active PDU
// sessions of the slice, from the SMFs' Event Exposure.
const InputSessions = "slice.pdu_sessions.active"

// Source is what the engine reads (Collector implements it).
type Source interface {
	Slices() []Slice
	Samples(i int) []Sample
}

// Engine computes SLICE_LOAD_LEVEL (Nnwdaf_EventsSubscription) / LOAD_LEVEL_INFORMATION
// (Nnwdaf_AnalyticsInfo): statistics (Compute) and, with WithPredictor, predictions (predict.go).
type Engine struct {
	src       Source
	predictor *forecast.Predictor
}

// NewEngine returns the engine over src.
func NewEngine(src Source) *Engine { return &Engine{src: src} }

func (e *Engine) Event() gen.NwdafEvent { return gen.NwdafEventSLICELOADLEVEL }
func (e *Engine) EventID() gen.EventId  { return gen.EventIdLOADLEVELINFORMATION }

// Filters: the slice target attributes of a subscription (EventSubscription snssaia, anySlice)
// and its threshold (loadLevelThreshold).
func (e *Engine) Filters() []string {
	return []string{"snssaia", "anySlice", "loadLevelThreshold"}
}

// attrSnssaia is the EventSubscription attribute naming the slices of SLICE_LOAD_LEVEL.
const attrSnssaia = "snssaia"

// MandatoryIEs implements analytics.MandatoryIEs (TS 29.520 V18.15.0 clause 4.2.2.2.2,
// SLICE_LOAD_LEVEL: the slices, by "snssaia" in the Rel-18 YAML, or "anySlice"; the threshold of a
// threshold-based event).
func (e *Engine) MandatoryIEs(periodic bool) []string {
	if periodic {
		return []string{attrSnssaia, attrAnySlice}
	}
	return []string{attrSnssaia, attrAnySlice, "loadLevelThreshold"}
}

// EventFilters: the slice target attributes of an AnalyticsInfo event-filter (EventFilter
// snssais, anySlice).
func (e *Engine) EventFilters() []string {
	return []string{"snssais", "anySlice"}
}

// The slice selector is mandatory (TS 23.288 V18.13.0 clause 6.3.1: the consumer "shall
// indicate in the request or subscription: ... Analytics Filter Information: S-NSSAI"; TS 29.520
// EventSubscription and EventFilter NOTE 1: "either information about slice(s) identified by
// 'snssais', or 'anySlice' set to 'true' shall be included"). A request without one is refused,
// not answered for every slice.

// sliceSelector reports whether attrs name the slices: a non-empty list under listAttr, or
// anySlice true. A value of the wrong JSON type is refused.
func sliceSelector(attrs map[string]json.RawMessage, listAttr string) (named bool, bad []gen.InvalidParam) {
	if v, ok := attrs[listAttr]; ok {
		var l []gen.Snssai
		switch {
		case json.Unmarshal(v, &l) != nil:
			bad = append(bad, problem.Param(listAttr, "not a list of S-NSSAIs"))
		case len(l) == 0:
			bad = append(bad, problem.Param(listAttr, "an empty list names no slice (minItems 1)"))
		default:
			named = true
		}
	}
	if v, ok := attrs[attrAnySlice]; ok {
		var b bool
		if json.Unmarshal(v, &b) != nil {
			bad = append(bad, problem.Param(attrAnySlice, "not a boolean"))
		} else if b {
			named = true
		}
	}
	return named, bad
}

// MissingSelector implements analytics.SelectorChecker (AnalyticsInfo event-filter).
func (e *Engine) MissingSelector(attrs map[string]json.RawMessage) []gen.InvalidParam {
	if named, _ := sliceSelector(attrs, "snssais"); named {
		return nil
	}
	return []gen.InvalidParam{problem.Param("", "snssais or anySlice=true is required for LOAD_LEVEL_INFORMATION")}
}

// CheckEventFilter implements analytics.Checker: values of the wrong type or an empty snssais.
func (e *Engine) CheckEventFilter(attrs map[string]json.RawMessage) []gen.InvalidParam {
	_, bad := sliceSelector(attrs, "snssais")
	return bad
}

// CheckSubscription implements analytics.Checker for an EventSubscription: snssaia or
// anySlice=true is mandatory (400 MANDATORY_IE_MISSING without).
func (e *Engine) CheckSubscription(attrs map[string]json.RawMessage, _ bool) (bad, missing []gen.InvalidParam) {
	named, bad := sliceSelector(attrs, "snssaia")
	if !named && len(bad) == 0 {
		missing = append(missing, problem.Param("snssaia", "snssaia or anySlice=true is required for SLICE_LOAD_LEVEL"))
	}
	return bad, missing
}

// sliceStat is one configured slice's samples in a window and their statistics.
type sliceStat struct {
	slice        Slice
	samples      []Sample
	mean         float64 // active PDU sessions
	variance     float64 // population variance of the samples' active PDU sessions
	peak         int
	inconsistent bool
	share        float64 // 100 × mean ÷ capacity
	level        int     // share rounded, at most 100
}

// windowStats returns the statistics of every configured slice with samples in q.Window that
// matches q's filters, sorted by S-NSSAI key, and whether any slice had samples in the window.
func windowStats(src Source, q analytics.Query) ([]sliceStat, bool) {
	var out []sliceStat
	anyData := false
	for i, sl := range src.Slices() {
		var ss []Sample
		for _, s := range src.Samples(i) {
			if q.Window.Contains(s.At) {
				ss = append(ss, s)
			}
		}
		if len(ss) == 0 {
			continue
		}
		anyData = true
		if !matches(sl.Snssai, q) {
			continue
		}
		st := sliceStat{slice: sl, samples: ss}
		total := 0
		for _, s := range ss {
			total += s.Sessions
			st.peak = max(st.peak, s.Sessions)
			st.inconsistent = st.inconsistent || s.Inconsistent
		}
		st.mean = float64(total) / float64(len(ss))
		for _, s := range ss {
			d := float64(s.Sessions) - st.mean
			st.variance += d * d
		}
		st.variance /= float64(len(ss))
		st.share = 100 * st.mean / float64(sl.Capacity)
		st.level = int(math.Round(min(100, st.share)))
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return Key(out[i].slice.Snssai) < Key(out[j].slice.Snssai) })
	return out, anyData
}

// provenance describes the input of one slice's statistics.
func (st sliceStat) provenance() analytics.Provenance {
	ss := st.samples
	p := analytics.Provenance{
		Subject: Key(st.slice.Snssai), Input: InputSessions, Collector: CollectorName, Basis: observation.Basis3GPP,
		Samples: len(ss), From: ss[0].At, To: ss[len(ss)-1].At, Note: fmt.Sprintf("mean %.3f (peak %d) active PDU sessions of the configured capacity %d = %.3f%%",
			st.mean, st.peak, st.slice.Capacity, st.share),
	}
	if st.share > 100 {
		p.Note += "; above capacity, reported as 100"
	}
	if st.inconsistent {
		p.Quality = observation.QualityPartial
		p.Note += "; a release was received for a session never reported established (SMF restart or lost event): the count may be low"
	}
	return p
}

// addProvenance adds one slice's input to a result's provenance, sample count and data window.
func addProvenance(res *analytics.Result, p analytics.Provenance) {
	res.Provenance = append(res.Provenance, p)
	res.Samples += p.Samples
	if res.DataWindow.Start.IsZero() || p.From.Before(res.DataWindow.Start) {
		res.DataWindow.Start = p.From
	}
	if p.To.After(res.DataWindow.End) {
		res.DataWindow.End = p.To
	}
}

// Compute returns one SliceLoadLevelInformation per configured slice with samples in
// q.Window that matches the filters: loadLevelInformation = round(100 × mean active PDU
// sessions ÷ capacity), clamped to 0..100. No slice at all with samples in the
// window: ErrUnavailable; slices, but none matching (an S-NSSAI not configured among them):
// an empty result.
func (e *Engine) Compute(q analytics.Query) (analytics.Result, error) {
	stats, anyData := windowStats(e.src, q)
	if !anyData {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	if q.MaxObjects > 0 && len(stats) > q.MaxObjects {
		stats = stats[:q.MaxObjects]
	}
	var res analytics.Result
	for _, st := range stats {
		snssai := st.slice.Snssai
		res.Slices = append(res.Slices, gen.SliceLoadLevelInformation{LoadLevelInformation: st.level, Snssais: []gen.Snssai{snssai}})
		addProvenance(&res, st.provenance())
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

// matches: no slice filter, or anySlice, selects every slice; otherwise the S-NSSAI must be
// listed (sd compared as hexadecimal, so without regard to case).
func matches(s gen.Snssai, q analytics.Query) bool {
	if q.AnySlice || len(q.Snssais) == 0 {
		return true
	}
	for _, f := range q.Snssais {
		if strings.EqualFold(Key(f), Key(s)) {
			return true
		}
	}
	return false
}

// Crossed returns the slices whose level reached loadLevelThreshold.
func (e *Engine) Crossed(r analytics.Result, t analytics.Threshold) []analytics.Crossing {
	if t.LoadLevel == nil {
		return nil
	}
	var out []analytics.Crossing
	for i := range r.Slices {
		info := &r.Slices[i]
		if info.LoadLevelInformation >= *t.LoadLevel {
			out = append(out, analytics.Crossing{
				Key:   fmt.Sprintf("%s|level>=%d", Key(info.Snssais[0]), *t.LoadLevel),
				Slice: info, Snssais: info.Snssais,
			})
		}
	}
	return out
}
