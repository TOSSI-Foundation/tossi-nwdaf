// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package nfload is the NF_LOAD statistics engine (TS 23.288 V18.13.0 §6.5, Table 6.5.3-1;
// TS 29.520 Rel-18 NfLoadLevelInformation), statistics only.
//
// Per NF instance followed by the NWDAF (the AMF and SMF Event Exposure producers, and the NF
// types of dataCollection.nrfLoad.nfTypes), over the analytics target period:
//   - nfStatus: the share of the discoveries in the period that saw the instance REGISTERED
//     (statusRegistered), UNDISCOVERABLE (statusUndiscoverable), or SUSPENDED or missing
//     (statusUnregistered). Always present for an instance seen in the period.
//   - nfLoadLevelAverage / nfLoadLevelpeak: the mean and the maximum of the load the NF
//     reported to the NRF (NFProfile.load; Basis 3GPP), as reported: the NF's
//     own CPU percentage. Left out when the NF reported no load in the
//     period: missing is unknown, not 0.
//   - nfCpuUsage / nfMemoryUsage: the mean pod CPU and memory (metrics.k8s.io, an OAM
//     substitute; Basis mapped 3GPP) as a percentage of the budget the operator declares for
//     the NF type (analytics.nfLoad.assigned), standing in for TS 23.288's "usage of assigned
//     resources". Not clamped: usage above the budget is reported above 100 and flagged in
//     the provenance. Left out when no budget is configured or no sample exists.
//   - nfStorageUsage, nfLoadAvgInAoi, snssai: never set (no input). confidence: predictions
//     only (predict.go).
package nfload

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/kubemetrics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// NRFSource is the NRF-derived input (nrfload.Store).
type NRFSource interface {
	Instances() []nrfload.Instance
	StatusSamples(nfInstanceID string) []nrfload.StatusSample
	Series(nfInstanceID string) []observation.Measurement
}

// ResourceSource is the Kubernetes resource-metrics input (kubemetrics.Sampler).
type ResourceSource interface {
	InstanceSeries(nfInstanceID string, name observation.MetricName) []observation.Measurement
}

// Assigned is the CPU (cores) and memory (bytes) assigned to each instance of an NF type;
// zero: not configured.
type Assigned struct {
	CPUCores    float64
	MemoryBytes float64
}

// Engine computes NF_LOAD.
type Engine struct {
	nrf       NRFSource
	resources ResourceSource // may be nil (resource metrics disabled)
	assigned  map[string]Assigned
	predictor *forecast.Predictor // nil: statistics only (predict.go)
	now       func() time.Time
}

// New returns the engine. resources may be nil; assigned maps NF types to their assigned
// resources.
func New(nrf NRFSource, resources ResourceSource, assigned map[string]Assigned) *Engine {
	return &Engine{nrf: nrf, resources: resources, assigned: assigned}
}

func (e *Engine) Event() gen.NwdafEvent { return gen.NwdafEventNFLOAD }
func (e *Engine) EventID() gen.EventId  { return gen.EventIdNFLOAD }

const (
	attrTgtUe         = "tgtUe"
	attrNfLoadLvlThds = "nfLoadLvlThds"
)

// Filters: the target UEs and the NF target attributes, and the thresholds of a subscription.
func (e *Engine) Filters() []string {
	return []string{attrTgtUe, "nfTypes", "nfInstanceIds", "nfSetIds", attrNfLoadLvlThds}
}

// MandatoryIEs implements analytics.MandatoryIEs (TS 29.520 V18.15.0 clause 4.2.2.2.2, NF_LOAD:
// "tgtUe"; "nfLoadLvlThds" for a threshold-based event).
func (e *Engine) MandatoryIEs(periodic bool) []string {
	if periodic {
		return []string{attrTgtUe}
	}
	return []string{attrTgtUe, attrNfLoadLvlThds}
}

// CheckEventFilter implements analytics.Checker. The AnalyticsInfo event-filter of NF_LOAD has no
// value this engine refuses beyond its attribute list; its tgt-ue is checked by the producer.
func (e *Engine) CheckEventFilter(map[string]json.RawMessage) []gen.InvalidParam { return nil }

// CheckSubscription implements analytics.Checker: "tgtUe" is required for NF_LOAD (TS 29.520
// V18.15.0 clause 4.2.2.2.2: "shall provide ... identification of target UE(s) ... by "supis" or
// "anyUe" attribute set to "true" in the "tgtUe" attribute"), and only anyUe=true is served (no
// UE-level analytics). The thresholds are checked by the subscription plan.
func (e *Engine) CheckSubscription(attrs map[string]json.RawMessage, _ bool) (bad, missing []gen.InvalidParam) {
	raw, ok := attrs[attrTgtUe]
	if !ok {
		return nil, []gen.InvalidParam{problem.Param(attrTgtUe, "required for NF_LOAD (anyUe=true)")}
	}
	var tgt map[string]json.RawMessage
	if err := json.Unmarshal(raw, &tgt); err != nil || len(tgt) != 1 || string(tgt["anyUe"]) != "true" {
		bad = append(bad, problem.Param(attrTgtUe, "only anyUe=true is supported: UE-level analytics are not provided"))
	}
	return bad, nil
}

// EventFilters: the NF target attributes of an AnalyticsInfo event-filter (EventFilter has no
// thresholds).
func (e *Engine) EventFilters() []string {
	return []string{"nfTypes", "nfInstanceIds", "nfSetIds"}
}

// Compute returns one NfLoadLevelInformation per followed instance with status samples in
// q.Window that matches the filters. No instance at all with samples in the window:
// ErrUnavailable; instances, but none matching: an empty result.
func (e *Engine) Compute(q analytics.Query) (analytics.Result, error) {
	type entry struct {
		info        gen.NfLoadLevelInformation
		prov        []analytics.Provenance
		n           int
		first, last time.Time
	}
	var entries []entry
	anyData := false
	for _, inst := range e.nrf.Instances() {
		status := inWindow(e.nrf.StatusSamples(inst.ID), q.Window)
		if len(status) == 0 {
			continue
		}
		anyData = true
		if !matches(inst, q) {
			continue
		}
		var en entry
		en.info, en.prov, en.n, en.first, en.last = e.instance(inst, status, q.Window)
		entries = append(entries, en)
	}
	if !anyData {
		return analytics.Result{}, analytics.ErrUnavailable
	}
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i].info, entries[j].info
		if *a.NfType != *b.NfType {
			return *a.NfType < *b.NfType
		}
		return *a.NfInstanceId < *b.NfInstanceId
	})
	if q.MaxObjects > 0 && len(entries) > q.MaxObjects {
		entries = entries[:q.MaxObjects]
	}
	// Samples, data window and provenance describe the entries returned (after maxObjectNbr).
	var res analytics.Result
	for _, en := range entries {
		res.NfLoad = append(res.NfLoad, en.info)
		res.Provenance = append(res.Provenance, en.prov...)
		res.Samples += en.n
		if res.DataWindow.Start.IsZero() || en.first.Before(res.DataWindow.Start) {
			res.DataWindow.Start = en.first
		}
		if en.last.After(res.DataWindow.End) {
			res.DataWindow.End = en.last
		}
	}
	analytics.SortProvenance(res.Provenance)
	return res, nil
}

func matches(inst nrfload.Instance, q analytics.Query) bool {
	if len(q.NfSetIDs) > 0 {
		return false // the followed NFs register no NF set
	}
	if len(q.NfTypes) > 0 && !containsType(q.NfTypes, inst.NFType) {
		return false
	}
	if len(q.NfInstanceIDs) > 0 && !containsString(q.NfInstanceIDs, inst.ID) {
		return false
	}
	return true
}

func containsType(ts []gen.NFType, t string) bool {
	for _, x := range ts {
		if string(x) == t {
			return true
		}
	}
	return false
}

func containsString(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

func inWindow(samples []nrfload.StatusSample, w analytics.Window) []nrfload.StatusSample {
	var out []nrfload.StatusSample
	for _, s := range samples {
		if w.Contains(s.At) {
			out = append(out, s)
		}
	}
	return out
}

func measurementsIn(ms []observation.Measurement, w analytics.Window) []observation.Measurement {
	var out []observation.Measurement
	for _, m := range ms {
		if w.Contains(m.Time) {
			out = append(out, m)
		}
	}
	return out
}

// instance computes one entry; it returns the entry, its provenance, the number of samples
// used and the source times of the first and last of them.
func (e *Engine) instance(inst nrfload.Instance, status []nrfload.StatusSample, w analytics.Window) (
	gen.NfLoadLevelInformation, []analytics.Provenance, int, time.Time, time.Time,
) {
	t := gen.NFType(inst.NFType)
	id := inst.ID
	info := gen.NfLoadLevelInformation{NfType: &t, NfInstanceId: &id, NfStatus: statusShares(status)}
	var span span
	n := len(status)
	for _, s := range status {
		span.add(s.At)
	}
	prov := []analytics.Provenance{{
		Subject: id, Input: "nf.status", Collector: nrfload.Collector, Basis: observation.Basis3GPP,
		Samples: len(status), From: status[0].At, To: status[len(status)-1].At,
		Note: "share of NRF discoveries per status; SUSPENDED or missing counted as unregistered",
	}}

	load := measurementsIn(e.nrf.Series(id), w)
	if len(load) == 0 {
		prov = append(prov, analytics.Provenance{
			Subject: id, Input: string(observation.NFLoad), Collector: nrfload.Collector, Basis: observation.Basis3GPP,
			Note: "no load reported to the NRF in the period: nfLoadLevelAverage and nfLoadLevelpeak left out",
		})
	} else {
		avg, peak, q := meanMax(load)
		a, p := int(math.Round(avg)), int(math.Round(peak))
		info.NfLoadLevelAverage, info.NfLoadLevelpeak = &a, &p
		n += len(load)
		for _, m := range load {
			span.add(m.Time)
		}
		prov = append(prov, analytics.Provenance{
			Subject: id, Input: string(observation.NFLoad), Collector: nrfload.Collector, Basis: observation.Basis3GPP,
			Samples: len(load), From: load[0].Time, To: load[len(load)-1].Time, Quality: q,
			Note: fmt.Sprintf("NFProfile.load as reported by the NF (integer percent of its CPU limit, or of all host CPUs without one); mean %.3f", avg),
		})
	}

	assigned, configured := e.assigned[inst.NFType]
	for _, r := range []struct {
		name  observation.MetricName
		total float64
		set   func(int)
	}{
		{observation.NFCPUUsage, assigned.CPUCores, func(v int) { info.NfCpuUsage = &v }},
		{observation.NFMemoryUsage, assigned.MemoryBytes, func(v int) { info.NfMemoryUsage = &v }},
	} {
		p := analytics.Provenance{Subject: id, Input: string(r.name), Collector: kubemetrics.Collector, Basis: observation.BasisMapped3GPP}
		var ms []observation.Measurement
		if e.resources != nil {
			ms = measurementsIn(e.resources.InstanceSeries(id, r.name), w)
		}
		switch {
		case !configured || r.total <= 0:
			p.Note = "no assigned resources configured for " + inst.NFType + ": usage of assigned resources left out"
		case len(ms) == 0:
			p.Note = "no resource-metrics sample attributed to the instance in the period: left out"
		default:
			avg, _, q := meanMax(ms)
			r.set(int(math.Round(100 * avg / r.total)))
			n += len(ms)
			for _, m := range ms {
				span.add(m.Time)
			}
			p.Samples, p.From, p.To, p.Quality = len(ms), ms[0].Time, ms[len(ms)-1].Time, q
			// The wire value is an integer percent: low usage rounds to 0, so the exact share
			// is kept here (a rounded 0 is not "idle", and a missing value is not 0).
			pct := 100 * avg / r.total
			p.Note = fmt.Sprintf("mean %.6g of the operator-declared budget %g = %.3f%%", avg, r.total, pct)
			if pct > 100 {
				p.Note += "; above the declared budget"
			}
		}
		prov = append(prov, p)
	}
	return info, prov, n, span.first, span.last
}

// span is the range of the source times seen.
type span struct{ first, last time.Time }

func (s *span) add(t time.Time) {
	if s.first.IsZero() || t.Before(s.first) {
		s.first = t
	}
	if t.After(s.last) {
		s.last = t
	}
}

// statusShares returns the NfStatus percentages. The three shares are rounded with the
// largest-remainder method so that they add up to 100.
func statusShares(samples []nrfload.StatusSample) *gen.NfStatus {
	counts := [3]int{} // registered, unregistered, undiscoverable
	for _, s := range samples {
		switch s.Status {
		case gen.NFStatusREGISTERED:
			counts[0]++
		case gen.NFStatusUNDISCOVERABLE:
			counts[2]++
		default: // SUSPENDED, missing from discovery, or anything else the NRF sends
			counts[1]++
		}
	}
	shares := atLeastOne(counts[:], largestRemainder(counts[:], len(samples)))
	st := &gen.NfStatus{}
	if counts[0] > 0 {
		v := shares[0]
		st.StatusRegistered = &v
	}
	if counts[1] > 0 {
		v := shares[1]
		st.StatusUnregistered = &v
	}
	if counts[2] > 0 {
		v := shares[2]
		st.StatusUndiscoverable = &v
	}
	return st
}

func largestRemainder(counts []int, total int) []int {
	out := make([]int, len(counts))
	type rem struct {
		i int
		r float64
	}
	rems := make([]rem, 0, len(counts))
	sum := 0
	for i, c := range counts {
		exact := 100 * float64(c) / float64(total)
		out[i] = int(math.Floor(exact))
		sum += out[i]
		rems = append(rems, rem{i, exact - math.Floor(exact)})
	}
	sort.SliceStable(rems, func(a, b int) bool { return rems[a].r > rems[b].r })
	for k := 0; sum < 100 && k < len(rems); k++ {
		if counts[rems[k].i] == 0 {
			continue
		}
		out[rems[k].i]++
		sum++
	}
	return out
}

// atLeastOne raises to 1 every share of a status that was observed but rounded to 0, taking the
// point from the largest share, so the shares still add up to 100. Each status* attribute is a
// SamplingRatio (TS 29.571: integer 1..100): a status that occurred is reported as at least 1,
// not as the invalid 0 and not dropped.
func atLeastOne(counts, shares []int) []int {
	for i, c := range counts {
		if c == 0 || shares[i] > 0 {
			continue
		}
		largest := 0
		for j := range shares {
			if shares[j] > shares[largest] {
				largest = j
			}
		}
		shares[largest]--
		shares[i] = 1
	}
	return shares
}

// meanMax returns the mean and maximum of the values and the union of their quality flags.
func meanMax(ms []observation.Measurement) (float64, float64, observation.Quality) {
	var sum, peak float64
	var q observation.Quality
	for i, m := range ms {
		sum += m.Value
		if i == 0 || m.Value > peak {
			peak = m.Value
		}
		q |= m.Prov.Quality
	}
	return sum / float64(len(ms)), peak, q
}

// Crossed returns the instances whose average load, CPU or memory usage reached the
// threshold (TS 29.520 nfLoadLvlThds: "start reporting when an average load level is
// reached").
func (e *Engine) Crossed(r analytics.Result, t analytics.Threshold) []analytics.Crossing {
	var out []analytics.Crossing
	for i := range r.NfLoad {
		info := &r.NfLoad[i]
		for _, c := range []struct {
			name      string
			threshold *int
			value     *int
		}{
			{"load", t.NfLoadLevel, info.NfLoadLevelAverage},
			{"cpu", t.NfCPUUsage, info.NfCpuUsage},
			{"memory", t.NfMemoryUsage, info.NfMemoryUsage},
		} {
			if c.threshold != nil && c.value != nil && *c.value >= *c.threshold {
				out = append(out, analytics.Crossing{
					Key: fmt.Sprintf("%s|%s>=%d", *info.NfInstanceId, c.name, *c.threshold), NfLoad: info,
				})
			}
		}
	}
	return out
}
