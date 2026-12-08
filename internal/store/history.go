// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

// Historical aggregates: one-minute aggregates per NF instance, per slice and per UPF, kept for a
// retention period (35 days by default) as the training and evaluation data of the ML analytics.
// Aggregates only (privacy rule: no UE identifier): a point names an NF instance, an NF type, an
// S-NSSAI, a UPF instance or an event type, never a UE. ValidateHistoryPoint enforces it before
// anything is written.

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
)

// History series.
const (
	// SeriesNFLoad: per NF instance, the load the NF reported to the NRF and its status share.
	SeriesNFLoad = "nf_load"
	// SeriesNFResource: per NF instance, pod CPU and memory (metrics.k8s.io, OAM substitute).
	SeriesNFResource = "nf_resource"
	// SeriesSliceSessions: per S-NSSAI, active PDU sessions (SMF events).
	SeriesSliceSessions = "slice_sessions"
	// SeriesSliceUEs: per S-NSSAI, registered UEs (AMF UES_IN_AREA_REPORT).
	SeriesSliceUEs = "slice_ues"
	// SeriesUPFUsage: per UPF instance and S-NSSAI, user-plane volume and packets.
	SeriesUPFUsage = "upf_usage"
	// SeriesEEReports: per Event Exposure kind and event type, the number of reports.
	SeriesEEReports = "ee_reports"
	// SeriesTAUEs: per tracking area, registered UEs (AMF UES_IN_AREA_REPORT for a TAI area).
	SeriesTAUEs = "ta_ues"
	// SeriesCoreKPI: per scrape target of an TossiCore NF, the Core KPI values
	// (datacollection/adapter/corekpi). Core-NF telemetry, not RAN or OAM measurements.
	SeriesCoreKPI = "core_kpi"
	// SeriesCoreSliceKPI: the same, per S-NSSAI.
	SeriesCoreSliceKPI = "core_slice_kpi"
	// SeriesCoreCause: per target, procedure and normalised cause, the number of rejects or
	// releases.
	SeriesCoreCause = "core_cause"
	// SeriesRANCell: per RAN measured object, the one-minute RAN PM values pulled from the RAN
	// PM adapter (datacollection/adapter/ranpm): TS 28.552 measurements (approximations of the
	// standard definitions) and vendor-specific OCUDU values. Per cell aggregates only.
	SeriesRANCell = "ran_cell"
)

// Subject keys a history point may carry.
const (
	SubjectNFType       = "nfType"
	SubjectNFInstanceID = "nfInstanceId"
	SubjectSnssai       = "snssai"
	SubjectUPF          = "upf"
	SubjectKind         = "kind"
	SubjectEvent        = "event"
	// SubjectTAI is a tracking area: MCC-MNC-TAC ("001-01-000001", TAC in lower case).
	SubjectTAI = "tai"
	// SubjectTarget names a Core KPI scrape target ("amf"), from the configuration.
	SubjectTarget = "target"
	// SubjectProcedure is a Core KPI procedure ("registration").
	SubjectProcedure = "procedure"
	// SubjectCause is a normalised reject or release cause (lower snake case).
	SubjectCause = "cause"
	// SubjectCell is a RAN measured object: "pci-<PCI>" (an NR cell), "du-<gNB-DU ID>" (a
	// gNB-DU's CU-CP aggregate) or "cucp" (the CU-CP).
	SubjectCell = "cell"
)

// HistoryPoint is one aggregate of one series over [Start, Start+Interval).
type HistoryPoint struct {
	Series   string
	Subject  map[string]string
	Start    time.Time
	Interval time.Duration
	Values   map[string]float64
}

// Key is the canonical subject of the point ("k=v,k=v" by key order): with Series and Start it
// identifies the point.
func (p HistoryPoint) Key() string { return SubjectKey(p.Subject) }

// SubjectKey is the canonical form of a subject.
func SubjectKey(subject map[string]string) string {
	keys := make([]string, 0, len(subject))
	for k := range subject {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + subject[k]
	}
	return strings.Join(parts, ",")
}

// HistoryQuery selects points of one series in [From, To) whose subject contains every pair of
// Subject. Limit bounds the result (0: no bound). Points are returned by subject key, then start.
type HistoryQuery struct {
	Series   string
	Subject  map[string]string
	From, To time.Time
	Limit    int
}

// History is the collection of historical aggregates.
type History interface {
	// Put stores the points; a point with the same series, subject and start replaces the stored
	// one, so a repeated Put is harmless. Every point is validated first (ErrInvalid).
	Put(ctx context.Context, points []HistoryPoint) error
	// Range returns the points that match q.
	Range(ctx context.Context, q HistoryQuery) ([]HistoryPoint, error)
}

var (
	seriesSubjects = map[string][]string{
		SeriesNFLoad:        {SubjectNFType, SubjectNFInstanceID},
		SeriesNFResource:    {SubjectNFType, SubjectNFInstanceID},
		SeriesSliceSessions: {SubjectSnssai},
		SeriesSliceUEs:      {SubjectSnssai},
		SeriesUPFUsage:      {SubjectUPF, SubjectSnssai},
		SeriesEEReports:     {SubjectKind, SubjectEvent},
		SeriesTAUEs:         {SubjectTAI},
		SeriesCoreKPI:       {SubjectNFType, SubjectTarget},
		SeriesCoreSliceKPI:  {SubjectNFType, SubjectTarget, SubjectSnssai},
		SeriesCoreCause:     {SubjectNFType, SubjectTarget, SubjectProcedure, SubjectCause},
		SeriesRANCell:       {SubjectCell},
	}
	// The subject values: identifiers of NFs, slices and event types only. A SUPI, GPSI, PEI or
	// IP address matches none of these.
	subjectPatterns = map[string]*regexp.Regexp{
		SubjectNFType:       regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,15}$`),
		SubjectNFInstanceID: regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`),
		SubjectUPF:          regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`),
		SubjectSnssai:       regexp.MustCompile(`^([0-9]{1,3}(-[0-9a-fA-F]{6})?|unknown)$`),
		SubjectKind:         regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,31}$`),
		SubjectEvent:        regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,63}$`),
		SubjectTAI:          regexp.MustCompile(`^[0-9]{3}-[0-9]{2,3}-([0-9a-f]{4}|[0-9a-f]{6})$`),
		SubjectTarget:       regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`),
		SubjectProcedure:    regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`),
		// Lower snake case, no digit run of 6 or more (an IMSI or MSISDN cannot pass).
		SubjectCause: regexp.MustCompile(`^[a-z0-9_]{1,48}$`),
		// A PCI (0..1007), a gNB-DU ID (up to 36 bits, 11 digits) or the CU-CP; never a UE.
		SubjectCell: regexp.MustCompile(`^(pci-(0|[1-9][0-9]{0,3})|du-(0|[1-9][0-9]{0,10})|cucp)$`),
	}
	valueName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
)

// SubjectPattern returns the pattern a subject value must match (nil for an unknown key).
func SubjectPattern(key string) *regexp.Regexp { return subjectPatterns[key] }

// MaxHistoryValues bounds the values of one point.
const MaxHistoryValues = 32

// ValidateHistoryPoint checks that a point is an aggregate of a known series: exactly the subject
// keys of its series, each value an NF, slice or event identifier, named finite values, an
// interval of at least one second and a start on the interval grid.
func ValidateHistoryPoint(p HistoryPoint) error {
	want, ok := seriesSubjects[p.Series]
	if !ok {
		return fmt.Errorf("%w: history series %q", ErrInvalid, p.Series)
	}
	if len(p.Subject) != len(want) {
		return fmt.Errorf("%w: history %s: subject %v, want keys %v", ErrInvalid, p.Series, p.Subject, want)
	}
	for _, k := range want {
		v, ok := p.Subject[k]
		if !ok || !subjectPatterns[k].MatchString(v) {
			return fmt.Errorf("%w: history %s: subject %s=%q", ErrInvalid, p.Series, k, v)
		}
	}
	if p.Interval < time.Second || p.Interval%time.Second != 0 {
		return fmt.Errorf("%w: history %s: interval %s", ErrInvalid, p.Series, p.Interval)
	}
	if p.Start.IsZero() || !p.Start.Equal(p.Start.Truncate(p.Interval)) {
		return fmt.Errorf("%w: history %s: start %s not on the %s grid", ErrInvalid, p.Series, p.Start, p.Interval)
	}
	if len(p.Values) == 0 || len(p.Values) > MaxHistoryValues {
		return fmt.Errorf("%w: history %s: %d values", ErrInvalid, p.Series, len(p.Values))
	}
	for name, v := range p.Values {
		if !valueName.MatchString(name) || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w: history %s: value %s=%v", ErrInvalid, p.Series, name, v)
		}
	}
	return nil
}

// HistorySeries lists the known series.
func HistorySeries() []string {
	out := make([]string, 0, len(seriesSubjects))
	for s := range seriesSubjects {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// MatchesHistory reports whether p matches q (series, subject subset, time window).
func MatchesHistory(p HistoryPoint, q HistoryQuery) bool {
	if p.Series != q.Series {
		return false
	}
	for k, v := range q.Subject {
		if p.Subject[k] != v {
			return false
		}
	}
	if !q.From.IsZero() && p.Start.Before(q.From) {
		return false
	}
	if !q.To.IsZero() && !p.Start.Before(q.To) {
		return false
	}
	return true
}
