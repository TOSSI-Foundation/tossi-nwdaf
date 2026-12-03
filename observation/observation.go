// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package observation is the normalised record of the data the NWDAF collects. Every
// record carries its provenance: which collector produced it, how close it is to a 3GPP
// data item, the measurement window, and quality flags. Analytics read these records,
// never the source formats.
//
// The package holds the subset in use: Measurement with an NF scope. Other fields (SUPI,
// PDU session, S-NSSAI, …) and events are added with the sources that fill them.
package observation

import (
	"strings"
	"time"
)

// Basis says how a record relates to 3GPP.
type Basis uint8

const (
	// Basis3GPP: collected through a 3GPP service (Event Exposure, NRF, OAM MnS).
	Basis3GPP Basis = iota
	// BasisMapped3GPP: a non-3GPP source mapped to a 3GPP data item, such as Kubernetes
	// pod CPU mapped to the NF resource usage of TS 28.552 §5.7 (an "aligned" input).
	BasisMapped3GPP
	// BasisNonStandard: no 3GPP counterpart.
	BasisNonStandard
)

func (b Basis) String() string {
	switch b {
	case Basis3GPP:
		return "3gpp"
	case BasisMapped3GPP:
		return "mapped-3gpp"
	case BasisNonStandard:
		return "non-standard"
	default:
		return "unknown"
	}
}

// Quality is a set of data-quality flags.
type Quality uint16

const (
	// QualityStale: the source's own timestamp is older than the configured staleness
	// limit when the NWDAF read it.
	QualityStale Quality = 1 << iota
	// QualityPartial: the value covers only part of the scope (for example a pod whose
	// containers did not all report).
	QualityPartial
	// QualityInstanceUnresolved: the NF type is known but no single NF instance could be
	// matched, so NFInstanceID is empty.
	QualityInstanceUnresolved
	// QualityAmbiguous: several NF instances matched; NFInstanceID is empty.
	QualityAmbiguous
	// QualityMultipleSources: the value is the sum over several pods (for example during a
	// rolling update).
	QualityMultipleSources
	// QualityNoSourceTime: the source gave no time for the value; Measurement.Time is when
	// the NWDAF read it (Provenance.Collected).
	QualityNoSourceTime
)

var qualityNames = []struct {
	q    Quality
	name string
}{
	{QualityStale, "stale"},
	{QualityPartial, "partial"},
	{QualityInstanceUnresolved, "instance-unresolved"},
	{QualityAmbiguous, "ambiguous"},
	{QualityMultipleSources, "multiple-sources"},
	{QualityNoSourceTime, "no-source-time"},
}

// Has reports whether every flag of f is set.
func (q Quality) Has(f Quality) bool { return q&f == f }

// String lists the flags, comma-separated; "ok" when none is set.
func (q Quality) String() string {
	if q == 0 {
		return "ok"
	}
	var parts []string
	for _, n := range qualityNames {
		if q.Has(n.q) {
			parts = append(parts, n.name)
		}
	}
	return strings.Join(parts, ",")
}

// Scope is what a record is about. Only the NF fields are used so far.
type Scope struct {
	NFType       string
	NFInstanceID string // empty when unresolved (see Quality)
	// Workload is the source's own name for the thing measured (for Kubernetes, the value
	// of the pod label that selects the NF's Deployment). It is not a 3GPP identity.
	Workload string
}

// Provenance records where a value came from.
type Provenance struct {
	Collector string // for example "kubernetes/metrics.k8s.io"
	Basis     Basis
	SpecRef   string // the 3GPP data item the value stands for, with "(mapped)" when mapped
	// Interval is the window the source averaged over (a Kubernetes PodMetrics window, a
	// scrape interval).
	Interval time.Duration
	// Collected is when the NWDAF read the value; Measurement.Time is the source's time.
	Collected time.Time
	Quality   Quality
}

// MetricName is the versioned vocabulary of measurements.
type MetricName string

const (
	// NFCPUUsage is the CPU used by an NF, in cores, averaged over Provenance.Interval.
	NFCPUUsage MetricName = "nf.resource.cpu.usage"
	// NFMemoryUsage is the memory (working set) used by an NF, in bytes.
	NFMemoryUsage MetricName = "nf.resource.memory.usage"
	// NFLoad is the load an NF reports to the NRF (TS 29.510 NFProfile.load), in percent.
	NFLoad MetricName = "nf.load"
)

// Unit is a measurement unit.
type Unit string

const (
	UnitCores   Unit = "cores"
	UnitBytes   Unit = "bytes"
	UnitPercent Unit = "percent"
)

// Measurement is one value at one time.
type Measurement struct {
	Time  time.Time // the source's timestamp: the end of the window
	Name  MetricName
	Unit  Unit
	Value float64
	Scope Scope
	Prov  Provenance
}
