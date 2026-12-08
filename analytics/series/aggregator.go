// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package series builds the historical aggregates of the ML analytics: every interval (one minute
// by default) it reads the collectors the NWDAF already runs and writes one point per NF
// instance, slice, UPF and event type to store.History, where they are kept for the retention (35
// days by default).
//
// Aggregates only, no UE identifier. Every input is already free of UE identity: NRF load and
// status per NF instance, session and UE counts per slice, per-session UPF usage without the UE
// (datacollection.Usage), and event-type counters. Every point is checked with
// store.ValidateHistoryPoint before it is written; a point that fails is dropped and counted.
//
// Points of a bucket [start, start+interval) are written once, Delay after the bucket ends;
// nf_load points NRFLag later (see Options.NRFLag). UPF
// usage and event counts that arrive later for a written bucket are dropped and counted
// (nwdaf_history_late_total), never merged, so a stored point is never overwritten with less.
package series

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Defaults.
const (
	DefaultInterval = time.Minute
	DefaultDelay    = 10 * time.Second
	// DefaultNRFLag is the NF status manager's discovery interval: an NF load sample is seen
	// at most this long after its loadTimeStamp.
	DefaultNRFLag = time.Minute
	// maxPending bounds the points kept for a retry while the store is unavailable (about two
	// hours of a small deployment).
	maxPending = 20_000
)

// NRFSource is the NRF-derived input (nrfload.Store).
type NRFSource interface {
	Instances() []nrfload.Instance
	StatusSamples(nfInstanceID string) []nrfload.StatusSample
	Series(nfInstanceID string) []observation.Measurement
}

// ResourceSource is the pod resource input (kubemetrics.Sampler).
type ResourceSource interface {
	InstanceSeries(nfInstanceID string, name observation.MetricName) []observation.Measurement
}

// SliceSource is the slice session input (sliceload.Collector).
type SliceSource interface {
	Slices() []sliceload.Slice
	Samples(i int) []sliceload.Sample
}

// UESource is the UEs-per-slice input (uecount.Counter).
type UESource interface {
	Samples(slice gen.Snssai, from, to time.Time) []uecount.Sample
}

// TASource is the UEs-per-tracking-area input (uecount.Counter), by TAI key (uecount.TAIKey).
type TASource interface {
	TASamples(key string, from, to time.Time) []uecount.Sample
}

// PointSource is an input that builds its own points (corekpi.Collector): TakePoints returns
// and forgets the points of every bucket that ended at or before end.
type PointSource interface {
	TakePoints(end time.Time) []store.HistoryPoint
}

// WriteObserver is told of the points written (the anomaly detector).
type WriteObserver interface {
	ObserveWritten(points []store.HistoryPoint)
}

// Recorder counts what the aggregator does (metrics.Metrics implements it).
type Recorder interface {
	ObserveHistoryPoints(series, result string, n int)
	ObserveHistoryWrite(result string)
}

// Options configures an Aggregator. Every source may be nil.
type Options struct {
	Store    store.History
	Interval time.Duration
	Delay    time.Duration
	// NRFLag delays the nf_load points: the NRF load samples are binned by the NF's
	// loadTimeStamp (its heart-beat) but seen only at the next discovery, up to a discovery
	// interval later, so a bucket is complete only then. Without it, every heart-beat that falls
	// after the discovery's second in the minute misses its bucket (for example discovery at :38,
	// heart-beats at :51-:59). Rounded up to whole
	// intervals (default DefaultNRFLag).
	NRFLag    time.Duration
	Clock     clock.Clock
	NRF       NRFSource
	Resources ResourceSource
	Slices    SliceSource
	UEs       UESource
	// UESlices are the slices whose UE counts are aggregated (the AMF UES_IN_AREA_REPORT areas).
	UESlices []gen.Snssai
	// TAs and TAIs: the UE counts per tracking area, for the TAI keys of the AMF
	// UES_IN_AREA_REPORT TAI areas.
	TAs  TASource
	TAIs []string
	// Points are inputs that aggregate on their own (the Core KPI collector).
	Points []PointSource
	// Written are told of every batch of points written.
	Written  []WriteObserver
	Recorder Recorder
	// Heartbeat is called after each pass with the pass duration.
	Heartbeat func(time.Duration)
}

// Results counted by the Recorder.
const (
	ResultWritten = "written"
	ResultInvalid = "invalid"
	ResultLate    = "late"
	ResultFailed  = "failed"
	ResultOK      = "ok"
)

type usageKey struct {
	start    int64
	upf, slc string
}

type usageAcc struct {
	ulBytes, dlBytes, ulPackets, dlPackets float64
	reports                                float64
	periodSeconds                          float64
	// Session peaks (throughputStatisticsMeasurement): their sum bounds the UPF's peak from
	// above (the sessions' peaks need not coincide), their maximum is the busiest session's.
	peakReports          float64
	ulPeakSum, dlPeakSum float64
	ulPeakMax, dlPeakMax float64
}

type eventKey struct {
	start       int64
	kind, event string
}

// Aggregator builds and writes the history points.
type Aggregator struct {
	o Options

	mu      sync.Mutex
	usage   map[usageKey]*usageAcc
	events  map[eventKey]float64
	written int64 // start (Unix ms) of the newest bucket written; later data before it is late
	pending []store.HistoryPoint
}

// New returns an Aggregator; Run starts it.
func New(o Options) *Aggregator {
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Delay <= 0 {
		o.Delay = DefaultDelay
	}
	if o.NRFLag <= 0 {
		o.NRFLag = DefaultNRFLag
	}
	if r := o.NRFLag % o.Interval; r != 0 {
		o.NRFLag += o.Interval - r
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	return &Aggregator{o: o, usage: map[usageKey]*usageAcc{}, events: map[eventKey]float64{}, written: math.MinInt64}
}

// SetSources sets the inputs created after the Aggregator (the slice collector, the UE counts,
// the resource sampler). Call it before Run. A nil source is left out.
func (a *Aggregator) SetSources(res ResourceSource, slices SliceSource, ues UESource, ueSlices []gen.Snssai) {
	a.o.Resources, a.o.Slices, a.o.UEs, a.o.UESlices = res, slices, ues, ueSlices
}

// AddWriteObserver adds an observer of the written points; call it before Run.
func (a *Aggregator) AddWriteObserver(w WriteObserver) { a.o.Written = append(a.o.Written, w) }

// AddPointSource adds an input that builds its own points; call it before Run.
func (a *Aggregator) AddPointSource(p PointSource) { a.o.Points = append(a.o.Points, p) }

// SetTASources sets the UEs-per-tracking-area input; call it before Run.
func (a *Aggregator) SetTASources(tas TASource, tais []string) {
	a.o.TAs, a.o.TAIs = tas, tais
}

func (a *Aggregator) bucket(t time.Time) time.Time { return t.UTC().Truncate(a.o.Interval) }

// ObserveUsage records one session usage report (datacollection.UserPlaneSink).
func (a *Aggregator) ObserveUsage(producer string, u datacollection.Usage) {
	at := u.At
	if at.IsZero() {
		at = a.o.Clock.Now()
	}
	start := a.bucket(at)
	slc := "unknown"
	if u.Slice != nil {
		slc = sliceload.Key(*u.Slice)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if start.UnixMilli() <= a.written {
		a.late(store.SeriesUPFUsage)
		return
	}
	k := usageKey{start.UnixMilli(), producer, slc}
	acc := a.usage[k]
	if acc == nil {
		acc = &usageAcc{}
		a.usage[k] = acc
	}
	acc.ulBytes += float64(u.ULBytes)
	acc.dlBytes += float64(u.DLBytes)
	acc.ulPackets += float64(u.ULPackets)
	acc.dlPackets += float64(u.DLPackets)
	acc.reports++
	if u.Peak {
		acc.peakReports++
		acc.ulPeakSum += u.ULPeakBps
		acc.dlPeakSum += u.DLPeakBps
		acc.ulPeakMax = max(acc.ulPeakMax, u.ULPeakBps)
		acc.dlPeakMax = max(acc.dlPeakMax, u.DLPeakBps)
	}
	if !u.Start.IsZero() && u.At.After(u.Start) {
		acc.periodSeconds += u.At.Sub(u.Start).Seconds()
	}
}

// Forget is part of datacollection.UserPlaneSink; history keeps what was reported.
func (a *Aggregator) Forget(string) {}

// ObserveEEReport counts one accepted Event Exposure report.
func (a *Aggregator) ObserveEEReport(kind, event string) {
	start := a.bucket(a.o.Clock.Now())
	a.mu.Lock()
	defer a.mu.Unlock()
	if start.UnixMilli() <= a.written {
		a.late(store.SeriesEEReports)
		return
	}
	a.events[eventKey{start.UnixMilli(), kind, event}]++
}

func (a *Aggregator) late(series string) {
	if a.o.Recorder != nil {
		a.o.Recorder.ObserveHistoryPoints(series, ResultLate, 1)
	}
}

// Run writes the points of each bucket Delay after it ends, until ctx ends.
func (a *Aggregator) Run(ctx context.Context) {
	for {
		now := a.o.Clock.Now()
		next := a.bucket(now).Add(a.o.Interval).Add(a.o.Delay)
		if now.Before(a.bucket(now).Add(a.o.Delay)) {
			next = a.bucket(now).Add(a.o.Delay)
		}
		select {
		case <-ctx.Done():
			return
		case <-a.o.Clock.After(next.Sub(now)):
		}
		began := a.o.Clock.Now()
		end := a.bucket(began.Add(-a.o.Delay))
		a.Pass(ctx, end)
		if a.o.Heartbeat != nil {
			a.o.Heartbeat(a.o.Clock.Now().Sub(began))
		}
	}
}

// Pass builds the points of the bucket that ends at end and writes them with any pending ones.
func (a *Aggregator) Pass(ctx context.Context, end time.Time) {
	points := a.Build(end)
	a.mu.Lock()
	points = append(a.pending, points...)
	a.pending = nil
	a.mu.Unlock()
	if len(points) == 0 || a.o.Store == nil {
		return
	}
	err := a.o.Store.Put(ctx, points)
	result := ResultOK
	if err != nil {
		result = ResultFailed
		logger.AppLog.Warnf("history: writing %d points failed, kept for the next pass: %v", len(points), err)
		a.mu.Lock()
		if len(points) > maxPending {
			dropped := len(points) - maxPending
			points = points[dropped:]
			a.count(points[0].Series, ResultFailed, dropped)
		}
		a.pending = points
		a.mu.Unlock()
	} else {
		for series, n := range countBySeries(points) {
			a.count(series, ResultWritten, n)
		}
		for _, w := range a.o.Written {
			w.ObserveWritten(points)
		}
	}
	if a.o.Recorder != nil {
		a.o.Recorder.ObserveHistoryWrite(result)
	}
}

func countBySeries(points []store.HistoryPoint) map[string]int {
	out := map[string]int{}
	for _, p := range points {
		out[p.Series]++
	}
	return out
}

func (a *Aggregator) count(series, result string, n int) {
	if a.o.Recorder != nil && n > 0 {
		a.o.Recorder.ObserveHistoryPoints(series, result, n)
	}
}

// Build returns the valid points of the bucket [end-Interval, end) and of every earlier bucket
// still accumulating usage or events; later data for those buckets is late.
func (a *Aggregator) Build(end time.Time) []store.HistoryPoint {
	end = a.bucket(end)
	start := end.Add(-a.o.Interval)
	var points []store.HistoryPoint
	points = append(points, a.nfLoad(start.Add(-a.o.NRFLag), end.Add(-a.o.NRFLag))...)
	points = append(points, a.resources(start, end)...)
	points = append(points, a.sliceSessions(start, end)...)
	points = append(points, a.sliceUEs(start, end)...)
	points = append(points, a.taUEs(start, end)...)
	points = append(points, a.drain(end)...)
	for _, p := range a.o.Points {
		points = append(points, p.TakePoints(end)...)
	}
	valid := points[:0]
	for _, p := range points {
		if err := store.ValidateHistoryPoint(p); err != nil {
			a.count(p.Series, ResultInvalid, 1)
			logger.AppLog.Debugf("history: point dropped: %v", err)
			continue
		}
		valid = append(valid, p)
	}
	return valid
}

func (a *Aggregator) point(series string, subject map[string]string, start time.Time, values map[string]float64) store.HistoryPoint {
	return store.HistoryPoint{Series: series, Subject: subject, Start: start, Interval: a.o.Interval, Values: values}
}

func (a *Aggregator) nfLoad(start, end time.Time) []store.HistoryPoint {
	if a.o.NRF == nil {
		return nil
	}
	var out []store.HistoryPoint
	for _, inst := range a.o.NRF.Instances() {
		values := map[string]float64{}
		var st stats
		for _, m := range a.o.NRF.Series(inst.ID) {
			if within(m.Time, start, end) {
				st.add(m.Value)
			}
		}
		st.put(values, "load")
		registered, n := 0, 0
		for _, s := range a.o.NRF.StatusSamples(inst.ID) {
			if within(s.At, start, end) {
				n++
				if s.Status == gen.NFStatusREGISTERED {
					registered++
				}
			}
		}
		if n > 0 {
			values["status_registered"] = float64(registered) / float64(n)
			values["status_samples"] = float64(n)
		}
		if len(values) == 0 {
			continue
		}
		out = append(out, a.point(store.SeriesNFLoad,
			map[string]string{store.SubjectNFType: inst.NFType, store.SubjectNFInstanceID: inst.ID}, start, values))
	}
	return out
}

func (a *Aggregator) resources(start, end time.Time) []store.HistoryPoint {
	if a.o.Resources == nil || a.o.NRF == nil {
		return nil
	}
	var out []store.HistoryPoint
	for _, inst := range a.o.NRF.Instances() {
		values := map[string]float64{}
		for _, m := range []struct {
			name   observation.MetricName
			prefix string
		}{{observation.NFCPUUsage, "cpu_cores"}, {observation.NFMemoryUsage, "memory_bytes"}} {
			var st stats
			for _, x := range a.o.Resources.InstanceSeries(inst.ID, m.name) {
				if within(x.Time, start, end) {
					st.add(x.Value)
				}
			}
			if st.n > 0 {
				values[m.prefix+"_mean"] = st.sum / float64(st.n)
				values[m.prefix+"_max"] = st.max
			}
		}
		if len(values) == 0 {
			continue
		}
		out = append(out, a.point(store.SeriesNFResource,
			map[string]string{store.SubjectNFType: inst.NFType, store.SubjectNFInstanceID: inst.ID}, start, values))
	}
	return out
}

func (a *Aggregator) sliceSessions(start, end time.Time) []store.HistoryPoint {
	if a.o.Slices == nil {
		return nil
	}
	var out []store.HistoryPoint
	for i, s := range a.o.Slices.Slices() {
		var st stats
		inconsistent := 0
		for _, x := range a.o.Slices.Samples(i) {
			if within(x.At, start, end) {
				st.add(float64(x.Sessions))
				if x.Inconsistent {
					inconsistent++
				}
			}
		}
		if st.n == 0 {
			continue
		}
		values := map[string]float64{}
		st.put(values, "sessions")
		values["sessions_last"] = st.last
		values["inconsistent_samples"] = float64(inconsistent)
		if s.Capacity > 0 {
			values["capacity"] = float64(s.Capacity)
		}
		out = append(out, a.point(store.SeriesSliceSessions,
			map[string]string{store.SubjectSnssai: sliceload.Key(s.Snssai)}, start, values))
	}
	return out
}

// sliceUEs: the UE count is a step function; the mean is weighted by time over the part of the
// bucket where a count is known.
func (a *Aggregator) sliceUEs(start, end time.Time) []store.HistoryPoint {
	if a.o.UEs == nil {
		return nil
	}
	var out []store.HistoryPoint
	for _, slc := range a.o.UESlices {
		if v, ok := stepValues(a.o.UEs.Samples(slc, start, end), start, end); ok {
			out = append(out, a.point(store.SeriesSliceUEs, map[string]string{store.SubjectSnssai: sliceload.Key(slc)}, start, v))
		}
	}
	return out
}

// taUEs: as sliceUEs, per tracking area.
func (a *Aggregator) taUEs(start, end time.Time) []store.HistoryPoint {
	if a.o.TAs == nil {
		return nil
	}
	var out []store.HistoryPoint
	for _, tai := range a.o.TAIs {
		if v, ok := stepValues(a.o.TAs.TASamples(tai, start, end), start, end); ok {
			out = append(out, a.point(store.SeriesTAUEs, map[string]string{store.SubjectTAI: tai}, start, v))
		}
	}
	return out
}

// stepValues are the time-weighted mean, maximum and last value of a UE count over [start, end),
// over the part where it is known; false when it is known nowhere.
func stepValues(samples []uecount.Sample, start, end time.Time) (map[string]float64, bool) {
	var weighted, known float64
	maxUEs, last := math.Inf(-1), 0.0
	for i, x := range samples {
		from := x.At
		if from.Before(start) {
			from = start
		}
		to := end
		if i+1 < len(samples) && samples[i+1].At.Before(end) {
			to = samples[i+1].At
		}
		if !to.After(from) {
			continue
		}
		d := to.Sub(from).Seconds()
		weighted += float64(x.UEs) * d
		known += d
		maxUEs = math.Max(maxUEs, float64(x.UEs))
		last = float64(x.UEs)
	}
	if known == 0 {
		return nil, false
	}
	return map[string]float64{"ues_mean": weighted / known, "ues_max": maxUEs, "ues_last": last, "known_seconds": known}, true
}

// drain returns the usage and event points of every bucket that ends at or before end and
// marks those buckets written.
func (a *Aggregator) drain(end time.Time) []store.HistoryPoint {
	a.mu.Lock()
	defer a.mu.Unlock()
	limit := end.UnixMilli()
	var out []store.HistoryPoint
	var keys []usageKey
	for k := range a.usage {
		if k.start+a.o.Interval.Milliseconds() <= limit {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].start < keys[j].start })
	for _, k := range keys {
		acc := a.usage[k]
		delete(a.usage, k)
		values := map[string]float64{
			"ul_bytes": acc.ulBytes, "dl_bytes": acc.dlBytes,
			"ul_packets": acc.ulPackets, "dl_packets": acc.dlPackets,
			"reports": acc.reports,
		}
		if acc.periodSeconds > 0 {
			values["session_seconds"] = acc.periodSeconds
		}
		if acc.peakReports > 0 {
			values["peak_reports"] = acc.peakReports
			values["ul_peak_bps_sum"], values["dl_peak_bps_sum"] = acc.ulPeakSum, acc.dlPeakSum
			values["ul_session_peak_bps_max"], values["dl_session_peak_bps_max"] = acc.ulPeakMax, acc.dlPeakMax
		}
		out = append(out, a.point(store.SeriesUPFUsage,
			map[string]string{store.SubjectUPF: k.upf, store.SubjectSnssai: k.slc}, time.UnixMilli(k.start).UTC(), values))
	}
	var ekeys []eventKey
	for k := range a.events {
		if k.start+a.o.Interval.Milliseconds() <= limit {
			ekeys = append(ekeys, k)
		}
	}
	sort.Slice(ekeys, func(i, j int) bool { return ekeys[i].start < ekeys[j].start })
	for _, k := range ekeys {
		n := a.events[k]
		delete(a.events, k)
		out = append(out, a.point(store.SeriesEEReports,
			map[string]string{store.SubjectKind: k.kind, store.SubjectEvent: k.event},
			time.UnixMilli(k.start).UTC(), map[string]float64{"reports": n}))
	}
	if w := end.Add(-a.o.Interval).UnixMilli(); w > a.written {
		a.written = w
	}
	return out
}

func within(t, start, end time.Time) bool { return !t.Before(start) && t.Before(end) }

type stats struct {
	n              int
	sum, max, last float64
	min            float64
}

func (s *stats) add(v float64) {
	if s.n == 0 || v > s.max {
		s.max = v
	}
	if s.n == 0 || v < s.min {
		s.min = v
	}
	s.n++
	s.sum += v
	s.last = v
}

func (s stats) put(values map[string]float64, prefix string) {
	if s.n == 0 {
		return
	}
	values[prefix+"_mean"] = s.sum / float64(s.n)
	values[prefix+"_max"] = s.max
	values[prefix+"_min"] = s.min
	values[prefix+"_count"] = float64(s.n)
}
