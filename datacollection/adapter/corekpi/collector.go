// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package corekpi is the Core KPI collector: it scrapes the Prometheus endpoints of the
// TossiCore NFs, keeps the allow-listed aggregate families only (UE-level families are discarded
// whole before parsing, filter.go), and turns them into one-minute aggregates for the history:
//
//   - core_kpi       {nfType, target}                     the KPI values of one NF
//   - core_slice_kpi {nfType, target, snssai}             the per-slice values
//   - core_cause     {nfType, target, procedure, cause}   rejects and releases by cause
//
// These are Core-NF telemetry, not RAN measurements, and not 3GPP OAM measurements: the names
// are ours (defs.go), the values are what the NF sources count.
package corekpi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// Defaults.
const (
	DefaultScrapeInterval = 15 * time.Second
	DefaultTimeout        = 5 * time.Second
	DefaultBucket         = time.Minute
	// maxBuckets bounds the buckets kept when nobody takes them (an hour).
	maxBuckets = 60
)

// Scrape results reported to the Recorder.
const (
	ScrapeOK      = "ok"
	ScrapeFailed  = "failed"
	ScrapeInvalid = "invalid"
)

// Target is one NF endpoint.
type Target struct {
	// Name identifies the target in the history ("amf"); lower case, bounded.
	Name   string
	NFType string // one of KnownNFTypes
	URL    string
}

// Recorder counts what the collector does (metrics.Metrics implements it).
type Recorder interface {
	ObserveCoreKPIScrape(target, result string)
	ObserveCoreKPIDenied(target, family string)
	// ObserveCoreKPILabelRejected counts a family whose samples carried a label key outside its
	// definitions' allow-list (the values were withheld for the bucket).
	ObserveCoreKPILabelRejected(target, family string)
}

// Options configures a Collector.
type Options struct {
	Targets  []Target
	Interval time.Duration // between scrapes of a target
	Timeout  time.Duration
	Bucket   time.Duration
	Client   *http.Client
	Clock    clock.Clock
	Recorder Recorder
	// Tap, when set, receives every scrape after it is accumulated: the target, the scrape time,
	// the filtered families (nil when the scrape failed) and whether it succeeded. It must not
	// keep or modify the families.
	Tap func(t Target, at time.Time, families map[string]*dto.MetricFamily, ok bool)
}

// valAcc accumulates one value over a bucket.
type valAcc struct {
	agg          agg
	total, max   float64
	n            int
	hsum, hcount float64
	seen         bool
}

func (v *valAcc) addGauge(x float64) {
	v.total += x
	v.n++
	if !v.seen || x > v.max {
		v.max = x
	}
	v.seen = true
}

func (v *valAcc) value() (float64, bool) {
	switch v.agg {
	case aggIncrease, aggChanges, aggHistCount:
		return v.total, v.seen
	case aggHistSum:
		return v.hsum, v.seen
	case aggDistinct:
		if v.n == 0 {
			return 0, false
		}
		return v.total / float64(v.n), true
	case aggMean, aggQuantile:
		if v.n == 0 {
			return 0, false
		}
		return v.total / float64(v.n), true
	case aggMax:
		return v.max, v.seen
	case aggHistMean:
		if v.hcount <= 0 {
			return 0, false
		}
		return v.hsum / v.hcount, true
	}
	return 0, false
}

// bucketAcc is one target's bucket.
type bucketAcc struct {
	kpi      map[string]*valAcc
	slices   map[string]map[string]*valAcc
	causes   map[string]map[string]float64 // procedure -> cause -> count
	scrapes  float64
	failures float64
	// partial: the target's first scrape (the counter baseline) fell in this bucket, so its
	// counter increases cover only part of the minute; they are left out.
	partial bool
	// afterGap: the first successful scrape after a failed one fell in this bucket: its counter
	// increases span the gap, so they are left out.
	afterGap bool
	// missing: values withheld for the bucket (a counter reset, a rejected label); causesMissing
	// the same for the cause counts of a procedure.
	missing       map[string]bool
	causesMissing map[string]bool
}

func newBucketAcc() *bucketAcc {
	return &bucketAcc{
		kpi: map[string]*valAcc{}, slices: map[string]map[string]*valAcc{}, causes: map[string]map[string]float64{},
		missing: map[string]bool{}, causesMissing: map[string]bool{},
	}
}

func (b *bucketAcc) acc(slice, value string, a agg) *valAcc {
	m := b.kpi
	if slice != "" {
		m = b.slices[slice]
		if m == nil {
			m = map[string]*valAcc{}
			b.slices[slice] = m
		}
	}
	v := m[value]
	if v == nil {
		v = &valAcc{agg: a}
		m[value] = v
	}
	return v
}

func (b *bucketAcc) addCause(procedure, cause string, n float64) {
	m := b.causes[procedure]
	if m == nil {
		m = map[string]float64{}
		b.causes[procedure] = m
	}
	if _, ok := m[cause]; !ok && len(m) >= MaxCausesPerProcedure {
		cause = "other"
	}
	m[cause] += n
}

// targetState is the last scrape of a target.
type targetState struct {
	scraped bool
	last    map[string]float64 // counter, histogram sum/count series -> last value
	changes map[string]float64 // aggChanges definitions -> last summed value
	buckets map[int64]*bucketAcc
	// gap: the last scrape failed; the next successful one's increases span it.
	gap bool
	// rebase: families whose counters must start a new baseline at their next accepted scrape
	// (their samples were rejected, so their last values were not kept).
	rebase map[string]bool
	// ever: the counter series ever seen (a series that vanishes and comes back is not new).
	ever map[string]bool
}

// maxEverSeries bounds targetState.ever; past it, the memory starts again (a returning series
// is then counted from zero once, as a new one would be).
const maxEverSeries = 100000

// Collector scrapes the targets.
type Collector struct {
	o       Options
	mu      sync.Mutex
	targets map[string]*targetState
}

// New returns a Collector; Run starts it.
func New(o Options) (*Collector, error) {
	if o.Interval <= 0 {
		o.Interval = DefaultScrapeInterval
	}
	if o.Timeout <= 0 {
		o.Timeout = DefaultTimeout
	}
	if o.Bucket <= 0 {
		o.Bucket = DefaultBucket
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Client == nil {
		o.Client = &http.Client{Timeout: o.Timeout}
	}
	c := &Collector{o: o, targets: map[string]*targetState{}}
	for _, t := range o.Targets {
		if err := ValidateTarget(t); err != nil {
			return nil, err
		}
		if _, dup := c.targets[t.Name]; dup {
			return nil, fmt.Errorf("corekpi: target %q twice", t.Name)
		}
		c.targets[t.Name] = &targetState{last: map[string]float64{}, changes: map[string]float64{}, buckets: map[int64]*bucketAcc{}}
	}
	return c, nil
}

// ValidateTarget checks a target's name, type and URL.
func ValidateTarget(t Target) error {
	if !targetName.MatchString(t.Name) {
		return fmt.Errorf("corekpi: target name %q (want %s)", t.Name, targetName)
	}
	known := false
	for _, k := range KnownNFTypes {
		known = known || k == t.NFType
	}
	if !known {
		return fmt.Errorf("corekpi: target %s: nfType %q (want one of %v)", t.Name, t.NFType, KnownNFTypes)
	}
	if !strings.HasPrefix(t.URL, "http://") && !strings.HasPrefix(t.URL, "https://") {
		return fmt.Errorf("corekpi: target %s: url %q", t.Name, t.URL)
	}
	return nil
}

var targetName = store.SubjectPattern(store.SubjectTarget)

// Run scrapes every target each Interval until ctx ends.
func (c *Collector) Run(ctx context.Context) {
	for {
		var wg sync.WaitGroup
		for _, t := range c.o.Targets {
			wg.Add(1)
			go func(t Target) {
				defer wg.Done()
				c.ScrapeOnce(ctx, t)
			}(t)
		}
		wg.Wait()
		select {
		case <-ctx.Done():
			return
		case <-c.o.Clock.After(c.o.Interval):
		}
	}
}

// Parse parses a filtered exposition. A TextParser keeps state, so each call has its own (the
// targets are scraped concurrently).
func Parse(body []byte) (map[string]*dto.MetricFamily, error) {
	p := expfmt.NewTextParser(model.LegacyValidation)
	return p.TextToMetricFamilies(bytes.NewReader(body))
}

// ScrapeOnce scrapes one target and accumulates the result.
func (c *Collector) ScrapeOnce(ctx context.Context, t Target) {
	// A collector fault must never stop the NWDAF: the scrape is counted as invalid instead.
	defer func() {
		if p := recover(); p != nil {
			logger.AppLog.Errorf("core KPI: scrape of %s panicked: %v", t.Name, p)
			if c.o.Recorder != nil {
				c.o.Recorder.ObserveCoreKPIScrape(t.Name, ScrapeInvalid)
			}
		}
	}()
	at := c.o.Clock.Now()
	body, err := c.fetch(ctx, t)
	result := ScrapeOK
	var families map[string]*dto.MetricFamily
	if err != nil {
		result = ScrapeFailed
		logger.AppLog.Debugf("core KPI: scraping %s failed: %v", t.Name, err)
	} else {
		var st FilterStats
		body, st, err = Filter(bytes.NewReader(body), allowedFamilies(t.NFType))
		if err == nil {
			for _, f := range st.Denied {
				if c.o.Recorder != nil {
					c.o.Recorder.ObserveCoreKPIDenied(t.Name, f)
				}
			}
			families, err = Parse(body)
		}
		if err != nil {
			result = ScrapeInvalid
			logger.AppLog.Warnf("core KPI: scrape of %s unusable: %v", t.Name, err)
		}
	}
	if c.o.Recorder != nil {
		c.o.Recorder.ObserveCoreKPIScrape(t.Name, result)
	}
	c.Accumulate(t, at, families, result == ScrapeOK)
	if c.o.Tap != nil {
		c.o.Tap(t, at, families, result == ScrapeOK)
	}
}

// CounterSample is one series of a counter family at one scrape: its label values by key.
type CounterSample struct {
	Labels map[string]string
	Value  float64
}

// CounterSamples returns the samples of the counter family name with only the label keys given
// (the others are dropped); nil when the family is absent.
func CounterSamples(families map[string]*dto.MetricFamily, name string, keys ...string) []CounterSample {
	f := families[name]
	if f == nil {
		return nil
	}
	var out []CounterSample
	for _, m := range f.GetMetric() {
		if m.GetCounter() == nil {
			continue
		}
		labels := map[string]string{}
		for _, lp := range m.GetLabel() {
			for _, k := range keys {
				if lp.GetName() == k {
					labels[k] = lp.GetValue()
				}
			}
		}
		out = append(out, CounterSample{Labels: labels, Value: m.GetCounter().GetValue()})
	}
	return out
}

func (c *Collector) fetch(ctx context.Context, t Target) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.o.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.URL, nil)
	if err != nil {
		return nil, err
	}
	// The text format only (no protobuf, no OpenMetrics), so the line filter applies.
	req.Header.Set("Accept", "text/plain;version=0.0.4")
	resp, err := c.o.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(ct, "text/plain") {
		return nil, fmt.Errorf("content type %q", ct)
	}
	var buf bytes.Buffer
	n, err := buf.ReadFrom(http.MaxBytesReader(nil, resp.Body, MaxScrapeBytes))
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, errors.New("empty scrape")
	}
	return buf.Bytes(), nil
}

// sample is one series of a family, reduced to what the definitions read.
type sample struct {
	labels       map[string]string
	value        float64 // counter, gauge, untyped
	hsum, hcount float64 // histogram, summary
	quantiles    map[float64]float64
	isHist       bool
}

func samplesOf(f *dto.MetricFamily) []sample {
	out := make([]sample, 0, len(f.GetMetric()))
	for _, m := range f.GetMetric() {
		s := sample{labels: map[string]string{}}
		for _, l := range m.GetLabel() {
			s.labels[l.GetName()] = l.GetValue()
		}
		switch {
		case m.Counter != nil:
			s.value = m.GetCounter().GetValue()
		case m.Gauge != nil:
			s.value = m.GetGauge().GetValue()
		case m.Untyped != nil:
			s.value = m.GetUntyped().GetValue()
		case m.Histogram != nil:
			s.isHist = true
			s.hsum, s.hcount = m.GetHistogram().GetSampleSum(), float64(m.GetHistogram().GetSampleCount())
		case m.Summary != nil:
			s.isHist = true
			s.hsum, s.hcount = m.GetSummary().GetSampleSum(), float64(m.GetSummary().GetSampleCount())
			s.quantiles = map[float64]float64{}
			for _, q := range m.GetSummary().GetQuantile() {
				s.quantiles[q.GetQuantile()] = q.GetValue()
			}
		}
		out = append(out, s)
	}
	return out
}

func seriesKey(family string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(family)
	for _, k := range keys {
		b.WriteString("|" + k + "=" + labels[k])
	}
	return b.String()
}

// increase is the counter increase since the last scrape: from zero for a series never seen
// before (a counter vector creates a series at its first increment). A series that went down was
// reset (an NF restart), and one that was seen before, vanished and came back has an unknown
// increase: reset is true in both cases, and the bucket's value is withheld.
func increase(last, next map[string]float64, ever map[string]bool, key string, v float64, firstScrape bool) (x float64, ok, reset bool) {
	next[key] = v
	prev, seen := last[key]
	everSeen := ever[key]
	ever[key] = true
	switch {
	case !seen && firstScrape:
		return 0, false, false
	case !seen && everSeen:
		return 0, false, true
	case !seen:
		return v, true, false
	case v < prev:
		return 0, false, true
	default:
		return v - prev, true, false
	}
}

// counterLike: the value is an increase between scrapes (it needs a baseline).
func counterLike(a agg) bool {
	return a == aggIncrease || a == aggHistMean || a == aggHistCount || a == aggHistSum
}

// labelsAllowed checks a sample's label keys against a definition's allow-list.
func labelsAllowed(labels map[string]string, allowed []string) (string, bool) {
	for k := range labels {
		if identifierLabels[k] || !slices.Contains(allowed, k) {
			return k, false
		}
	}
	return "", true
}

// Accumulate adds one scrape (families nil when it failed) taken at time at.
func (c *Collector) Accumulate(t Target, at time.Time, families map[string]*dto.MetricFamily, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.targets[t.Name]
	if st == nil {
		return
	}
	start := at.UTC().Truncate(c.o.Bucket).UnixMilli()
	b := st.buckets[start]
	if b == nil {
		b = newBucketAcc()
		st.buckets[start] = b
		c.trim(st)
	}
	b.scrapes++
	if !ok {
		// The bucket of a failed scrape has no values, and the next increases span the gap.
		b.failures++
		st.gap = true
		return
	}
	first := !st.scraped
	if first {
		b.partial = true
	}
	if st.gap && !first {
		b.afterGap = true
	}
	st.gap = false
	if st.rebase == nil {
		st.rebase = map[string]bool{}
	}
	if st.ever == nil || len(st.ever) > maxEverSeries {
		st.ever = map[string]bool{}
	}
	// An NF restart seen through its start time: counters may have climbed past their old values
	// already (no decrease to detect), so the bucket's counter values are withheld.
	if f := families["process_start_time_seconds"]; f != nil && !first {
		now := 0.0
		for _, s := range samplesOf(f) {
			now += s.value
		}
		if prev, ok := st.changes["restarts"]; ok && prev != now {
			b.afterGap = true
		}
	}
	next := map[string]float64{}
	rejected := map[string]bool{}
	for _, d := range defsFor(t.NFType) {
		f := families[d.Family]
		if f == nil {
			continue // the family is absent (an NF without that instrumentation): no value
		}
		samples := samplesOf(f)
		bad := ""
		for _, s := range samples {
			if k, okl := labelsAllowed(s.labels, d.Labels); !okl {
				bad = k
				break
			}
		}
		if bad != "" {
			b.missing[d.Value] = true
			if d.CauseLabel != "" {
				b.causesMissing[d.Procedure] = true
			}
			if !rejected[d.Family] {
				rejected[d.Family] = true
				logger.AppLog.Warnf("core KPI: %s: family %s has label %q outside its allow-list: values withheld", t.Name, d.Family, bad)
				if c.o.Recorder != nil {
					c.o.Recorder.ObserveCoreKPILabelRejected(t.Name, d.Family)
				}
			}
			continue
		}
		famFirst := first || st.rebase[d.Family]
		if st.rebase[d.Family] && !first && counterLike(d.Agg) {
			// The minute the new baseline is taken in misses the interval before it.
			b.missing[d.Value] = true
			if d.CauseLabel != "" {
				b.causesMissing[d.Procedure] = true
			}
		}
		perSlice := map[string]float64{}
		total, found, reset := 0.0, false, false
		var hsum, hcount float64
		distinct := map[string]bool{}
		for _, s := range samples {
			if !d.Match.matches(s.labels) {
				continue
			}
			slice := ""
			if d.SliceLabel != "" {
				slice = NormalizeSnssai(s.labels[d.SliceLabel], d.SliceFormat)
			}
			key := seriesKey(d.Family, s.labels)
			var x float64
			use := true
			switch d.Agg {
			case aggIncrease:
				var r bool
				x, use, r = increase(st.last, next, st.ever, key, s.value, famFirst)
				reset = reset || r
				if use && d.CauseLabel != "" && x > 0 {
					b.addCause(d.Procedure, NormalizeCause(s.labels[d.CauseLabel]), x)
				}
			case aggMean, aggMax, aggChanges:
				x = s.value
			case aggDistinct:
				if s.value > 0 {
					distinct[s.labels[d.DistinctLabel]] = true
				}
				continue
			case aggQuantile:
				q, okq := s.quantiles[d.Quantile]
				// A read-and-clear summary with nothing observed in its window reports 0 for every
				// quantile (the UPF's idle intervals): no observation, not a zero latency.
				if !okq || math.IsNaN(q) || (s.isHist && s.hcount == 0) {
					use = false
				}
				x = q
			case aggHistMean, aggHistCount, aggHistSum:
				ds, oks, r1 := increase(st.last, next, st.ever, key+"|sum", s.hsum, famFirst)
				dc, okc, r2 := increase(st.last, next, st.ever, key+"|count", s.hcount, famFirst)
				reset = reset || r1 || r2
				if !oks || !okc {
					use = false
				}
				hsum += ds
				hcount += dc
				x = dc
				if use && slice != "" {
					sa := b.acc(slice, d.Value, d.Agg)
					sa.hsum += ds
					sa.hcount += dc
					sa.total += dc
					sa.seen = true
				}
			}
			if !use {
				continue
			}
			found = true
			total += x
			if slice != "" {
				perSlice[slice] += x
			}
		}
		if reset {
			// A reset inside the bucket: the increase over the minute is not known.
			b.missing[d.Value] = true
			if d.CauseLabel != "" {
				b.causesMissing[d.Procedure] = true
			}
		}
		switch d.Agg {
		case aggIncrease:
			if famFirst {
				continue
			}
			// Present but nothing matched (or nothing new): an explicit zero.
			if !d.SliceOnly {
				a := b.acc("", d.Value, d.Agg)
				a.total += total
				a.seen = true
			}
			for slice, x := range perSlice {
				sa := b.acc(slice, d.Value, d.Agg)
				sa.total += x
				sa.seen = true
			}
		case aggMean, aggMax:
			if !d.SliceOnly {
				b.acc("", d.Value, d.Agg).addGauge(total)
			}
			for slice, x := range perSlice {
				b.acc(slice, d.Value, d.Agg).addGauge(x)
			}
		case aggDistinct:
			b.acc("", d.Value, d.Agg).addGauge(float64(len(distinct)))
		case aggQuantile:
			if found {
				b.acc("", d.Value, d.Agg).addGauge(total)
			}
		case aggChanges:
			prev, okp := st.changes[d.Value]
			st.changes[d.Value] = total
			a := b.acc("", d.Value, d.Agg)
			a.seen = true
			if okp && prev != total {
				a.total++
			}
		case aggHistMean, aggHistCount, aggHistSum:
			if found && !d.SliceOnly {
				a := b.acc("", d.Value, d.Agg)
				a.hsum += hsum
				a.hcount += hcount
				a.total += hcount
				a.seen = true
			}
		}
	}
	for _, d := range defsFor(t.NFType) {
		if families[d.Family] == nil {
			continue
		}
		if rejected[d.Family] {
			st.rebase[d.Family] = true
		} else {
			delete(st.rebase, d.Family)
		}
	}
	// Keep the counters of the series seen now (a vanished series is forgotten).
	st.last = next
	st.scraped = true
}

func (c *Collector) trim(st *targetState) {
	if len(st.buckets) <= maxBuckets {
		return
	}
	keys := make([]int64, 0, len(st.buckets))
	for k := range st.buckets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, k := range keys[:len(keys)-maxBuckets] {
		delete(st.buckets, k)
	}
}

// TakePoints removes and returns the history points of every bucket that ended at or before end.
func (c *Collector) TakePoints(end time.Time) []store.HistoryPoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	limit := end.UnixMilli()
	var out []store.HistoryPoint
	for _, t := range c.o.Targets {
		st := c.targets[t.Name]
		keys := make([]int64, 0, len(st.buckets))
		for k := range st.buckets {
			if k+c.o.Bucket.Milliseconds() <= limit {
				keys = append(keys, k)
			}
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		for _, k := range keys {
			b := st.buckets[k]
			delete(st.buckets, k)
			out = append(out, c.points(t, time.UnixMilli(k).UTC(), b)...)
		}
	}
	return out
}

func (c *Collector) points(t Target, start time.Time, b *bucketAcc) []store.HistoryPoint {
	base := func(extra map[string]string) map[string]string {
		s := map[string]string{store.SubjectNFType: t.NFType, store.SubjectTarget: t.Name}
		for k, v := range extra {
			s[k] = v
		}
		return s
	}
	values := map[string]float64{"scrapes": b.scrapes, "scrape_failures": b.failures}
	// A bucket with a failed scrape has no values. Counter-derived values need a full minute
	// after the baseline (partial) and no gap; a withheld value is missing, never 0.
	gaugeLike := func(v *valAcc) bool {
		return v.agg == aggMean || v.agg == aggMax || v.agg == aggQuantile || v.agg == aggDistinct
	}
	keep := func(name string, v *valAcc) bool {
		switch {
		case b.missing[name]:
			return false
		case v.agg == aggChanges:
			// A restart count is an event, not a rate over the minute: kept whatever else failed.
			return true
		case b.failures > 0:
			return false
		case b.partial || b.afterGap:
			return gaugeLike(v)
		}
		return true
	}
	for name, v := range b.kpi {
		if !keep(name, v) {
			continue
		}
		if x, ok := v.value(); ok {
			values[name] = x
		}
	}
	out := []store.HistoryPoint{{Series: store.SeriesCoreKPI, Subject: base(nil), Start: start, Interval: c.o.Bucket, Values: values}}
	for slice, m := range b.slices {
		sv := map[string]float64{}
		for name, v := range m {
			if !keep(name, v) {
				continue
			}
			if x, ok := v.value(); ok {
				sv[name] = x
			}
		}
		if len(sv) > 0 {
			out = append(out, store.HistoryPoint{
				Series: store.SeriesCoreSliceKPI, Subject: base(map[string]string{store.SubjectSnssai: slice}),
				Start: start, Interval: c.o.Bucket, Values: sv,
			})
		}
	}
	for proc, m := range b.causes {
		if b.partial || b.afterGap || b.failures > 0 {
			break
		}
		if b.causesMissing[proc] {
			continue
		}
		for cause, n := range m {
			out = append(out, store.HistoryPoint{
				Series:  store.SeriesCoreCause,
				Subject: base(map[string]string{store.SubjectProcedure: proc, store.SubjectCause: cause}),
				Start:   start, Interval: c.o.Bucket, Values: map[string]float64{"count": n},
			})
		}
	}
	return out
}

// Targets returns the configured targets.
func (c *Collector) Targets() []Target { return append([]Target(nil), c.o.Targets...) }
