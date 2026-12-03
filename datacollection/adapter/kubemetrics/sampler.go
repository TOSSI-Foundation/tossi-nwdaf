// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package kubemetrics

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Provenance constants of every measurement this package makes.
const (
	Collector = "kubernetes/metrics.k8s.io"
	// SpecRef names the 3GPP data item the values stand for. The TS 28.552 clause is not
	// verified against its text; TS 23.288 V18.13.0 Table 6.5.2-1 cites it as the NF resource
	// usage input.
	SpecRef = "TS 28.552 §5.7 NF resource usage (mapped); TS 23.288 Table 6.5.2-1"

	resourceCPU    = "cpu"
	resourceMemory = "memory"

	// maxSeriesLen caps one series whatever the retention: 24 h at 30 s is 2880 samples.
	maxSeriesLen = 4096
)

// Results reported to the Recorder.
const (
	PollOK          = "ok"
	PollForbidden   = "forbidden"
	PollUnavailable = "unavailable"
	PollInvalid     = "invalid"
	PollTimeout     = "timeout"
	PollError       = "error"

	SampleStored    = "stored"
	SampleStale     = "stored_stale"
	SampleDuplicate = "duplicate"
	SampleInvalid   = "invalid"
	SampleMissing   = "missing"
)

// Lister is the metrics API (Client, or a fake in tests).
type Lister interface {
	List(ctx context.Context) (PodMetricsList, error)
	Namespace() string
}

// Recorder receives the sampler's counters (metrics.Metrics implements it).
type Recorder interface {
	ObserveResourceMetricsPoll(result string)
	ObserveResourceMetricsSample(workload, result string)
}

// Options configures a Sampler. Interval, Timeout, Retention and StaleAfter must be
// positive (the configuration loader sets and checks them).
type Options struct {
	Lister    Lister
	Resolver  Resolver
	Workloads []Workload
	LabelKey  string // pod label holding Workload.App; "app" when empty
	Clock     clock.Clock
	Interval  time.Duration
	Timeout   time.Duration
	Retention time.Duration
	// StaleAfter: a sample whose API timestamp is older than this when read is kept with
	// observation.QualityStale; one dated more than this in the future is rejected.
	StaleAfter time.Duration
	Recorder   Recorder
	Heartbeat  func(time.Duration) // liveness watchdog; may be nil
}

// Sampler polls the metrics API and keeps a bounded window of measurements per workload
// and metric, in memory only: nothing survives a restart, and nothing older than the
// retention is kept.
type Sampler struct {
	o Options

	mu          sync.Mutex
	series      map[seriesKey][]observation.Measurement
	lastTS      map[string]time.Time // newest stored API timestamp per workload
	lastSuccess time.Time
	lastErr     error
}

type seriesKey struct {
	workload string
	name     observation.MetricName
}

// New returns a Sampler; Run starts it.
func New(o Options) *Sampler {
	if o.LabelKey == "" {
		o.LabelKey = "app"
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	return &Sampler{o: o, series: map[seriesKey][]observation.Measurement{}, lastTS: map[string]time.Time{}}
}

// Run polls every Interval until ctx ends.
func (s *Sampler) Run(ctx context.Context) {
	for {
		if s.o.Heartbeat != nil {
			s.o.Heartbeat(s.o.Interval + s.o.Timeout)
		}
		// A failed poll is counted and logged by Poll; the loop just tries again.
		if err := s.Poll(ctx); err != nil {
			logger.TelemetryLog.Debugw("Resource metrics poll", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.o.Clock.After(s.o.Interval):
		}
	}
}

// Poll reads the metrics API once and stores the new measurements. It returns the list
// error, if any; per-workload problems are counted, not returned.
func (s *Sampler) Poll(ctx context.Context) error {
	lctx, cancel := context.WithTimeout(ctx, s.o.Timeout)
	list, err := s.o.Lister.List(lctx)
	cancel()
	now := s.o.Clock.Now()
	if err != nil {
		s.observePoll(pollResult(ctx, err))
		s.mu.Lock()
		// Warn once per outage, not on every poll.
		if s.lastErr == nil {
			logger.TelemetryLog.Warnw("Resource metrics could not be read", "error", err)
		} else {
			logger.TelemetryLog.Debugw("Resource metrics could not be read", "error", err)
		}
		s.lastErr = err
		s.mu.Unlock()
		return err
	}
	s.observePoll(PollOK)

	pods := map[string][]PodMetrics{}
	for _, p := range list.Items {
		if app := p.Metadata.Labels[s.o.LabelKey]; app != "" {
			pods[app] = append(pods[app], p)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastErr != nil {
		logger.TelemetryLog.Infow("Resource metrics readable again", "pods", len(list.Items))
	}
	s.lastSuccess, s.lastErr = now, nil
	for _, w := range s.o.Workloads {
		s.addWorkload(w, pods[w.App], now, s.o.Lister.Namespace())
	}
	s.prune(now)
	return nil
}

func pollResult(ctx context.Context, err error) string {
	switch {
	case errors.Is(err, ErrForbidden):
		return PollForbidden
	case errors.Is(err, ErrUnavailable):
		return PollUnavailable
	case errors.Is(err, ErrInvalidResponse):
		return PollInvalid
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return PollTimeout
	default:
		return PollError
	}
}

// addWorkload sums the usage of a workload's pods into one CPU and one memory measurement.
// Caller holds s.mu.
func (s *Sampler) addWorkload(w Workload, pods []PodMetrics, now time.Time, namespace string) {
	if len(pods) == 0 {
		s.observeSample(w.App, SampleMissing)
		return
	}
	var (
		ts            time.Time
		window        time.Duration
		cpu, mem      float64
		cpuOK, memOK  bool
		quality       observation.Quality
		partialCPU    bool
		partialMemory bool
	)
	for i, p := range pods {
		win, err := time.ParseDuration(p.Window)
		if err != nil || win <= 0 || p.Timestamp.IsZero() {
			s.observeSample(w.App, SampleInvalid)
			return
		}
		// Several pods (a rolling update): the oldest timestamp and the longest window, so
		// that staleness is judged on the oldest part of the sum.
		if i == 0 || p.Timestamp.Before(ts) {
			ts = p.Timestamp
		}
		if win > window {
			window = win
		}
		if len(p.Containers) == 0 {
			partialCPU, partialMemory = true, true
		}
		for _, c := range p.Containers {
			if v, ok := usage(c, resourceCPU); ok {
				cpu, cpuOK = cpu+v, true
			} else {
				partialCPU = true
			}
			if v, ok := usage(c, resourceMemory); ok {
				mem, memOK = mem+v, true
			} else {
				partialMemory = true
			}
		}
	}
	if !cpuOK && !memOK {
		s.observeSample(w.App, SampleInvalid)
		return
	}
	if age := now.Sub(ts); age < -s.o.StaleAfter {
		// Dated in the future beyond the tolerance: the clocks disagree, the time is unusable.
		s.observeSample(w.App, SampleInvalid)
		return
	} else if age > s.o.StaleAfter {
		quality |= observation.QualityStale
	}
	if !ts.After(s.lastTS[w.App]) {
		// metrics-server refreshes about every 15 s; a poll within that time sees the
		// same sample again, and an older one is never stored after a newer one.
		s.observeSample(w.App, SampleDuplicate)
		return
	}
	if len(pods) > 1 {
		quality |= observation.QualityMultipleSources
	}
	id, q := resolveInstance(s.o.Resolver, w, namespace)
	quality |= q

	scope := observation.Scope{NFType: w.NFType, NFInstanceID: id, Workload: w.App}
	prov := observation.Provenance{
		Collector: Collector, Basis: observation.BasisMapped3GPP, SpecRef: SpecRef,
		Interval: window, Collected: now, Quality: quality,
	}
	if cpuOK {
		p := prov
		if partialCPU {
			p.Quality |= observation.QualityPartial
		}
		s.append(observation.Measurement{
			Time: ts, Name: observation.NFCPUUsage, Unit: observation.UnitCores, Value: cpu, Scope: scope, Prov: p,
		})
	}
	if memOK {
		p := prov
		if partialMemory {
			p.Quality |= observation.QualityPartial
		}
		s.append(observation.Measurement{
			Time: ts, Name: observation.NFMemoryUsage, Unit: observation.UnitBytes, Value: mem, Scope: scope, Prov: p,
		})
	}
	s.lastTS[w.App] = ts
	if quality.Has(observation.QualityStale) {
		s.observeSample(w.App, SampleStale)
	} else {
		s.observeSample(w.App, SampleStored)
	}
}

func usage(c ContainerMetrics, resource string) (float64, bool) {
	raw, ok := c.Usage[resource]
	if !ok {
		return 0, false
	}
	v, err := ParseQuantity(raw)
	if err != nil {
		return 0, false
	}
	return v, true
}

// append adds m to its series. Caller holds s.mu.
func (s *Sampler) append(m observation.Measurement) {
	k := seriesKey{m.Scope.Workload, m.Name}
	ser := append(s.series[k], m)
	if len(ser) > maxSeriesLen {
		ser = append([]observation.Measurement(nil), ser[len(ser)-maxSeriesLen:]...)
	}
	s.series[k] = ser
}

// prune drops what is older than the retention, by the source's time. Caller holds s.mu.
func (s *Sampler) prune(now time.Time) {
	limit := now.Add(-s.o.Retention)
	for k, ser := range s.series {
		i := sort.Search(len(ser), func(i int) bool { return !ser[i].Time.Before(limit) })
		switch {
		case i == len(ser):
			delete(s.series, k)
		case i > 0:
			s.series[k] = append([]observation.Measurement(nil), ser[i:]...)
		}
	}
}

// Series returns a copy of one series, oldest first.
func (s *Sampler) Series(workload string, name observation.MetricName) []observation.Measurement {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]observation.Measurement(nil), s.series[seriesKey{workload, name}]...)
}

// InstanceSeries returns, oldest first, the measurements of one metric attributed to an NF
// instance (resolved through the inventory; unresolved workloads are never attributed).
func (s *Sampler) InstanceSeries(nfInstanceID string, name observation.MetricName) []observation.Measurement {
	if nfInstanceID == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []observation.Measurement
	for k, ser := range s.series {
		if k.name != name {
			continue
		}
		for _, m := range ser {
			if m.Scope.NFInstanceID == nfInstanceID {
				out = append(out, m)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out
}

// Latest returns the newest measurement of every series, ordered by workload then name.
func (s *Sampler) Latest() []observation.Measurement {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]observation.Measurement, 0, len(s.series))
	for _, ser := range s.series {
		out = append(out, ser[len(ser)-1])
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Scope.Workload != out[j].Scope.Workload {
			return out[i].Scope.Workload < out[j].Scope.Workload
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// Status returns when the last poll succeeded and the error of the last poll (nil when it
// succeeded).
func (s *Sampler) Status() (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSuccess, s.lastErr
}

func (s *Sampler) observePoll(result string) {
	if s.o.Recorder != nil {
		s.o.Recorder.ObserveResourceMetricsPoll(result)
	}
}

func (s *Sampler) observeSample(workload, result string) {
	if s.o.Recorder != nil {
		s.o.Recorder.ObserveResourceMetricsSample(workload, result)
	}
}
