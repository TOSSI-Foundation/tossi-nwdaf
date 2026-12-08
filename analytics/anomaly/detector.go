// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package anomaly is the aggregate anomaly detection of the ML analytics: a
// NON-STANDARD extension. It is not a TS 23.288 analytics ID and has no Nnwdaf service or event:
// scores are exposed only as Prometheus gauges (nwdaf_anomaly_score, nwdaf_anomaly_flag) and in
// the operational log.
//
// Input: the one-minute history points as the history aggregator writes them (aggregates only,
// no UE identifier: an NF, target, slice, cause or cell, never a UE). For every (series, subject,
// value) it keeps a window of recent values and scores the newest with a robust z-score:
//
//	score = |x - median(window)| / max(1.4826 * MAD(window), MinScale, RelScale * |median|)
//
// MinScale keeps a flat series (MAD 0, a counter that is always 0) from turning every small
// change into an infinite score; RelScale does the same for large flat values. A value is
// flagged when the score reaches Threshold and the window holds at least MinPoints values.
//
// Mode "seasonal" (ModeSeasonal) compares a value with the same time of day instead of the
// recent window, so a load that follows a daily pattern (busy hours, or traffic that starts at
// fixed times) is not flagged where it always happens. Counts vary by a factor rather than by
// an amount, so it works on u(v) = asinh(v / MinScale): linear below MinScale, logarithmic
// above it (a factor of 2 is about 0.7 for large values). For the bin b and each phase offset
// j in -PhaseTolerance..PhaseTolerance it takes u of the bins b - d*day + j of the last
// SeasonDays days (d = 1..SeasonDays), their median M_j and MAD_j, and scores
//
//	score = min_j |u(x) - M_j| / max(1.4826 * MAD_j, RelScale)
//
// over the offsets with at least MinSeasons known days (RelScale is the smallest scale in u,
// roughly a relative change). The phase tolerance absorbs work that starts at a fixed time but
// ends up in the neighbouring bin, at the price of not seeing such work go missing. Without
// MinSeasons earlier days a value is scored 0 and never flagged (not enough data); the warm
// start reads SeasonDays of history, so a restart keeps the reference.
package anomaly

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// Defaults.
const (
	DefaultWindow    = 6 * time.Hour
	DefaultMinPoints = 30
	DefaultThreshold = 6.0
	DefaultMinScale  = 1.0
	DefaultRelScale  = 0.05
	// maxTracked bounds the tracked (series, subject, value) keys. A seasonal track holds
	// SeasonDays days of bins (8 bytes a bin: about 80 KB for 7 days of one-minute bins).
	maxTracked = 2000

	ModeWindow   = "window"
	ModeSeasonal = "seasonal"
	// Seasonal defaults.
	DefaultSeasonDays     = 7
	DefaultMinSeasons     = 1
	DefaultPhaseTolerance = 1
	DefaultSeasonalRel    = 0.15
	day                   = 24 * time.Hour
)

// Publisher receives the scores (metrics.Metrics implements it).
type Publisher interface {
	SetAnomaly(series, subject, value string, score float64, flagged bool)
	DeleteAnomaly(series, subject, value string)
}

// Options configures a Detector.
type Options struct {
	// Series are the history series scored (e.g. core_kpi, core_slice_kpi, core_cause, ran_cell).
	Series    []string
	Window    time.Duration
	MinPoints int
	Threshold float64
	MinScale  float64
	RelScale  float64
	// Mode is ModeWindow (default) or ModeSeasonal.
	Mode string
	// SeasonDays, MinSeasons and PhaseTolerance (in bins, 0 allowed) configure ModeSeasonal.
	SeasonDays     int
	MinSeasons     int
	PhaseTolerance int
	// Values, when not empty, limits the scored values to these names (any series).
	Values    []string
	Publisher Publisher
	// Store, when set, is read at Warm to fill the windows after a restart.
	Store store.History
}

type sample struct {
	at time.Time
	v  float64
}

type track struct {
	samples   []sample // in time order (ModeWindow)
	ring      *ring    // the last SeasonDays days (ModeSeasonal)
	last      time.Time
	flagged   bool
	published bool // a gauge is exported for it
}

// bookkeeping values are counts of the collectors themselves, not measurements: never scored.
var bookkeeping = map[string]bool{
	"scrapes":     true, // core KPI collector: scrapes in the minute
	"reports":     true, // RAN PM: OCUDU reports aggregated in the minute
	"ues_sampled": true, // RAN PM: UE entries in one report (VS.OCUDU.UeCountMean is the measurement)
}

// Score is one evaluation, for tests and logs.
type Score struct {
	Series, Subject, Value string
	At                     time.Time
	X, Median, Scale       float64
	Score                  float64
	Flagged                bool
	Points                 int
}

// Detector scores history points.
type Detector struct {
	o      Options
	series map[string]bool
	values map[string]bool
	mu     sync.Mutex
	tracks map[string]*track
}

// New returns a Detector.
func New(o Options) *Detector {
	if o.Window <= 0 {
		o.Window = DefaultWindow
	}
	if o.MinPoints <= 0 {
		o.MinPoints = DefaultMinPoints
	}
	if o.Threshold <= 0 {
		o.Threshold = DefaultThreshold
	}
	if o.MinScale <= 0 {
		o.MinScale = DefaultMinScale
	}
	if o.Mode == "" {
		o.Mode = ModeWindow
	}
	if o.RelScale <= 0 {
		o.RelScale = DefaultRelScale
		if o.Mode == ModeSeasonal {
			o.RelScale = DefaultSeasonalRel
		}
	}
	if o.SeasonDays <= 0 {
		o.SeasonDays = DefaultSeasonDays
	}
	if o.MinSeasons <= 0 {
		o.MinSeasons = DefaultMinSeasons
	}
	if o.PhaseTolerance < 0 {
		o.PhaseTolerance = 0
	}
	d := &Detector{o: o, series: map[string]bool{}, values: map[string]bool{}, tracks: map[string]*track{}}
	for _, s := range o.Series {
		d.series[s] = true
	}
	for _, v := range o.Values {
		d.values[v] = true
	}
	return d
}

func key(series, subject, value string) string { return series + "\x00" + subject + "\x00" + value }

func (d *Detector) seasonal() bool { return d.o.Mode == ModeSeasonal }

// unit names what Score.Points counts.
func (d *Detector) unit() string {
	if d.seasonal() {
		return "days"
	}
	return "points"
}

// horizon is how far back a track's values are used: the window, or SeasonDays days and the
// phase tolerance.
func (d *Detector) horizon(step time.Duration) time.Duration {
	if !d.seasonal() {
		return d.o.Window
	}
	return time.Duration(d.o.SeasonDays)*day + time.Duration(d.o.PhaseTolerance+1)*step
}

// Warm fills the windows from the store (points of the last Window before now), without
// publishing scores.
func (d *Detector) Warm(ctx context.Context, now time.Time) {
	if d.o.Store == nil {
		return
	}
	for s := range d.series {
		pts, err := d.o.Store.Range(ctx, store.HistoryQuery{Series: s, From: now.Add(-d.horizon(time.Minute)), To: now})
		if err != nil {
			logger.AppLog.Warnf("anomaly: warm start of %s: %v", s, err)
			continue
		}
		d.observe(pts, false)
	}
}

// ObserveWritten is called with the points the history has just written (series.WriteObserver).
func (d *Detector) ObserveWritten(points []store.HistoryPoint) { d.observe(points, true) }

func (d *Detector) observe(points []store.HistoryPoint, publish bool) []Score {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []Score
	for _, p := range points {
		if !d.series[p.Series] {
			continue
		}
		subject := p.Key()
		names := make([]string, 0, len(p.Values))
		for n := range p.Values {
			if bookkeeping[n] {
				continue
			}
			if len(d.values) > 0 && !d.values[n] {
				continue
			}
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			k := key(p.Series, subject, n)
			t := d.tracks[k]
			if t == nil {
				if len(d.tracks) >= maxTracked {
					continue
				}
				t = &track{}
				d.tracks[k] = t
			}
			x := p.Values[n]
			if d.seasonal() && !t.ring.fits(p.Interval) {
				// A new track, or a new bucket interval: the reference starts again.
				t.ring = newRing(d.o.SeasonDays, d.o.PhaseTolerance, p.Interval)
			}
			if !publish {
				// Warm start: older points may arrive after newer live ones; insert in order.
				if d.seasonal() {
					t.ring.put(p.Start, x)
					if p.Start.After(t.last) {
						t.last = p.Start
					}
				} else {
					t.insert(sample{at: p.Start, v: x}, d.o.Window)
				}
				continue
			}
			if !p.Start.After(t.last) && !t.last.IsZero() {
				continue // a repeated or late point: not scored
			}
			var sc Score
			ready := false
			if d.seasonal() {
				sc = d.seasonalScore(t, p.Series, subject, n, p.Start, x)
				ready = sc.Points >= d.o.MinSeasons
			} else {
				sc = d.score(t, p.Series, subject, n, p.Start, x)
				ready = sc.Points >= d.o.MinPoints
			}
			out = append(out, sc)
			if d.o.Publisher != nil && ready {
				d.o.Publisher.SetAnomaly(p.Series, subject, n, sc.Score, sc.Flagged)
				t.published = true
			}
			if sc.Flagged && !t.flagged {
				logger.AppLog.Warnf("anomaly (non-standard, %s): %s{%s} %s = %g at %s, expected %g, score %.1f >= %.1f over %d %s",
					d.o.Mode, p.Series, subject, n, x, p.Start.Format(time.RFC3339), sc.Median, sc.Score, d.o.Threshold, sc.Points, d.unit())
			} else if !sc.Flagged && t.flagged {
				logger.AppLog.Infof("anomaly cleared: %s{%s} %s = %g at %s (score %.1f)", p.Series, subject, n, x, p.Start.Format(time.RFC3339), sc.Score)
			}
			t.flagged = sc.Flagged
			if d.seasonal() {
				t.ring.put(p.Start, x)
				t.last = p.Start
				continue
			}
			t.samples = append(t.samples, sample{at: p.Start, v: x})
			t.last = p.Start
			cut := p.Start.Add(-d.o.Window)
			i := 0
			for i < len(t.samples) && t.samples[i].at.Before(cut) {
				i++
			}
			t.samples = t.samples[i:]
		}
		if publish {
			d.unpublishMissing(p.Series, subject, p.Values)
		}
	}
	return out
}

// unpublishMissing removes the gauges of a subject's values that this point does not carry
// (suppressed, omitted in a partial minute, or gone): an exported score is always that of the
// newest minute. Their windows are kept.
func (d *Detector) unpublishMissing(series, subject string, values map[string]float64) {
	prefix := series + "\x00" + subject + "\x00"
	for k, t := range d.tracks {
		if !t.published || !strings.HasPrefix(k, prefix) {
			continue
		}
		name := k[len(prefix):]
		if _, ok := values[name]; ok {
			continue
		}
		t.published, t.flagged = false, false
		if d.o.Publisher != nil {
			d.o.Publisher.DeleteAnomaly(series, subject, name)
		}
	}
}

// insert adds a sample in time order (a warm-start point), unless one with the same start exists.
func (t *track) insert(s sample, window time.Duration) {
	i := sort.Search(len(t.samples), func(i int) bool { return !t.samples[i].at.Before(s.at) })
	if i < len(t.samples) && t.samples[i].at.Equal(s.at) {
		return
	}
	t.samples = append(t.samples, sample{})
	copy(t.samples[i+1:], t.samples[i:])
	t.samples[i] = s
	if s.at.After(t.last) {
		t.last = s.at
	}
	cut := t.last.Add(-window)
	j := 0
	for j < len(t.samples) && t.samples[j].at.Before(cut) {
		j++
	}
	t.samples = t.samples[j:]
}

// score evaluates x against the window of t (before x is added).
func (d *Detector) score(t *track, series, subject, value string, at time.Time, x float64) Score {
	sc := Score{Series: series, Subject: subject, Value: value, At: at, X: x, Points: len(t.samples)}
	if len(t.samples) == 0 {
		return sc
	}
	vals := make([]float64, len(t.samples))
	for i, s := range t.samples {
		vals[i] = s.v
	}
	med := median(vals)
	dev := make([]float64, len(vals))
	for i, v := range vals {
		dev[i] = math.Abs(v - med)
	}
	mad := median(dev)
	scale := math.Max(1.4826*mad, math.Max(d.o.MinScale, d.o.RelScale*math.Abs(med)))
	sc.Median, sc.Scale = med, scale
	sc.Score = math.Abs(x-med) / scale
	sc.Flagged = sc.Points >= d.o.MinPoints && sc.Score >= d.o.Threshold
	return sc
}

// seasonalScore evaluates x at bin start at against the same phase of the earlier days (before
// x is added). Points is the number of days the chosen phase offset used; Median is the
// expected value and Scale the scale, both in the units of x.
func (d *Detector) seasonalScore(t *track, series, subject, value string, at time.Time, x float64) Score {
	sc := Score{Series: series, Subject: subject, Value: value, At: at, X: x}
	r := t.ring
	b := r.bin(at)
	c := d.o.MinScale
	ux := math.Asinh(x / c)
	best := math.Inf(1)
	us := make([]float64, 0, d.o.SeasonDays)
	dev := make([]float64, 0, d.o.SeasonDays)
	for j := -d.o.PhaseTolerance; j <= d.o.PhaseTolerance; j++ {
		us = us[:0]
		for k := 1; k <= d.o.SeasonDays; k++ {
			if v, ok := r.get(b - int64(k)*r.season + int64(j)); ok {
				us = append(us, math.Asinh(v/c))
			}
		}
		if len(us) < d.o.MinSeasons {
			continue
		}
		m := median(us)
		dev = dev[:0]
		for _, u := range us {
			dev = append(dev, math.Abs(u-m))
		}
		scale := math.Max(1.4826*median(dev), d.o.RelScale)
		if s := math.Abs(ux-m) / scale; s < best {
			best, sc.Points = s, len(us)
			sc.Median = c * math.Sinh(m)
			sc.Scale = scale
		}
	}
	if math.IsInf(best, 1) {
		return sc // not enough data: score 0, never flagged
	}
	sc.Score = best
	sc.Flagged = sc.Score >= d.o.Threshold
	return sc
}

// ring keeps the values of the last bins of one track, indexed by bin number (start / step),
// in float32 (8 bytes a bin with the bin number).
type ring struct {
	step   time.Duration
	season int64 // bins a day
	bins   []uint32
	vals   []float32
}

func newRing(days, tolerance int, step time.Duration) *ring {
	if step <= 0 {
		step = time.Minute
	}
	season := int64(day / step)
	n := int64(days)*season + int64(tolerance) + 1
	return &ring{step: step, season: season, bins: make([]uint32, n), vals: make([]float32, n)}
}

func (r *ring) fits(step time.Duration) bool {
	return r != nil && (step <= 0 || step == r.step)
}

func (r *ring) bin(at time.Time) int64 { return at.Unix() / int64(r.step/time.Second) }

func (r *ring) put(at time.Time, v float64) {
	b := r.bin(at)
	if b <= 0 {
		return
	}
	i := b % int64(len(r.bins))
	r.bins[i], r.vals[i] = uint32(b), float32(v)
}

func (r *ring) get(b int64) (float64, bool) {
	if b <= 0 {
		return 0, false
	}
	i := b % int64(len(r.bins))
	if int64(r.bins[i]) != b {
		return 0, false
	}
	return float64(r.vals[i]), true
}

func median(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// Forget removes tracks whose newest point is older than the window, and their gauges.
func (d *Detector) Forget(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for k, t := range d.tracks {
		if now.Sub(t.last) > d.horizon(time.Minute) {
			delete(d.tracks, k)
			if d.o.Publisher != nil {
				parts := strings.SplitN(k, "\x00", 3)
				d.o.Publisher.DeleteAnomaly(parts[0], parts[1], parts[2])
			}
		}
	}
}

// Run forgets stale tracks every few minutes until ctx ends.
func (d *Detector) Run(ctx context.Context) {
	tick := time.NewTicker(5 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			d.Forget(now)
		}
	}
}
