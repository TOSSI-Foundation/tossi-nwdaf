// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package accuracy monitors the accuracy of the predictions (TS 23.288
// V18.13.0 clause 5C.1: "the number of correct predictions out of all predictions and the
// corresponding number of samples").
//
// Every prediction the forecast.Predictor makes is recorded (Record). Once its validity period
// has passed and the history holds it, it is compared with the observed mean of the same series
// over the same period: it is correct when the observed mean lies inside the prediction's
// interval (the mean of the bins' 10 % to 90 % bounds), or, for a prediction without an interval,
// within Tolerance of the predicted mean. How a prediction is judged correct is left to the
// implementation by TS 23.288 clause 5C.1 NOTE 3.
//
// Confidence (forecast.ConfidenceSource) is 100 × the share of correct predictions among the last
// Window evaluated predictions of the same model key, model and horizon bucket, once at least
// MinEvaluated were evaluated; before that there is none, and the predictions carry 0. A new
// model (or the baseline taking over) thus starts from no evidence instead of inheriting the
// accuracy of another. Predictions of the same key, model and bins (a consumer asking again) are
// evaluated once, so that repeated requests do not count as more evidence.
//
// The evaluated outcomes are kept in the store (Options.Store, collection prediction_accuracy;
// aggregates only: keys name series of NF types, slices and tracking areas) and restored by Load,
// so a restart keeps the confidence. The predictions still waiting for their period to end are
// kept too when Options.Pending is set (collection prediction_pending), with whether they were
// a shadow model's and their paired baseline. A kept prediction is deleted only once it has been
// judged and its outcome stored, or once it can no longer be judged (too little history for
// its period, or its ground truth still unreadable MaxJudgeDelay after the period ended).
package accuracy

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// Defaults.
const (
	DefaultWindow       = 100
	DefaultMinEvaluated = 30
	DefaultTolerance    = 5.0
	DefaultInterval     = time.Minute
	// DefaultSettle is how long after a prediction's period ends its ground truth is read: the
	// history writes a bucket a delay after it ends.
	DefaultSettle = 2 * time.Minute
	maxPending    = 20_000
	// MaxJudgeDelay: a prediction whose ground truth cannot be read (a history error) is tried
	// again at every pass until this long after its period ended, then dropped.
	MaxJudgeDelay = 24 * time.Hour
	// minCoverage: a period whose history covers less than this share of its bins is not judged.
	minCoverage = 0.5
)

// Horizon buckets: predictions are judged per bucket of how far ahead they reached.
var buckets = []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour}

func bucketOf(h time.Duration) time.Duration {
	for _, b := range buckets {
		if h <= b {
			return b
		}
	}
	return buckets[len(buckets)-1]
}

// Recorder counts evaluations (metrics.Metrics implements it).
type Recorder interface {
	ObservePredictionEvaluated(key string, bucket time.Duration, correct bool)
	SetPredictionAccuracy(key string, bucket time.Duration, accuracy float64, n int)
}

// Options configures a Monitor.
type Options struct {
	History      store.History
	Clock        clock.Clock
	Window       int
	MinEvaluated int
	Tolerance    float64
	Interval     time.Duration
	Settle       time.Duration
	Step         time.Duration
	Recorder     Recorder
	// Store, when set, keeps the evaluated outcomes across restarts.
	Store store.Accuracy
	// Pending, when set, keeps the predictions not judged yet across restarts: they are
	// written at the next evaluation pass (at most Interval after they were made) and deleted
	// once judged.
	Pending store.PendingPredictions
}

type groupKey struct {
	key, model string
	bucket     time.Duration
}

// recordKey identifies a prediction for de-duplication: the same key, model and bins.
type recordKey struct {
	key, model string
	start, end int64
}

// Info is the accuracy of one model key, model and horizon bucket.
type Info struct {
	Key       string
	Model     string
	Bucket    time.Duration
	Evaluated int // in the window
	Correct   int
	MAE       float64
}

type outcome struct {
	correct bool
	absErr  float64
	at      time.Time // when it was judged (zero if restored from before it was kept)
	pair    *store.AccuracyPair
}

// EvidenceWindow is how many evaluated predictions of a group are kept (and stored) for the
// dependency-aware lifecycle evidence (Assess); Confidence, Tally, TallyModel and Accuracy use the
// last Window of them only, as before.
const EvidenceWindow = store.MaxAccuracyOutcomes

func (m *Monitor) recent(rs []outcome) []outcome {
	if len(rs) > m.o.Window {
		return rs[len(rs)-m.o.Window:]
	}
	return rs
}

// Monitor records predictions and evaluates them.
type Monitor struct {
	o Options

	mu      sync.Mutex
	unsaved []forecast.Record // recorded since the last pass, not in Pending yet
	pending []forecast.Record
	seen    map[recordKey]bool // the pending predictions
	// unpersisted: per group, the kept pending predictions (IDs) judged into it whose outcome is
	// not in Store yet; undeleted: kept predictions to delete (judged and stored, or dropped)
	// whose delete failed. Both are retried at every pass.
	unpersisted map[groupKey][]string
	undeleted   []string
	results     map[groupKey][]outcome
	// inferences counts, per key and model, the predictions made since this process started
	// (every Record, before de-duplication: a repeated request is an inference performed too).
	inferences map[[2]string]uint64
}

// New returns a Monitor; Run evaluates.
func New(o Options) *Monitor {
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Window <= 0 {
		o.Window = DefaultWindow
	}
	if o.MinEvaluated <= 0 {
		o.MinEvaluated = DefaultMinEvaluated
	}
	if o.Tolerance <= 0 {
		o.Tolerance = DefaultTolerance
	}
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Settle <= 0 {
		o.Settle = DefaultSettle
	}
	if o.Step <= 0 {
		o.Step = time.Minute
	}
	return &Monitor{o: o, results: map[groupKey][]outcome{}, seen: map[recordKey]bool{}, unpersisted: map[groupKey][]string{}}
}

// Load restores the evaluated outcomes kept in the store.
func (m *Monitor) Load(ctx context.Context) error {
	if m.o.Pending != nil {
		ps, err := m.o.Pending.All(ctx)
		if err != nil {
			return err
		}
		sort.Slice(ps, func(i, j int) bool { return ps[i].Made.Before(ps[j].Made) })
		m.mu.Lock()
		for _, p := range ps {
			r := recordOf(p)
			k := m.recordKeyOf(r)
			if m.seen[k] || len(m.pending) >= maxPending {
				continue
			}
			m.seen[k] = true
			m.pending = append(m.pending, r)
		}
		m.mu.Unlock()
	}
	if m.o.Store == nil {
		return nil
	}
	groups, err := m.o.Store.All(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, g := range groups {
		rs := make([]outcome, 0, len(g.Outcomes))
		for _, o := range g.Outcomes {
			rs = append(rs, outcome{correct: o.Correct, absErr: o.AbsErr, at: o.At, pair: o.Pair})
		}
		if len(rs) > EvidenceWindow {
			rs = rs[len(rs)-EvidenceWindow:]
		}
		m.results[groupKey{g.Key, g.Model, g.Bucket}] = rs
	}
	return nil
}

func (m *Monitor) recordKeyOf(r forecast.Record) recordKey {
	return recordKey{r.Key, r.Model, r.Valid.Start.Truncate(m.o.Step).Unix(), r.Valid.End.Truncate(m.o.Step).Unix()}
}

// Record implements forecast.Log.
func (m *Monitor) Record(r forecast.Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.inferences == nil {
		m.inferences = map[[2]string]uint64{}
	}
	if !r.Shadow { // a shadow prediction is not served: not an inference of the model in use
		m.inferences[[2]string{r.Key, r.Model}]++
	}
	k := m.recordKeyOf(r)
	if m.seen[k] {
		return
	}
	if len(m.pending) >= maxPending {
		delete(m.seen, m.recordKeyOf(m.pending[0]))
		m.pending = m.pending[1:]
	}
	m.seen[k] = true
	m.pending = append(m.pending, r)
	if m.o.Pending != nil && len(m.unsaved) < maxPending {
		m.unsaved = append(m.unsaved, r)
	}
}

func pendingOf(r forecast.Record) store.PendingPrediction {
	p := store.PendingPrediction{
		Key: r.Key, Series: r.Series, Value: r.Value, Model: r.Model, Subject: r.Subject, Made: r.Made,
		ValidStart: r.Valid.Start, ValidEnd: r.Valid.End, Mean: r.Mean, AvgLo: r.AvgLo, AvgHi: r.AvgHi, HasInterval: r.HasInterval,
		Shadow: r.Shadow, Resolution: r.Resolution,
	}
	if b := r.Base; b != nil {
		p.Base = &store.PendingBase{Model: b.Model, Mean: b.Mean, AvgLo: b.AvgLo, AvgHi: b.AvgHi, HasInterval: b.HasInterval}
	}
	return p
}

// recordOf is the prediction a kept pending one stands for (the inverse of pendingOf).
func recordOf(p store.PendingPrediction) forecast.Record {
	r := forecast.Record{
		Key: p.Key, Series: p.Series, Value: p.Value, Subject: p.Subject, Made: p.Made,
		Valid: analytics.Window{Start: p.ValidStart, End: p.ValidEnd}, Mean: p.Mean, AvgLo: p.AvgLo, AvgHi: p.AvgHi,
		HasInterval: p.HasInterval, Model: p.Model, Shadow: p.Shadow, Resolution: p.Resolution,
	}
	if b := p.Base; b != nil {
		r.Base = &forecast.BaseRecord{Model: b.Model, Mean: b.Mean, AvgLo: b.AvgLo, AvgHi: b.AvgHi, HasInterval: b.HasInterval}
	}
	return r
}

// savePending writes the predictions recorded since the last pass. A failed write keeps them
// for the next pass; a prediction that does not validate (a subject outside the history
// patterns) is not kept.
func (m *Monitor) savePending(ctx context.Context) {
	if m.o.Pending == nil {
		return
	}
	m.mu.Lock()
	recs := m.unsaved
	m.unsaved = nil
	m.mu.Unlock()
	var ps []store.PendingPrediction
	for _, r := range recs {
		if p := pendingOf(r); store.ValidatePendingPrediction(p) == nil {
			ps = append(ps, p)
		}
	}
	if err := m.o.Pending.Put(ctx, ps); err != nil {
		logger.AppLog.Warnf("accuracy: keep %d pending predictions: %v", len(ps), err)
		m.mu.Lock()
		if len(m.unsaved)+len(recs) <= maxPending {
			m.unsaved = append(recs, m.unsaved...)
		}
		m.mu.Unlock()
	}
}

// deletePending deletes kept predictions that are done (ids) and those whose earlier delete
// failed; a failed delete is retried at the next pass.
func (m *Monitor) deletePending(ctx context.Context, ids []string) {
	if m.o.Pending == nil {
		return
	}
	m.mu.Lock()
	ids = append(m.undeleted, ids...)
	m.undeleted = nil
	m.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	if err := m.o.Pending.Delete(ctx, ids); err != nil {
		logger.AppLog.Warnf("accuracy: drop %d judged predictions (retried): %v", len(ids), err)
		m.mu.Lock()
		if len(m.undeleted)+len(ids) <= maxPending {
			m.undeleted = append(ids, m.undeleted...)
		}
		m.mu.Unlock()
	}
}

// Confidence implements forecast.ConfidenceSource.
func (m *Monitor) Confidence(key, model string, horizon time.Duration) (int, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rs := m.recent(m.results[groupKey{key, model, bucketOf(horizon)}])
	if len(rs) < m.o.MinEvaluated {
		return 0, false
	}
	correct := 0
	for _, r := range rs {
		if r.correct {
			correct++
		}
	}
	return int(math.Round(100 * float64(correct) / float64(len(rs)))), true
}

// Tally is the pooled accuracy of the models a prediction used: the evaluated predictions of
// each (key, model, horizon bucket) in the window, judged within [from, to) when from or to is
// set (outcomes restored without a time count only without a window). Each group is counted
// once. Correct <= Evaluated.
func (m *Monitor) Tally(refs []analytics.ModelRef, from, to time.Time) (evaluated, correct int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[groupKey]bool{}
	for _, r := range refs {
		g := groupKey{r.Key, r.Model, bucketOf(r.Horizon)}
		if seen[g] {
			continue
		}
		seen[g] = true
		for _, o := range m.recent(m.results[g]) {
			if (!from.IsZero() || !to.IsZero()) && o.at.IsZero() {
				continue
			}
			if (!from.IsZero() && o.at.Before(from)) || (!to.IsZero() && !o.at.Before(to)) {
				continue
			}
			evaluated++
			if o.correct {
				correct++
			}
		}
	}
	return evaluated, correct
}

// TallyModel is the accuracy of one model of a key over every horizon (Nnwdaf_MLModelMonitor):
// its evaluated and correct predictions in the window and the time of the oldest that has one.
func (m *Monitor) TallyModel(key, model string) (evaluated, correct int, since time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, b := range buckets {
		for _, o := range m.recent(m.results[groupKey{key, model, b}]) {
			evaluated++
			if o.correct {
				correct++
			}
			if !o.at.IsZero() && (since.IsZero() || o.at.Before(since)) {
				since = o.at
			}
		}
	}
	return evaluated, correct, since
}

// Inferences is the number of predictions made with model for key since this process started
// (Nnwdaf_MLModelMonitor inferenceNum is the difference over a notification interval).
func (m *Monitor) Inferences(key, model string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inferences[[2]string{key, model}]
}

// TallyModelBetween is the accuracy of one model of a key over every horizon from its
// predictions judged within [from, to) (outcomes restored from before a restart, which carry no
// judgement time, are not counted).
func (m *Monitor) TallyModelBetween(key, model string, from, to time.Time) (evaluated, correct int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, b := range buckets {
		for _, o := range m.results[groupKey{key, model, b}] {
			if o.at.IsZero() || o.at.Before(from) || !o.at.Before(to) {
				continue
			}
			evaluated++
			if o.correct {
				correct++
			}
		}
	}
	return evaluated, correct
}

// Accuracy returns the accuracy of every key and bucket with evaluations.
func (m *Monitor) Accuracy() []Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Info
	for g, all := range m.results {
		rs := m.recent(all)
		info := Info{Key: g.key, Model: g.model, Bucket: g.bucket, Evaluated: len(rs)}
		for _, r := range rs {
			if r.correct {
				info.Correct++
			}
			info.MAE += r.absErr
		}
		info.MAE /= float64(len(rs))
		out = append(out, info)
	}
	return out
}

// Run evaluates the due predictions every Interval until ctx ends.
func (m *Monitor) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.o.Clock.After(m.o.Interval):
		}
		m.Evaluate(ctx)
	}
}

// Evaluate judges the predictions whose period ended at least Settle ago. A kept prediction
// (Options.Pending) is deleted only after its outcome is stored (Options.Store), or when it can no
// longer be judged; one whose ground truth cannot be read is tried again at the next pass, until
// MaxJudgeDelay after its period ended.
func (m *Monitor) Evaluate(ctx context.Context) {
	now := m.o.Clock.Now()
	m.mu.Lock()
	var due []forecast.Record
	keep := m.pending[:0]
	for _, r := range m.pending {
		if now.Sub(r.Valid.End) >= m.o.Settle {
			due = append(due, r)
			delete(m.seen, m.recordKeyOf(r))
		} else {
			keep = append(keep, r)
		}
	}
	m.pending = keep
	m.mu.Unlock()
	m.savePending(ctx)
	var retry []forecast.Record
	var dropped []string
	judged := map[groupKey][]string{}
	for _, r := range due {
		observed, ok, err := m.observed(ctx, r)
		if err != nil {
			if now.Sub(r.Valid.End) < MaxJudgeDelay {
				logger.AppLog.Debugf("accuracy: ground truth of %s (retried): %v", r.Key, err)
				retry = append(retry, r)
			} else {
				logger.AppLog.Warnf("accuracy: ground truth of %s unreadable for %s, prediction dropped: %v", r.Key, MaxJudgeDelay, err)
				dropped = append(dropped, pendingOf(r).ID())
			}
			continue
		}
		if !ok { // too little history for its period: it can never be judged
			dropped = append(dropped, pendingOf(r).ID())
			continue
		}
		err2 := math.Abs(observed - r.Mean)
		correct := m.judge(observed, r.Mean, r.AvgLo, r.AvgHi, r.HasInterval)
		var pair *store.AccuracyPair
		if b := r.Base; b != nil {
			pair = &store.AccuracyPair{
				DIS: IntervalScore(observed, r.Mean, r.AvgLo, r.AvgHi, r.HasInterval) -
					IntervalScore(observed, b.Mean, b.AvgLo, b.AvgHi, b.HasInterval),
				DAE:         math.Abs(served(r.Mean, r.Resolution)-observed) - math.Abs(served(b.Mean, r.Resolution)-observed),
				BaseCorrect: m.judge(observed, b.Mean, b.AvgLo, b.AvgHi, b.HasInterval),
			}
		}
		g := groupKey{r.Key, r.Model, bucketOf(r.Valid.End.Sub(r.Made))}
		m.mu.Lock()
		rs := append(m.results[g], outcome{correct: correct, absErr: err2, at: now, pair: pair})
		if len(rs) > EvidenceWindow {
			rs = rs[len(rs)-EvidenceWindow:]
		}
		m.results[g] = rs
		recent := m.recent(rs)
		n, c := len(recent), 0
		for _, x := range recent {
			if x.correct {
				c++
			}
		}
		m.mu.Unlock()
		judged[g] = append(judged[g], pendingOf(r).ID())
		if m.o.Recorder != nil && !r.Shadow { // shadow predictions are not served: not in the served metrics
			m.o.Recorder.ObservePredictionEvaluated(r.Key, g.bucket, correct)
			m.o.Recorder.SetPredictionAccuracy(r.Key, g.bucket, float64(c)/float64(n), n)
		}
	}
	m.mu.Lock()
	for _, r := range retry {
		k := m.recordKeyOf(r)
		if !m.seen[k] && len(m.pending) < maxPending {
			m.seen[k] = true
			m.pending = append(m.pending, r)
		}
	}
	// A prediction judged or dropped in this pass whose first write to Pending failed is still
	// in unsaved: it must not be written now, or nothing would delete it and a restart would
	// judge it again.
	finished := map[string]bool{}
	for _, id := range dropped {
		finished[id] = true
	}
	for _, ids := range judged {
		for _, id := range ids {
			finished[id] = true
		}
	}
	if len(finished) > 0 {
		keepUnsaved := m.unsaved[:0]
		for _, r := range m.unsaved {
			if !finished[pendingOf(r).ID()] {
				keepUnsaved = append(keepUnsaved, r)
			}
		}
		m.unsaved = keepUnsaved
	}
	m.mu.Unlock()
	m.deletePending(ctx, append(dropped, m.persist(ctx, now, judged)...))
}

// persist stores the outcomes of the groups judged into in this pass and of those whose earlier
// store write failed (one write per group), and returns the kept predictions whose outcome is now
// stored. Without a Store the outcomes live in memory only and the predictions are done at once.
func (m *Monitor) persist(ctx context.Context, now time.Time, judged map[groupKey][]string) []string {
	m.mu.Lock()
	for g, ids := range judged {
		m.unpersisted[g] = append(m.unpersisted[g], ids...)
	}
	// Bounded: past maxPending IDs (a long store outage) the oldest of each group are done
	// already. Their outcomes stay in memory and are written with their group when the store
	// works again; only a restart before that loses them, and none is ever judged twice.
	var overflow []string
	total := 0
	for _, ids := range m.unpersisted {
		total += len(ids)
	}
	for g, ids := range m.unpersisted {
		if total <= maxPending {
			break
		}
		n := min(len(ids), total-maxPending)
		overflow = append(overflow, ids[:n]...)
		m.unpersisted[g] = ids[n:]
		total -= n
	}
	if len(overflow) > 0 {
		logger.AppLog.Warnf("accuracy: %d judged predictions released before their outcomes were stored (store down)", len(overflow))
	}
	groups := make([]groupKey, 0, len(m.unpersisted))
	snaps := make([]store.AccuracyGroup, 0, len(m.unpersisted))
	for g := range m.unpersisted {
		saved := store.AccuracyGroup{Key: g.key, Model: g.model, Bucket: g.bucket, Updated: now}
		for _, x := range m.results[g] {
			saved.Outcomes = append(saved.Outcomes, store.AccuracyOutcome{Correct: x.correct, AbsErr: x.absErr, At: x.at, Pair: x.pair})
		}
		groups, snaps = append(groups, g), append(snaps, saved)
	}
	m.mu.Unlock()
	done := overflow
	for i, g := range groups {
		if m.o.Store != nil {
			if err := m.o.Store.Put(ctx, snaps[i]); err != nil {
				if !errors.Is(err, store.ErrInvalid) {
					logger.AppLog.Warnf("accuracy: keep %s (retried): %v", g.key, err)
					continue
				}
				// Refused for good: the outcomes stay in memory only, and the predictions are
				// done (retrying, or judging them again after a restart, cannot change that).
				logger.AppLog.Warnf("accuracy: keep %s refused, outcomes in memory only: %v", g.key, err)
			}
		}
		m.mu.Lock()
		done = append(done, m.unpersisted[g]...)
		delete(m.unpersisted, g)
		m.mu.Unlock()
	}
	return done
}

// judge is the AccuracyInfo-style correctness: the observed mean inside the interval of the
// period mean, or within Tolerance of the mean for a prediction without an interval.
func (m *Monitor) judge(observed, mean, lo, hi float64, hasInterval bool) bool {
	if hasInterval {
		return observed >= lo && observed <= hi
	}
	return math.Abs(observed-mean) <= m.o.Tolerance
}

// served is a mean as consumers receive it: rounded to resolution (0: unrounded).
func served(v, resolution float64) float64 {
	if resolution <= 0 {
		return v
	}
	return math.Round(v/resolution) * resolution
}

// IntervalScore is the interval score (Gneiting and Raftery 2007, alpha 0.2: the 10..90 %
// interval) of the observed mean y against [lo, hi]; a prediction without an interval is scored
// as the degenerate interval [mean, mean].
func IntervalScore(y, mean, lo, hi float64, hasInterval bool) float64 {
	if !hasInterval {
		lo, hi = mean, mean
	}
	const alpha = 0.2
	s := hi - lo
	if y < lo {
		s += 2 / alpha * (lo - y)
	}
	if y > hi {
		s += 2 / alpha * (y - hi)
	}
	return s
}

// observed is the mean of the series over the prediction's period, when the history covers
// enough of it.
func (m *Monitor) observed(ctx context.Context, r forecast.Record) (float64, bool, error) {
	from := r.Valid.Start.Truncate(m.o.Step)
	to := r.Valid.End.Truncate(m.o.Step).Add(m.o.Step)
	points, err := m.o.History.Range(ctx, store.HistoryQuery{Series: r.Series, Subject: r.Subject, From: from, To: to})
	if err != nil {
		return 0, false, err
	}
	s := forecast.FromPoints(points, r.Value, from, to, m.o.Step)
	sum, n := 0.0, 0
	for _, v := range s.Values {
		if !math.IsNaN(v) {
			sum += v
			n++
		}
	}
	if n == 0 || float64(n) < minCoverage*float64(len(s.Values)) {
		return 0, false, nil
	}
	return sum / float64(n), true, nil
}
