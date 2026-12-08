// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package forecast predicts the future values of the historical aggregates (store.History) for
// the prediction analytics: NF_LOAD and NSI_LOAD_LEVEL with a future
// analytics target period (TS 23.288 V18.13.0 clause 6.1.3).
//
// Models are evaluated in Go without a native ML runtime: the seasonal-naive baseline,
// which needs no training, and Holt-Winters additive models whose JSON artefacts the MTLF
// provides (models.go). Confidence is never invented: it comes from a ConfidenceSource (the
// accuracy monitor), and is 0 without one, as TS 29.520 asks when there is not enough data to
// provide it.
package forecast

import (
	"math"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Series is a regular series: Values[i] covers [Start+i*Step, Start+(i+1)*Step); NaN is missing.
type Series struct {
	Start  time.Time
	Step   time.Duration
	Values []float64
}

// Index returns the bin of t (may be out of range).
func (s Series) Index(t time.Time) int { return int(t.Sub(s.Start) / s.Step) }

// At returns the value of the bin of t, NaN when out of range or missing.
func (s Series) At(t time.Time) float64 {
	i := s.Index(t)
	if i < 0 || i >= len(s.Values) || t.Before(s.Start) {
		return math.NaN()
	}
	return s.Values[i]
}

// End is the end of the last bin.
func (s Series) End() time.Time { return s.Start.Add(time.Duration(len(s.Values)) * s.Step) }

// Known is the number of bins with a value.
func (s Series) Known() int {
	n := 0
	for _, v := range s.Values {
		if !math.IsNaN(v) {
			n++
		}
	}
	return n
}

// FromPoints builds the series of value over [from, to) from points of any subjects: a bin with
// points of several subjects (several instances of one NF type) gets their mean.
func FromPoints(points []store.HistoryPoint, value string, from, to time.Time, step time.Duration) Series {
	from = from.UTC().Truncate(step)
	n := int(to.Sub(from) / step)
	if n < 0 {
		n = 0
	}
	sum := make([]float64, n)
	cnt := make([]int, n)
	for _, p := range points {
		v, ok := p.Values[value]
		if !ok || math.IsNaN(v) {
			continue
		}
		i := int(p.Start.Sub(from) / step)
		if i < 0 || i >= n || p.Start.Before(from) {
			continue
		}
		sum[i] += v
		cnt[i]++
	}
	out := Series{Start: from, Step: step, Values: make([]float64, n)}
	for i := range out.Values {
		if cnt[i] == 0 {
			out.Values[i] = math.NaN()
		} else {
			out.Values[i] = sum[i] / float64(cnt[i])
		}
	}
	return out
}

// lastKnown returns the mean of the last up to n known values, and how many there were.
func (s Series) lastKnown(n int) (float64, int) {
	sum, k := 0.0, 0
	for i := len(s.Values) - 1; i >= 0 && k < n; i-- {
		if !math.IsNaN(s.Values[i]) {
			sum += s.Values[i]
			k++
		}
	}
	if k == 0 {
		return math.NaN(), 0
	}
	return sum / float64(k), k
}
