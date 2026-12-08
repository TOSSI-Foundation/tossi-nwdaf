// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"math"
	"sort"
	"time"
)

// Dependency-aware lifecycle evidence.
//
// The judged predictions of a model are not independent: consecutive periods overlap (16-bin
// periods judged every 5 min share 11 bins) and the model's errors persist for hours (observed
// NF_LOAD/AMF records show runs of 27 wrong, then 21 correct). Assess therefore uses batch means
// with the batch length chosen from the measured dependence: the integrated autocorrelation time
// tau (Sokal's window) of the series since `from`, batch length b = max(BatchMin, ceil(3 tau))
// judgements, K = floor(n / b) consecutive non-overlapping batches (the most recent ones), and a
// one-sided Student-t bound at level Level with K - 1 degrees of freedom; at least KMin batches.
// In a synthetic study (autocorrelation times 5..120 min, 14 days) this kept
// the false-alarm rate of good models at <= 3 % per week (most scenarios 0-1 %) with hourly
// looks, where the Wilson rule on all judgements reached 72-100 %. The price: a poor model needs
// about 10-24 h of evidence instead of ~2.5 h (honest under that dependence). Looks must be
// hourly at most (the caller's Judge does that): more looks raise the false-alarm rate.
const (
	Level    = 0.001 // per look and per signal (two signals: <= 0.002 per look)
	KMin     = 4
	BatchMin = 12 // judgements (one hour at a 5-minute cadence)
)

// Assessment is a model's evidence over [From, To).
type Assessment struct {
	N, Batches, BatchLen int
	Tau                  float64 // integrated autocorrelation time of the coverage series (judgements)
	// Coverage of the served interval (AccuracyInfo correctness) and its one-sided bounds.
	Coverage, CoverageLo, CoverageHi float64
	// Paired interval-score difference (model minus baseline; > 0: the model's intervals score
	// worse) and its bounds, over the paired judgements only.
	PairedN                 int
	DIS, DISLo, DISHi       float64
	DAE                     float64 // mean served point-error difference (model minus baseline)
	Decidable               bool    // at least KMin batches for both
	CoverageBelow, Worse    bool    // the evidence (bound beyond the threshold)
	CoverageAbove, NotWorse bool    // the contrary evidence (for reinstatement)
}

// Assess is the dependency-aware evidence of model for key from the predictions judged within
// [from, to), in judgement order across horizons; floor is the coverage threshold (0..1).
func (m *Monitor) Assess(key, model string, from, to time.Time, floor float64) Assessment {
	m.mu.Lock()
	var all []outcome
	for _, b := range buckets {
		for _, o := range m.results[groupKey{key, model, b}] {
			if !o.at.IsZero() && !o.at.Before(from) && o.at.Before(to) {
				all = append(all, o)
			}
		}
	}
	m.mu.Unlock()
	sort.SliceStable(all, func(i, j int) bool { return all[i].at.Before(all[j].at) })
	a := Assessment{N: len(all)}
	if len(all) == 0 {
		return a
	}
	c := make([]float64, len(all))
	var d, e []float64
	for i, o := range all {
		if o.correct {
			c[i] = 1
		}
		if o.pair != nil {
			d = append(d, o.pair.DIS)
			e = append(e, o.pair.DAE)
		}
	}
	a.Tau = TauInt(c)
	var kc, kd int
	a.Coverage, a.CoverageLo, a.CoverageHi, kc, a.BatchLen = batchBounds(c)
	if kc >= KMin {
		// Coverage is a share: its bounds are clipped to [0, 1], so that a floor of 0 (no
		// coverage floor) can neither suspend nor block a reinstatement, and 1 asks for full
		// coverage. Below KMin batches they stay -Inf/+Inf (undecided).
		a.CoverageLo, a.CoverageHi = clip01(a.CoverageLo), clip01(a.CoverageHi)
	}
	a.PairedN = len(d)
	a.DIS, a.DISLo, a.DISHi, kd, _ = batchBounds(d)
	a.DAE = mean(e)
	a.Batches = min(kc, kd)
	a.Decidable = kc >= KMin && kd >= KMin
	if kc >= KMin {
		a.CoverageBelow = a.CoverageHi < floor
		a.CoverageAbove = a.CoverageLo >= floor
	}
	if kd >= KMin {
		a.Worse = a.DISLo > 0
		a.NotWorse = a.DISHi <= 0
	}
	return a
}

func clip01(x float64) float64 { return math.Min(1, math.Max(0, x)) }

// Suspend reports whether the evidence shows the model untrustworthy: its coverage below the
// floor, or its served intervals scoring worse than the baseline's.
func (a Assessment) Suspend() bool { return a.CoverageBelow || a.Worse }

// Reinstatable reports whether fresh evidence shows the contrary on both counts.
func (a Assessment) Reinstatable() bool { return a.Decidable && a.CoverageAbove && a.NotWorse }

// batchBounds: mean, one-sided lower and upper bounds at Level, the number of batches and the
// batch length; bounds are +-Inf below KMin batches.
func batchBounds(x []float64) (m, lo, hi float64, k, b int) {
	m = mean(x)
	if len(x) == 0 {
		return math.NaN(), math.Inf(-1), math.Inf(1), 0, 0
	}
	b = max(BatchMin, int(math.Ceil(3*TauInt(x))))
	k = len(x) / b
	if k < KMin {
		return m, math.Inf(-1), math.Inf(1), k, b
	}
	x = x[len(x)-k*b:]
	bm := make([]float64, k)
	for i := range bm {
		bm[i] = mean(x[i*b : (i+1)*b])
	}
	mu, s := mean(bm), stddev(bm)
	q := TQuantile(1-Level, float64(k-1)) * s / math.Sqrt(float64(k))
	return m, mu - q, mu + q, k, b
}

func mean(x []float64) float64 {
	if len(x) == 0 {
		return math.NaN()
	}
	s := 0.0
	for _, v := range x {
		s += v
	}
	return s / float64(len(x))
}

func stddev(x []float64) float64 {
	m, s := mean(x), 0.0
	for _, v := range x {
		s += (v - m) * (v - m)
	}
	return math.Sqrt(s / float64(len(x)-1))
}

// TauInt is the integrated autocorrelation time of x (in samples) with Sokal's automatic window
// (stop at lag k >= 5 tau); 1 for a constant or a short series.
func TauInt(x []float64) float64 {
	n := len(x)
	if n < 4 {
		return 1
	}
	m := mean(x)
	v := 0.0
	for _, a := range x {
		v += (a - m) * (a - m)
	}
	if v == 0 {
		return 1
	}
	tau := 1.0
	for k := 1; k < n/2; k++ {
		c := 0.0
		for i := 0; i+k < n; i++ {
			c += (x[i] - m) * (x[i+k] - m)
		}
		tau += 2 * c / v
		if float64(k) >= 5*tau {
			break
		}
	}
	return math.Max(tau, 1)
}

// TQuantile is the p-quantile of Student's t with df degrees of freedom (regularised incomplete
// beta, bisection); checked against values computed by numerical integration
// (dependence_test.go).
func TQuantile(p, df float64) float64 {
	lo, hi := -1e3, 1e3
	for range 200 {
		mid := (lo + hi) / 2
		if tCDF(mid, df) < p {
			lo = mid
		} else {
			hi = mid
		}
	}
	return (lo + hi) / 2
}

func tCDF(t, df float64) float64 {
	p := 0.5 * betaInc(df/2, 0.5, df/(df+t*t))
	if t > 0 {
		return 1 - p
	}
	return p
}

func betaInc(a, b, x float64) float64 {
	if x <= 0 {
		return 0
	}
	if x >= 1 {
		return 1
	}
	la, _ := math.Lgamma(a + b)
	lb1, _ := math.Lgamma(a)
	lb2, _ := math.Lgamma(b)
	front := math.Exp(la - lb1 - lb2 + a*math.Log(x) + b*math.Log(1-x))
	if x < (a+1)/(a+b+2) {
		return front * betaCF(a, b, x) / a
	}
	return 1 - front*betaCF(b, a, 1-x)/b
}

func betaCF(a, b, x float64) float64 {
	const tiny = 1e-300
	qab, qap, qam := a+b, a+1, a-1
	c, d := 1.0, 1-qab*x/qap
	if math.Abs(d) < tiny {
		d = tiny
	}
	d = 1 / d
	h := d
	for m := 1; m < 300; m++ {
		m2 := float64(2 * m)
		fm := float64(m)
		aa := fm * (b - fm) * x / ((qam + m2) * (a + m2))
		d = 1 + aa*d
		if math.Abs(d) < tiny {
			d = tiny
		}
		c = 1 + aa/c
		if math.Abs(c) < tiny {
			c = tiny
		}
		d = 1 / d
		h *= d * c
		aa = -(a + fm) * (qab + fm) * x / ((a + m2) * (qap + m2))
		d = 1 + aa*d
		if math.Abs(d) < tiny {
			d = tiny
		}
		c = 1 + aa/c
		if math.Abs(c) < tiny {
			c = tiny
		}
		d = 1 / d
		del := d * c
		h *= del
		if math.Abs(del-1) < 1e-14 {
			break
		}
	}
	return h
}
