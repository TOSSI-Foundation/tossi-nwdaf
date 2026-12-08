// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestTQuantile: values checked by numerical integration of the t density.
func TestTQuantile(t *testing.T) {
	for _, c := range []struct{ p, df, want float64 }{
		{0.975, 5, 2.5706}, {0.999, 11, 4.0247}, {0.9999, 23, 4.4152}, {0.95, 1, 6.3138}, {0.999, 3, 10.2145},
	} {
		if got := TQuantile(c.p, c.df); math.Abs(got-c.want) > 5e-4 {
			t.Errorf("TQuantile(%v, %v) = %.4f, want %.4f", c.p, c.df, got, c.want)
		}
	}
}

func TestTauInt(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	iid := make([]float64, 4000)
	for i := range iid {
		iid[i] = r.NormFloat64()
	}
	if tau := TauInt(iid); tau > 1.5 {
		t.Errorf("independent series: tau %.2f", tau)
	}
	ar := make([]float64, 4000)
	for i := 1; i < len(ar); i++ {
		ar[i] = 0.9*ar[i-1] + r.NormFloat64()
	}
	if tau := TauInt(ar); tau < 10 || tau > 30 { // (1 + 0.9) / (1 - 0.9) = 19
		t.Errorf("AR(1) 0.9: tau %.2f, want about 19", tau)
	}
}

// feed puts n judged outcomes of model into the monitor, one every 5 minutes from t0.
func feed(m *Monitor, model string, t0 time.Time, n int, correct func(i int) bool, dis func(i int) float64) {
	g := groupKey{"NF_LOAD/AMF/load_mean", model, time.Hour}
	for i := range n {
		o := outcome{correct: correct(i), at: t0.Add(time.Duration(i) * 5 * time.Minute)}
		if dis != nil {
			o.pair = &store.AccuracyPair{DIS: dis(i)}
		}
		m.results[g] = append(m.results[g], o)
	}
}

func TestAssess(t *testing.T) {
	t0 := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	key := "NF_LOAD/AMF/load_mean"
	r := rand.New(rand.NewPCG(3, 4))
	m := New(Options{})
	// A good model: 80 % covered, intervals better than the baseline's, 24 h.
	feed(m, "good", t0, 288, func(int) bool { return r.Float64() < 0.8 }, func(int) float64 { return -0.5 + 0.2*r.NormFloat64() })
	a := m.Assess(key, "good", t0, t0.Add(25*time.Hour), 0.5)
	if !a.Decidable || a.Suspend() || !a.Reinstatable() {
		t.Errorf("good: %+v", a)
	}
	// A poor model: 10 % covered, intervals worse.
	feed(m, "poor", t0, 288, func(int) bool { return r.Float64() < 0.1 }, func(int) float64 { return 0.5 + 0.2*r.NormFloat64() })
	if a = m.Assess(key, "poor", t0, t0.Add(25*time.Hour), 0.5); !a.Suspend() || !a.Worse || !a.CoverageBelow {
		t.Errorf("poor: %+v", a)
	}
	// Too little evidence (the live AMF case: under 3 hours): no decision either way.
	if a = m.Assess(key, "poor", t0, t0.Add(150*time.Minute), 0.5); a.Decidable || a.Suspend() || a.Reinstatable() {
		t.Errorf("short: %+v", a)
	}
	// Unpaired outcomes (the baseline's own, or older records): the paired signal undecidable.
	feed(m, "unpaired", t0, 288, func(int) bool { return true }, nil)
	if a = m.Assess(key, "unpaired", t0, t0.Add(25*time.Hour), 0.5); a.Decidable || a.Reinstatable() {
		t.Errorf("unpaired: %+v", a)
	}
}

func TestIntervalScore(t *testing.T) {
	if s := IntervalScore(0, 0.01, 0.002, 0.025, true); math.Abs(s-(0.023+10*0.002)) > 1e-12 {
		t.Errorf("below the interval: %v", s)
	}
	if s := IntervalScore(1, 0, 0, 0, false); s != 10 {
		t.Errorf("point prediction missed by 1: %v", s)
	}
	if s := IntervalScore(0.5, 0, 0, 1, true); s != 1 {
		t.Errorf("inside: %v", s)
	}
}
