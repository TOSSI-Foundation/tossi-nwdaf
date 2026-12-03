// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sliceload

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// fixedSource serves fixed samples.
type fixedSource struct {
	slices  []Slice
	samples [][]Sample
}

func (f fixedSource) Slices() []Slice        { return f.slices }
func (f fixedSource) Samples(i int) []Sample { return f.samples[i] }

// keyA is Key(sliceA).
const keyA = "1-010203"

func queryAll(from, to time.Time) analytics.Query {
	return analytics.Query{Window: analytics.Window{Start: from, End: to}}
}

func series(sessions ...int) []Sample {
	var out []Sample
	for i, n := range sessions {
		out = append(out, Sample{At: t0.Add(time.Duration(i) * 10 * time.Second), Sessions: n, SMFs: 1})
	}
	return out
}

func engineOf(a, b []Sample) *Engine {
	return NewEngine(fixedSource{
		slices:  []Slice{{Snssai: sliceA, Capacity: 10}, {Snssai: sliceB, Capacity: 4}},
		samples: [][]Sample{a, b},
	})
}

func TestSliceLevel(t *testing.T) {
	// A: mean 3.5 of 10 → 35; B: mean 5 of 4 → 125 %, reported 100.
	e := engineOf(series(2, 3, 4, 5), series(5, 5))
	r, err := e.Compute(queryAll(t0, t0.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Slices) != 2 || r.Slices[0].LoadLevelInformation != 35 || r.Slices[1].LoadLevelInformation != 100 {
		t.Fatalf("slices %+v", r.Slices)
	}
	if Key(r.Slices[0].Snssais[0]) != keyA || Key(r.Slices[1].Snssais[0]) != "2" {
		t.Errorf("snssais %+v", r.Slices)
	}
	if r.Samples != 6 || !r.DataWindow.Start.Equal(t0) || !r.DataWindow.End.Equal(t0.Add(30*time.Second)) {
		t.Errorf("samples %d window %+v", r.Samples, r.DataWindow)
	}
	var notes []string
	for _, p := range r.Provenance {
		notes = append(notes, p.Note)
	}
	if n := strings.Join(notes, " | "); !strings.Contains(n, "mean 3.500 (peak 5)") || !strings.Contains(n, "above capacity, reported as 100") {
		t.Errorf("provenance %s", n)
	}

	// Zero sessions measured is a level of 0, not "unavailable".
	r, err = engineOf(series(0, 0), nil).Compute(queryAll(t0, t0.Add(time.Minute)))
	if err != nil || len(r.Slices) != 1 || r.Slices[0].LoadLevelInformation != 0 {
		t.Errorf("idle slice: %+v %v", r.Slices, err)
	}
}

func TestSliceFiltersAndUnavailable(t *testing.T) {
	e := engineOf(series(1, 1), series(2))
	w := analytics.Window{Start: t0, End: t0.Add(time.Minute)}
	for _, c := range []struct {
		name string
		q    analytics.Query
		want []string
	}{
		{"no filter", analytics.Query{Window: w}, []string{keyA, "2"}},
		{"anySlice", analytics.Query{Window: w, AnySlice: true}, []string{keyA, "2"}},
		{"one slice", analytics.Query{Window: w, Snssais: []gen.Snssai{{Sst: 1, Sd: sd("010203")}}}, []string{keyA}},
		{"sst only does not match sst+sd", analytics.Query{Window: w, Snssais: []gen.Snssai{{Sst: 1}}}, nil},
		{"a slice not configured", analytics.Query{Window: w, Snssais: []gen.Snssai{{Sst: 3}}}, nil},
		{"maxObjects", analytics.Query{Window: w, MaxObjects: 1}, []string{keyA}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, err := e.Compute(c.q)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, s := range r.Slices {
				got = append(got, Key(s.Snssais[0]))
			}
			if strings.Join(got, ",") != strings.Join(c.want, ",") {
				t.Errorf("slices %v, want %v", got, c.want)
			}
		})
	}
	if _, err := e.Compute(queryAll(t0.Add(time.Hour), t0.Add(2*time.Hour))); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no samples in the window: %v, want ErrUnavailable", err)
	}
	if _, err := engineOf(nil, nil).Compute(queryAll(t0, t0.Add(time.Minute))); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no samples at all: %v", err)
	}
}

func TestSliceInconsistentAndCrossed(t *testing.T) {
	a := series(6, 7)
	a[1].Inconsistent = true
	e := engineOf(a, series(1))
	r, err := e.Compute(queryAll(t0, t0.Add(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	if r.Provenance[0].Quality == 0 || !strings.Contains(r.Provenance[0].Note, "never reported established") {
		t.Errorf("provenance %+v", r.Provenance[0])
	}
	level := 60
	got := e.Crossed(r, analytics.Threshold{LoadLevel: &level})
	if len(got) != 1 || got[0].Key != "1-010203|level>=60" || got[0].Slice.LoadLevelInformation != 65 {
		t.Errorf("crossed %+v", got)
	}
	if e.Crossed(r, analytics.Threshold{}) != nil {
		t.Error("crossings without a threshold")
	}
}

// TestSliceSdCase: an sd is hexadecimal, so a filter matches without regard to case.
func TestSliceSdCase(t *testing.T) {
	e := NewEngine(fixedSource{slices: []Slice{{Snssai: gen.Snssai{Sst: 1, Sd: sd("abcdef")}, Capacity: 2}}, samples: [][]Sample{series(1)}})
	q := queryAll(t0, t0.Add(time.Minute))
	q.Snssais = []gen.Snssai{{Sst: 1, Sd: sd("ABCDEF")}}
	if r, err := e.Compute(q); err != nil || len(r.Slices) != 1 || r.Slices[0].LoadLevelInformation != 50 {
		t.Errorf("%+v %v", r.Slices, err)
	}
}
