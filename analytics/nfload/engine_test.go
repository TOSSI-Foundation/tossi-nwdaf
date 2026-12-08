// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package nfload

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Example AMF and SMF instance IDs.
const (
	amfID = "8f028760-dd91-5b19-8181-b45e2f446da6"
	smfID = "d7bf4781-0000-4000-8000-000000000001"
)

var t0 = time.Date(2026, 10, 24, 15, 0, 0, 0, time.UTC)

func profile(id string, t gen.NFType, st gen.NFStatus, load *int, ts *time.Time) gen.NrfDiscNFProfile {
	return gen.NrfDiscNFProfile{NfInstanceId: id, NfType: t, NfStatus: st, Load: load, LoadTimeStamp: ts}
}

func ptr[T any](v T) *T { return &v }

// fakeResources returns fixed series per instance and metric.
type fakeResources map[string][]observation.Measurement

func (f fakeResources) InstanceSeries(id string, name observation.MetricName) []observation.Measurement {
	return f[id+"|"+string(name)]
}

func cpu(id string, at time.Time, cores float64) observation.Measurement {
	return observation.Measurement{
		Time: at, Name: observation.NFCPUUsage, Unit: observation.UnitCores, Value: cores,
		Scope: observation.Scope{NFType: string(gen.NFTypeAMF), NFInstanceID: id},
	}
}

// discoveries feeds one discovery a minute for n minutes from t0: the AMF REGISTERED with
// load i (percent), the SMF REGISTERED without load, except where statusAt says otherwise.
func discoveries(t *testing.T, n int, statusAt map[int]gen.NFStatus, smfMissingAt map[int]bool) *nrfload.Store {
	t.Helper()
	clk := clock.NewManual(t0)
	s := nrfload.New(2*time.Hour, clk, nil)
	for i := 0; i < n; i++ {
		ts := clk.Now()
		st := gen.NFStatusREGISTERED
		if v, ok := statusAt[i]; ok {
			st = v
		}
		amf := profile(amfID, gen.NFTypeAMF, st, ptr(i), &ts)
		s.ObserveDiscovery(string(gen.NFTypeAMF), []gen.NrfDiscNFProfile{amf})
		s.Observe(amf)
		var smfs []gen.NrfDiscNFProfile
		if !smfMissingAt[i] {
			smfs = append(smfs, profile(smfID, gen.NFTypeSMF, gen.NFStatusREGISTERED, nil, nil))
		}
		s.ObserveDiscovery("SMF", smfs)
		clk.Advance(time.Minute)
	}
	return s
}

func window(from, to time.Duration) analytics.Window {
	return analytics.Window{Start: t0.Add(from), End: t0.Add(to)}
}

func entry(t *testing.T, r analytics.Result, id string) gen.NfLoadLevelInformation {
	t.Helper()
	for _, e := range r.NfLoad {
		if *e.NfInstanceId == id {
			return e
		}
	}
	t.Fatalf("no entry for %s in %+v", id, r.NfLoad)
	return gen.NfLoadLevelInformation{}
}

func TestStatusLoadAndMissingLoad(t *testing.T) {
	s := discoveries(t, 10, map[int]gen.NFStatus{2: gen.NFStatusSUSPENDED, 3: gen.NFStatusUNDISCOVERABLE}, map[int]bool{8: true, 9: true})
	e := New(s, nil, nil)
	r, err := e.Compute(analytics.Query{Window: window(0, 9*time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.NfLoad) != 2 || *r.NfLoad[0].NfType != gen.NFTypeAMF || *r.NfLoad[1].NfType != gen.NFTypeSMF {
		t.Fatalf("entries %+v", r.NfLoad)
	}

	amf := entry(t, r, amfID)
	// 10 discoveries: 8 REGISTERED, 1 SUSPENDED (→ unregistered), 1 UNDISCOVERABLE.
	if *amf.NfStatus.StatusRegistered != 80 || *amf.NfStatus.StatusUnregistered != 10 || *amf.NfStatus.StatusUndiscoverable != 10 {
		t.Errorf("AMF status %+v", *amf.NfStatus)
	}
	// Loads 0..9 reported: mean 4.5 → 5 (rounded half away from zero), peak 9.
	if amf.NfLoadLevelAverage == nil || *amf.NfLoadLevelAverage != 5 || *amf.NfLoadLevelpeak != 9 {
		t.Errorf("AMF load avg %v peak %v", amf.NfLoadLevelAverage, amf.NfLoadLevelpeak)
	}

	smf := entry(t, r, smfID)
	// Missing from the last two discoveries: unregistered 20 %.
	if *smf.NfStatus.StatusRegistered != 80 || *smf.NfStatus.StatusUnregistered != 20 || smf.NfStatus.StatusUndiscoverable != nil {
		t.Errorf("SMF status %+v", *smf.NfStatus)
	}
	// The SMF reported no load: the fields are absent, never 0.
	if smf.NfLoadLevelAverage != nil || smf.NfLoadLevelpeak != nil || smf.NfCpuUsage != nil || smf.NfMemoryUsage != nil {
		t.Errorf("SMF has values without input: %+v", smf)
	}
	var note string
	for _, p := range r.Provenance {
		if p.Subject == smfID && p.Input == string(observation.NFLoad) {
			note = p.Note
		}
	}
	if !strings.Contains(note, "no load reported") {
		t.Errorf("missing-load provenance %q", note)
	}
	if r.Samples == 0 || !r.DataWindow.Start.Equal(t0) || !r.DataWindow.End.Equal(t0.Add(9*time.Minute)) {
		t.Errorf("samples %d window %+v", r.Samples, r.DataWindow)
	}
}

func TestZeroLoadIsAValue(t *testing.T) {
	clk := clock.NewManual(t0)
	s := nrfload.New(time.Hour, clk, nil)
	ts := t0
	p := profile(amfID, gen.NFTypeAMF, gen.NFStatusREGISTERED, ptr(0), &ts)
	s.ObserveDiscovery(string(gen.NFTypeAMF), []gen.NrfDiscNFProfile{p})
	s.Observe(p)
	r, err := New(s, nil, nil).Compute(analytics.Query{Window: window(-time.Minute, time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if e := r.NfLoad[0]; e.NfLoadLevelAverage == nil || *e.NfLoadLevelAverage != 0 || *e.NfLoadLevelpeak != 0 {
		t.Errorf("a reported load of 0 must be present as 0: %+v", e)
	}
}

func TestResourceUsageOnlyAgainstAssignedResources(t *testing.T) {
	s := discoveries(t, 3, nil, nil)
	res := fakeResources{
		amfID + "|" + string(observation.NFCPUUsage): {
			cpu(amfID, t0, 0.0315), cpu(amfID, t0.Add(time.Minute), 0.0345), // cores
		},
		amfID + "|" + string(observation.NFMemoryUsage): {
			{Time: t0, Name: observation.NFMemoryUsage, Value: 256 << 20, Prov: observation.Provenance{Quality: observation.QualityStale}},
		},
	}
	q := analytics.Query{Window: window(0, 2*time.Minute)}

	// Not configured (no CPU/memory assigned): left out, with the reason.
	r, err := New(s, res, nil).Compute(q)
	if err != nil {
		t.Fatal(err)
	}
	if e := entry(t, r, amfID); e.NfCpuUsage != nil || e.NfMemoryUsage != nil {
		t.Errorf("usage without assigned resources: %+v", e)
	}

	// Configured: mean 0.033 cores of 0.5 → 6.6 % → 7; memory 256 MiB of 1 GiB → 25 %.
	r, err = New(s, res, map[string]Assigned{"AMF": {CPUCores: 0.5, MemoryBytes: 1 << 30}}).Compute(q)
	if err != nil {
		t.Fatal(err)
	}
	e := entry(t, r, amfID)
	if e.NfCpuUsage == nil || *e.NfCpuUsage != 7 || e.NfMemoryUsage == nil || *e.NfMemoryUsage != 25 {
		t.Errorf("usage cpu %v memory %v", e.NfCpuUsage, e.NfMemoryUsage)
	}
	for _, p := range r.Provenance {
		if p.Subject == amfID && p.Input == string(observation.NFCPUUsage) {
			if p.Basis != observation.BasisMapped3GPP || p.Samples != 2 || !strings.Contains(p.Note, "6.600%") {
				t.Errorf("CPU provenance %+v", p)
			}
		}
		if p.Subject == amfID && p.Input == string(observation.NFMemoryUsage) && !p.Quality.Has(observation.QualityStale) {
			t.Errorf("stale input not carried into provenance: %+v", p)
		}
	}

	// A tiny usage rounds to 0 % on the wire; the provenance keeps the exact share.
	tiny := fakeResources{amfID + "|" + string(observation.NFCPUUsage): {cpu(amfID, t0, 0.0008)}}
	r, err = New(s, tiny, map[string]Assigned{"AMF": {CPUCores: 16}}).Compute(q)
	if err != nil {
		t.Fatal(err)
	}
	if e := entry(t, r, amfID); e.NfCpuUsage == nil || *e.NfCpuUsage != 0 {
		t.Errorf("tiny usage %v", e.NfCpuUsage)
	}
	found := false
	for _, p := range r.Provenance {
		if p.Subject == amfID && p.Input == string(observation.NFCPUUsage) && strings.Contains(p.Note, "0.005%") {
			found = true
		}
	}
	if !found {
		t.Error("the exact share of a rounded-to-zero value is not in the provenance")
	}

	// Configured but no sample for the SMF: left out.
	if e := entry(t, r, smfID); e.NfCpuUsage != nil {
		t.Errorf("SMF usage without samples: %v", *e.NfCpuUsage)
	}
}

func TestFiltersWindowAndUnavailable(t *testing.T) {
	s := discoveries(t, 5, nil, nil)
	e := New(s, nil, nil)
	w := window(0, 4*time.Minute)
	for _, c := range []struct {
		name string
		q    analytics.Query
		want []string
	}{
		{"all", analytics.Query{Window: w}, []string{amfID, smfID}}, // 5+5 AMF, 5 SMF samples
		{"nfTypes AMF", analytics.Query{Window: w, NfTypes: []gen.NFType{gen.NFTypeAMF}}, []string{amfID}},
		{"nfInstanceIds", analytics.Query{Window: w, NfInstanceIDs: []string{smfID}}, []string{smfID}},
		{"type and instance disagree", analytics.Query{Window: w, NfTypes: []gen.NFType{gen.NFTypeAMF}, NfInstanceIDs: []string{smfID}}, nil},
		{"an NF type not followed", analytics.Query{Window: w, NfTypes: []gen.NFType{gen.NFTypeUPF}}, nil},
		{"nfSetIds: none registered", analytics.Query{Window: w, NfSetIDs: []string{"set1.amfset.5gc.mnc001.mcc001"}}, nil},
		{"maxObjects", analytics.Query{Window: w, MaxObjects: 1}, []string{amfID}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, err := e.Compute(c.q)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, x := range r.NfLoad {
				got = append(got, *x.NfInstanceId)
			}
			if strings.Join(got, ",") != strings.Join(c.want, ",") {
				t.Errorf("entries %v, want %v", got, c.want)
			}
			if r.Empty() != (len(c.want) == 0) {
				t.Errorf("Empty() %t", r.Empty())
			}
			// NUM_OF_SAMPLES counts the samples of the entries returned, after maxObjectNbr.
			if want := map[string]int{"all": 15, "maxObjects": 10}; want[c.name] != 0 && r.Samples != want[c.name] {
				t.Errorf("samples %d, want %d", r.Samples, want[c.name])
			}
		})
	}

	// Samples outside the window are not used: only minutes 3 and 4 → loads 3, 4.
	r, err := e.Compute(analytics.Query{Window: window(3*time.Minute, 4*time.Minute), NfTypes: []gen.NFType{gen.NFTypeAMF}})
	if err != nil {
		t.Fatal(err)
	}
	if a := r.NfLoad[0]; *a.NfLoadLevelAverage != 4 || *a.NfLoadLevelpeak != 4 || *a.NfStatus.StatusRegistered != 100 {
		t.Errorf("window [3m,4m]: %+v", a)
	}

	// No discovery at all in the window: unavailable (500 UNAVAILABLE_DATA), not empty.
	if _, err := e.Compute(analytics.Query{Window: window(time.Hour, 2*time.Hour)}); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("error %v, want ErrUnavailable", err)
	}
	if _, err := New(nrfload.New(time.Hour, nil, nil), nil, nil).Compute(analytics.Query{Window: w}); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("empty store: %v", err)
	}
}

func TestCrossed(t *testing.T) {
	s := discoveries(t, 10, nil, nil)
	e := New(s, nil, map[string]Assigned{})
	r, err := e.Compute(analytics.Query{Window: window(0, 9*time.Minute)}) // AMF average 5
	if err != nil {
		t.Fatal(err)
	}
	if c := e.Crossed(r, analytics.Threshold{NfLoadLevel: ptr(5)}); len(c) != 1 || *c[0].NfLoad.NfInstanceId != amfID || c[0].Key != amfID+"|load>=5" {
		t.Errorf("load 5 reached: %+v", c)
	}
	if c := e.Crossed(r, analytics.Threshold{NfLoadLevel: ptr(6)}); len(c) != 0 {
		t.Errorf("load 6 not reached: %+v", c)
	}
	// No CPU value (not configured): a CPU threshold is never reached by absence.
	if c := e.Crossed(r, analytics.Threshold{NfCPUUsage: ptr(0)}); len(c) != 0 {
		t.Errorf("a CPU threshold crossed without a CPU value: %+v", c)
	}
}

func TestStatusSharesSumTo100(t *testing.T) {
	for _, c := range []struct {
		samples []gen.NFStatus
		reg     int
		unreg   int
		undisc  int
	}{
		{[]gen.NFStatus{gen.NFStatusREGISTERED, gen.NFStatusSUSPENDED, nrfload.StatusMissing}, 33, 67, 0},
		{[]gen.NFStatus{gen.NFStatusREGISTERED, gen.NFStatusUNDISCOVERABLE, nrfload.StatusMissing}, 34, 33, 33},
		{[]gen.NFStatus{gen.NFStatusREGISTERED}, 100, 0, 0},
	} {
		var ss []nrfload.StatusSample
		for _, st := range c.samples {
			ss = append(ss, nrfload.StatusSample{At: t0, Status: st})
		}
		got := statusShares(ss)
		v := func(p *int) int {
			if p == nil {
				return 0
			}
			return *p
		}
		r, u, d := v(got.StatusRegistered), v(got.StatusUnregistered), v(got.StatusUndiscoverable)
		if r != c.reg || u != c.unreg || d != c.undisc || r+u+d != 100 {
			t.Errorf("%v: %d/%d/%d, want %d/%d/%d", c.samples, r, u, d, c.reg, c.unreg, c.undisc)
		}
	}
}

// A load-only NF type (dataCollection.nrfLoad.nfTypes): reported like the Event Exposure
// producers, by type filter too, and usage above the declared budget is not clamped but
// flagged in the provenance.
func TestLoadOnlyTypeAndUsageAboveBudget(t *testing.T) {
	const udmID = "d0000000-0000-4000-8000-0000000000d1"
	clk := clock.NewManual(t0)
	s := nrfload.New(2*time.Hour, clk, nil)
	for i := 0; i < 3; i++ {
		ts := clk.Now()
		udm := profile(udmID, gen.NFTypeUDM, gen.NFStatusREGISTERED, ptr(40+i), &ts)
		s.ObserveDiscovery(string(gen.NFTypeUDM), []gen.NrfDiscNFProfile{udm})
		s.Observe(udm)
		clk.Advance(time.Minute)
	}
	res := fakeResources{udmID + "|" + string(observation.NFCPUUsage): {
		{
			Time: t0, Name: observation.NFCPUUsage, Unit: observation.UnitCores, Value: 0.3,
			Scope: observation.Scope{NFType: string(gen.NFTypeUDM), NFInstanceID: udmID},
		},
	}}
	q := analytics.Query{Window: window(0, 2*time.Minute), NfTypes: []gen.NFType{gen.NFTypeUDM}}
	r, err := New(s, res, map[string]Assigned{"UDM": {CPUCores: 0.2}}).Compute(q)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.NfLoad) != 1 {
		t.Fatalf("entries %+v, want the UDM only", r.NfLoad)
	}
	e := entry(t, r, udmID)
	if *e.NfType != gen.NFTypeUDM || e.NfLoadLevelAverage == nil || *e.NfLoadLevelAverage != 41 || e.NfLoadLevelpeak == nil || *e.NfLoadLevelpeak != 42 {
		t.Errorf("UDM entry %+v", e)
	}
	// 0.3 cores of a 0.2-core budget: 150 %, as is.
	if e.NfCpuUsage == nil || *e.NfCpuUsage != 150 {
		t.Errorf("nfCpuUsage %v, want 150", e.NfCpuUsage)
	}
	flagged := false
	for _, p := range r.Provenance {
		if p.Subject == udmID && p.Input == string(observation.NFCPUUsage) {
			flagged = strings.Contains(p.Note, "operator-declared budget") && strings.Contains(p.Note, "above the declared budget")
		}
	}
	if !flagged {
		t.Errorf("provenance does not flag the usage above the budget: %+v", r.Provenance)
	}
}

// A status observed in under 0.5 % of the discoveries rounds to 0, which a SamplingRatio
// (TS 29.571: 1..100) cannot carry: it is reported as 1, taken from the largest share.
func TestStatusSharesNeverZero(t *testing.T) {
	for _, c := range []struct {
		reg, susp, undisc int
		want              [3]*int
	}{
		{299, 1, 0, [3]*int{ptr(99), ptr(1), nil}},
		{998, 1, 1, [3]*int{ptr(98), ptr(1), ptr(1)}},
		{1, 999, 0, [3]*int{ptr(1), ptr(99), nil}},
	} {
		var ss []nrfload.StatusSample
		for range c.reg {
			ss = append(ss, nrfload.StatusSample{At: t0, Status: gen.NFStatusREGISTERED})
		}
		for range c.susp {
			ss = append(ss, nrfload.StatusSample{At: t0, Status: gen.NFStatusSUSPENDED})
		}
		for range c.undisc {
			ss = append(ss, nrfload.StatusSample{At: t0, Status: gen.NFStatusUNDISCOVERABLE})
		}
		got := statusShares(ss)
		sum := 0
		for i, p := range []*int{got.StatusRegistered, got.StatusUnregistered, got.StatusUndiscoverable} {
			if (p == nil) != (c.want[i] == nil) || (p != nil && *p != *c.want[i]) {
				t.Errorf("%d/%d/%d share %d: got %v, want %v", c.reg, c.susp, c.undisc, i, p, c.want[i])
			}
			if p != nil {
				if *p < 1 || *p > 100 {
					t.Errorf("%d/%d/%d share %d = %d: outside SamplingRatio 1..100", c.reg, c.susp, c.undisc, i, *p)
				}
				sum += *p
			}
		}
		if sum != 100 {
			t.Errorf("%d/%d/%d: shares add up to %d", c.reg, c.susp, c.undisc, sum)
		}
	}
}
