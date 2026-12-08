// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// Tests of the per-UE sum completeness rule, the per-active-UE MAC rate names and the
// experimental cell DL MAC volume. All per-UE samples here are SYNTHETIC values without any
// identifier.

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
	"time"
)

// idKeyRNTI is a UE identifier key that must never appear in a record.
const idKeyRNTI = "rnti"

var vm = time.Date(2026, 11, 25, 10, 1, 0, 0, time.UTC) // the minute under test

// sched is one scheduler report of cell 1 at "at", one UE entry per DL rate (bit/s).
func sched(at time.Time, dl ...float64) Message {
	c := SchedCell{PCI: 1, Msg3Ok: 1, AverageLatencyUs: 10}
	for _, v := range dl {
		ok := 0.0
		if v > 0 {
			ok = 4
		}
		c.UEs = append(c.UEs, UESample{DlBrateBps: v, DlNofOk: ok, UlNofOk: 1})
	}
	return Message{Kind: KindScheduler, Timestamp: at, Scheduler: []SchedCell{c}}
}

// every4s feeds a report at vm-2s (the predecessor), every 4 s from vm+2s to vm+58s (15 reports
// in the minute, the cadence of a gNB with a simulated ZMQ radio) and one at vm+62s (the next
// minute's first report, which closes the minute); ues(i) gives the rates of report i of the
// minute (i < 0: the predecessor, i == 15: the closing report).
func every4s(a *Aggregator, ues func(i int) []float64) {
	a.Add(sched(vm.Add(-2*time.Second), ues(-1)...), vm.Add(-2*time.Second))
	for i := 0; i <= 15; i++ {
		at := vm.Add(time.Duration(2+4*i) * time.Second)
		a.Add(sched(at, ues(i)...), at)
	}
}

func recordAt(t *testing.T, a *Aggregator, start time.Time) Record {
	t.Helper()
	a.Flush(start.Add(2 * time.Minute))
	for _, r := range a.Records(time.Time{}) {
		if r.Start.Equal(start) && r.CellID.Scope == ScopeCell {
			return r
		}
	}
	t.Fatalf("no record at %s", start)
	return Record{}
}

func five(v float64) []float64 { return []float64{v, v, v, v, v} }

// --- per-UE sums (TB.*.sum): no silent undercount -------------------------------------------

func TestPerUESumCompleteness(t *testing.T) {
	cases := []struct {
		name    string
		ues     func(i int) []float64
		want    float64 // TB.TotNbrUl.sum (1 per listed UE and report); <0: withheld
		inShort string  // expected in the reason
	}{
		{"all reports with 5 UEs, no DL traffic: a real zero DL count", func(int) []float64 { return five(0) }, 75, ""},
		{"one report with 4 UEs", func(i int) []float64 {
			if i == 7 {
				return []float64{0, 0, 0, 0}
			}
			return five(0)
		}, -1, "1 of 15"},
		{"one report without any UE entry", func(i int) []float64 {
			if i == 3 {
				return nil
			}
			return five(1e3)
		}, -1, "1 of 15"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a := newAgg(t, AggregatorOptions{MinUEs: 5})
			every4s(a, c.ues)
			r := recordAt(t, a, vm)
			got, ok := r.Measurements["TB.TotNbrUl.sum"]
			if c.want < 0 {
				if ok {
					t.Fatalf("TB.TotNbrUl.sum = %v stored from an incomplete minute", got)
				}
				for _, n := range perUESums {
					why := r.SuppressedReasons[n]
					if !strings.Contains(why, "incomplete sum") || !strings.Contains(why, c.inShort) {
						t.Errorf("%s reason %q", n, why)
					}
				}
				return
			}
			if !ok || got != c.want {
				t.Fatalf("TB.TotNbrUl.sum = %v (present %v), want %v", got, ok, c.want)
			}
			if dl, ok := r.Measurements["TB.TotNbrDl.sum"]; !ok || dl != 0 {
				t.Errorf("TB.TotNbrDl.sum = %v (present %v), want a real 0", dl, ok)
			}
			if len(r.Suppressed) != 0 {
				t.Errorf("suppressed %v", r.Suppressed)
			}
		})
	}
}

// TestGuardLeavesCellLevelValues: on the same input, k changes only per-UE-derived values.
func TestGuardLeavesCellLevelValues(t *testing.T) {
	ues := func(i int) []float64 {
		if i%4 == 0 {
			return []float64{1e3, 2e3}
		}
		return five(3e3)
	}
	strict, loose := newAgg(t, AggregatorOptions{MinUEs: 5}), newAgg(t, AggregatorOptions{MinUEs: 1})
	every4s(strict, ues)
	every4s(loose, ues)
	rs, rl := recordAt(t, strict, vm), recordAt(t, loose, vm)
	n := 0
	for _, m := range MeasurementsOf(ScopeCell) {
		if m.PerUE {
			continue
		}
		vs, okS := rs.Measurements[m.Name]
		vl, okL := rl.Measurements[m.Name]
		if okS != okL || vs != vl {
			t.Errorf("%s: k=5 %v (%v), k=1 %v (%v)", m.Name, vs, okS, vl, okL)
		}
		if okS {
			n++
		}
	}
	if n < 3 || rs.Reports != rl.Reports || *rs.UEsSampled != *rl.UEsSampled {
		t.Errorf("compared %d values; reports %d/%d", n, rs.Reports, rl.Reports)
	}
	// The mean keeps its per-report rule: the 5-UE reports' mean, 3000 kbit/s.
	if v := rs.Measurements[MeasUeMacRateDl]; v != 3 {
		t.Errorf("%s = %v, want 3 kbit/s", MeasUeMacRateDl, v)
	}
}

// --- the per-active-UE MAC rate names --------------------------------------------------------

func TestUeMacRateRenamed(t *testing.T) {
	if _, ok := Lookup("DRB.UEThpDl"); ok {
		t.Error("DRB.UEThpDl is reserved for a TS 28.552 implementation: not in the table")
	}
	m, ok := Lookup(MeasUeMacRateDl)
	if !ok || m.Fidelity != VendorSpecific || !m.PerUE || m.Scope != ScopeCell {
		t.Fatalf("row %+v", m)
	}
	if HistoryName(MeasUeMacRateDl) != "vs_ocudu_uemacratedlmean" {
		t.Errorf("history name %s", HistoryName(MeasUeMacRateDl))
	}
	if !strings.Contains(m.Note, "NOT DRB.UEThpDl") || !strings.Contains(m.Note, "radio") {
		t.Errorf("note %q", m.Note)
	}
	if _, ok := Lookup(ExpMacVolDl); ok {
		t.Errorf("%s must not be in the table before it is verified live", ExpMacVolDl)
	}
}

// --- the experimental MAC volume --------------------------------------------------------------

// volAgg has a 6 s max report gap: above the 4 s ZMQ cadence, below two reports.
func volAgg(t *testing.T, period time.Duration) *Aggregator {
	t.Helper()
	return newAgg(t, AggregatorOptions{
		Grace:     10 * time.Second,
		MacVolume: &MacVolumeOptions{ReportPeriod: period, MaxReportGap: 6 * time.Second},
	})
}

func TestMacVolumeConversion(t *testing.T) {
	// Per report: (1e6 + 2e6 + 250 + 250 + 500) bit/s from five UEs with traffic; OCUDU's dl_brate
	// is ACKed bits / the report duration, so x period gives the report's ACKed bits. 15 reports.
	rates := []float64{1e6, 2e6, 250, 250, 500}
	for _, c := range []struct {
		period time.Duration
		want   float64
	}{
		{time.Second, 15 * 3001},              // kbit
		{500 * time.Millisecond, 15 * 1500.5}, // the same rates over half the period: half the bits
	} {
		a := volAgg(t, c.period)
		every4s(a, func(int) []float64 { return rates })
		e := recordAt(t, a, vm).Experimental
		if e == nil || e.MacVolDlKbit == nil || math.Abs(*e.MacVolDlKbit-c.want) > 1e-6 {
			t.Fatalf("period %s: %+v, want %v kbit", c.period, e, c.want)
		}
		if e.SchedReports != 15 || e.ShortReports != 0 || e.MaxReportGapMs != 4000 || e.Withheld != "" ||
			len(e.ReportGapsMs) != 15 || e.CloseGapMs == nil || *e.CloseGapMs != 4000 {
			t.Errorf("period %s: %+v", c.period, e)
		}
	}
}

func TestMacVolumeValidity(t *testing.T) {
	cases := []struct {
		name   string
		feed   func(a *Aggregator)
		want   float64 // <0: withheld
		reason string
	}{
		{"zero traffic with 5 listed UEs is a real 0", func(a *Aggregator) {
			every4s(a, func(int) []float64 { return five(0) })
		}, 0, ""},
		{"a report with 4 listed UEs", func(a *Aggregator) {
			every4s(a, func(i int) []float64 {
				if i == 14 {
					return []float64{1, 1, 1, 1}
				}
				return five(1)
			})
		}, -1, "fewer than k=5 listed UEs in 1 of 15"},
		{"6 listed UEs are fine", func(a *Aggregator) {
			every4s(a, func(int) []float64 { return []float64{1e3, 1e3, 1e3, 1e3, 1e3, 1e3} })
		}, 15 * 6, ""},
		{"a missing report inside the minute", func(a *Aggregator) {
			every4s(a, func(int) []float64 { return five(1e3) })
			// rebuilt below without report 7 (see missing)
		}, -2, ""},
		{"no report in the last 12 s before the next minute's first one", func(a *Aggregator) {
			a.Add(sched(vm.Add(-2*time.Second), five(1)...), vm.Add(-2*time.Second))
			for s := 2; s <= 50; s += 4 {
				at := vm.Add(time.Duration(s) * time.Second)
				a.Add(sched(at, five(1)...), at)
			}
			a.Add(sched(vm.Add(62*time.Second), five(1)...), vm.Add(62*time.Second))
		}, -1, "gap 12s to the next minute's first report exceeds 6s"},
		{"not closed: no later report before the minute is finalised", func(a *Aggregator) {
			a.Add(sched(vm.Add(-2*time.Second), five(1)...), vm.Add(-2*time.Second))
			for s := 2; s <= 58; s += 4 {
				at := vm.Add(time.Duration(s) * time.Second)
				a.Add(sched(at, five(1)...), at)
			}
		}, -1, "not closed"},
		{"five active UEs", func(a *Aggregator) {
			every4s(a, func(int) []float64 { return []float64{1e3, 2e3, 3e3, 4e3, 5e3} })
		}, 15 * 15, ""},
		{"four idle and one active UE", func(a *Aggregator) {
			every4s(a, func(int) []float64 { return []float64{8e3, 0, 0, 0, 0} })
		}, -1, "non-zero total from fewer than k=5 UEs with DL traffic in 15 of 15"},
		{"one report with four idle and one active UE, the rest all idle", func(a *Aggregator) {
			every4s(a, func(i int) []float64 {
				if i == 9 {
					return []float64{8e3, 0, 0, 0, 0}
				}
				return five(0)
			})
		}, -1, "in 1 of 15"},
		{"no earlier report in the session", func(a *Aggregator) {
			for s := 2; s <= 58; s += 4 {
				at := vm.Add(time.Duration(s) * time.Second)
				a.Add(sched(at, five(1)...), at)
			}
		}, -1, "no earlier report"},
		{"the session ended in the minute", func(a *Aggregator) {
			every4s(a, func(int) []float64 { return five(1) })
			a.EndSession()
		}, -1, "session with the gNB ended"},
		{"a null dl_brate", func(a *Aggregator) {
			every4s(a, func(i int) []float64 {
				if i == 5 {
					return []float64{1, 1, math.NaN(), 1, 1}
				}
				return five(1)
			})
		}, -1, "non-finite dl_brate"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a := volAgg(t, time.Second)
			if c.want == -2 { // missing report: 4 s cadence with report 7 absent (an 8 s gap)
				a.Add(sched(vm.Add(-2*time.Second), five(1e3)...), vm.Add(-2*time.Second))
				for i := 0; i <= 15; i++ {
					if i == 7 {
						continue
					}
					at := vm.Add(time.Duration(2+4*i) * time.Second)
					a.Add(sched(at, five(1e3)...), at)
				}
				c.want, c.reason = -1, "report gap 8s exceeds 6s"
			} else {
				c.feed(a)
			}
			e := recordAt(t, a, vm).Experimental
			if e == nil {
				t.Fatal("no experimental output")
			}
			if c.want < 0 {
				if e.MacVolDlKbit != nil || !strings.Contains(e.Withheld, c.reason) {
					t.Fatalf("%+v, want withheld: %q", e, c.reason)
				}
				return
			}
			if e.MacVolDlKbit == nil || math.Abs(*e.MacVolDlKbit-c.want) > 1e-9 {
				t.Fatalf("%+v (withheld %q), want %v kbit", e, e.Withheld, c.want)
			}
		})
	}
}

func TestMacVolumePartialMinute(t *testing.T) {
	if _, err := NewAggregator(AggregatorOptions{MacVolume: &MacVolumeOptions{ReportPeriod: time.Second}}); err == nil {
		t.Fatal("a MAC volume without a calibrated max report gap must be refused")
	}
	a, err := NewAggregator(AggregatorOptions{MacVolume: &MacVolumeOptions{
		ReportPeriod: time.Second,
		MaxReportGap: 1500 * time.Millisecond,
	}})
	if err != nil {
		t.Fatal(err)
	}
	every4s(a, func(int) []float64 { return five(1) })
	// The first minute of the session (only the report at vm-2s) is partial.
	first := recordAt(t, a, vm.Add(-time.Minute))
	if first.Experimental.MacVolDlKbit != nil || !strings.Contains(first.Experimental.Withheld, "first minute") {
		t.Fatalf("%+v", first.Experimental)
	}
	// A gap set for a real-time radio (1.5 s) withholds the 4 s ZMQ cadence: a deployment must
	// set --max-report-gap from its measured cadence.
	if e := recordAt(t, a, vm).Experimental; e.MacVolDlKbit != nil || !strings.Contains(e.Withheld, "4s exceeds 1.5s") {
		t.Fatalf("%+v", e)
	}
}

// TestMacVolumeNotHistory: the volume is never stored by the collector, and the record carries
// no identifier.
func TestMacVolumeNotHistory(t *testing.T) {
	a := volAgg(t, time.Second)
	every4s(a, func(int) []float64 { return five(2e3) })
	r := recordAt(t, a, vm)
	p, unknown, err := PointOf(r)
	if err != nil || unknown != 0 {
		t.Fatalf("point %v unknown %d", err, unknown)
	}
	for k := range p.Values {
		if strings.Contains(k, "macvol") {
			t.Errorf("history value %s", k)
		}
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if !strings.Contains(s, `"experimental":{"VS.OCUDU.MacVolDl":150,`) {
		t.Errorf("record JSON %s", s)
	}
	for _, bad := range []string{idKeyRNTI, `"ue"`, "ue_id", "imsi"} {
		if strings.Contains(s, bad) {
			t.Errorf("identifier key %s in %s", bad, s)
		}
	}
	off := newAgg(t, AggregatorOptions{})
	every4s(off, func(int) []float64 { return five(2e3) })
	if e := recordAt(t, off, vm).Experimental; e != nil {
		t.Errorf("experimental output without the option: %+v", e)
	}
}

func TestDecodeNullDlBrate(t *testing.T) {
	m, err := Decode([]byte(`{"timestamp":"2026-11-25T10:01:02.000","cells":[{"cell_metrics":{"pci":1},` +
		`"ue_list":[{"dl_brate":null,"ul_brate":1},{"ul_brate":1},{"dl_brate":2000,"ul_brate":1}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	u := m.Scheduler[0].UEs
	if !math.IsNaN(u[0].DlBrateBps) || !math.IsNaN(u[1].DlBrateBps) || u[2].DlBrateBps != 2000 {
		t.Fatalf("dl_brate %v %v %v", u[0].DlBrateBps, u[1].DlBrateBps, u[2].DlBrateBps)
	}
}

// gnbMetricsFixture is the metrics section of an OCUDU gNB configuration.
const gnbMetricsFixture = "testdata/gnb_metrics.yml"

func TestMacVolumeConfig(t *testing.T) {
	cfg, err := os.ReadFile(gnbMetricsFixture)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := GNBReportPeriod(cfg); err != nil || p != time.Second {
		t.Fatalf("gNB configuration fixture: %s %v", p, err)
	}
	if _, err := GNBReportPeriod([]byte("metrics:\n  enable_json: true\n")); err == nil {
		t.Error("a configuration without du_report_period must be refused (no assumed default)")
	}
	for _, c := range []struct {
		ms   int
		cfg  []byte
		want time.Duration // 0: error
	}{
		{0, cfg, time.Second},
		{1000, nil, time.Second},
		{1000, cfg, time.Second},
		{500, cfg, 0}, // a mismatch is refused
		{0, nil, 0},   // nothing given
		{-1, nil, 0},
	} {
		o, err := MacVolumeConfig(c.ms, c.cfg, 6*time.Second)
		switch {
		case c.want == 0 && err == nil:
			t.Errorf("ms %d cfg %v: accepted %+v", c.ms, c.cfg != nil, o)
		case c.want != 0 && (err != nil || o.ReportPeriod != c.want):
			t.Errorf("ms %d cfg %v: %+v %v", c.ms, c.cfg != nil, o, err)
		}
	}
	if _, err := MacVolumeConfig(1000, nil, 0); err == nil {
		t.Error("a missing --max-report-gap must be refused")
	}
	for _, o := range []MacVolumeOptions{
		{ReportPeriod: 1500 * time.Microsecond},
		{ReportPeriod: time.Second, MaxReportGap: 500 * time.Millisecond},
	} {
		if _, err := NewAggregator(AggregatorOptions{MacVolume: &o}); err == nil {
			t.Errorf("options %+v accepted", o)
		}
	}
}

// TestMacVolumeConcentration: five active UEs with one dominant contributor pass the k=5
// contributor rule. The concentration is measured here, on the synthetic inputs only; the record
// carries counts and the cell total, never a per-UE value or share. The rule is therefore NOT a
// formal privacy guarantee against a dominant contributor.
func TestMacVolumeConcentration(t *testing.T) {
	rates := []float64{9.6e6, 1e5, 1e5, 1e5, 1e5} // bit/s
	a := volAgg(t, time.Second)
	every4s(a, func(int) []float64 { return rates })
	r := recordAt(t, a, vm)
	e := r.Experimental
	if e.MacVolDlKbit == nil || *e.MacVolDlKbit != 15*1e4 {
		t.Fatalf("%+v (withheld %q)", e, e.Withheld)
	}
	top, sum := 0.0, 0.0
	for _, v := range rates {
		sum += v
		top = math.Max(top, v)
	}
	t.Logf("synthetic top-1 share %.2f of the cell total: published (no dominance threshold set)", top/sum)
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	var keys map[string]any
	if err := json.Unmarshal(b, &keys); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{
		"VS.OCUDU.MacVolDl": true, "schedReports": true, "shortReports": true,
		"fewContributorReports": true, "reportGapsMs": true, "maxReportGapMs": true, "closeGapMs": true,
	}
	for k := range keys {
		if !allowed[k] {
			t.Errorf("experimental field %q", k)
		}
	}
}

// TestMacVolumeLateReport: a report arriving after its minute was finalised is dropped and
// counted; the published record never changes.
func TestMacVolumeLateReport(t *testing.T) {
	a := volAgg(t, time.Second)
	a.Add(sched(vm.Add(-2*time.Second), five(1)...), vm.Add(-2*time.Second))
	for s := 2; s <= 58; s += 4 {
		at := vm.Add(time.Duration(s) * time.Second)
		a.Add(sched(at, five(1)...), at)
	}
	a.Flush(vm.Add(70 * time.Second)) // minute end + grace: finalised, not closed
	before := a.Records(vm)[0]
	if before.Experimental.MacVolDlKbit != nil || !strings.Contains(before.Experimental.Withheld, "not closed") {
		t.Fatalf("%+v", before.Experimental)
	}
	a.Add(sched(vm.Add(59*time.Second), five(1)...), vm.Add(71*time.Second)) // late
	a.Add(sched(vm.Add(62*time.Second), five(1)...), vm.Add(72*time.Second))
	after := a.Records(vm)[0]
	if a.Snapshot().LateDropped != 1 || after.Experimental.Withheld != before.Experimental.Withheld ||
		after.Experimental.MacVolDlKbit != nil {
		t.Fatalf("late %d, record %+v", a.Snapshot().LateDropped, after.Experimental)
	}
}

func TestMacVolumeGraceMustCoverGap(t *testing.T) {
	_, err := NewAggregator(AggregatorOptions{
		Grace:     5 * time.Second,
		MacVolume: &MacVolumeOptions{ReportPeriod: time.Second, MaxReportGap: 6 * time.Second},
	})
	if err == nil || !strings.Contains(err.Error(), "grace") {
		t.Fatalf("err %v", err)
	}
}

// TestPerUESumMissingCounter: a listed UE without a HARQ/CRC count is missing data, not zero.
func TestPerUESumMissingCounter(t *testing.T) {
	m, err := Decode([]byte(`{"timestamp":"2026-11-25T10:01:02.000","cells":[{"cell_metrics":{"pci":1},"ue_list":[` +
		strings.Repeat(`{"dl_brate":0,"ul_brate":0,"dl_nof_ok":0,"dl_nof_nok":0,"ul_nof_ok":0,"ul_nof_nok":0},`, 4) +
		`{"dl_brate":0,"ul_brate":0,"dl_nof_nok":0,"ul_nof_ok":0,"ul_nof_nok":0}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if !math.IsNaN(m.Scheduler[0].UEs[4].DlNofOk) {
		t.Fatalf("absent dl_nof_ok decoded as %v", m.Scheduler[0].UEs[4].DlNofOk)
	}
	a := newAgg(t, AggregatorOptions{MinUEs: 5})
	a.Add(m, vm.Add(2*time.Second))
	r := recordAt(t, a, vm)
	if _, ok := r.Measurements["TB.TotNbrDl.sum"]; ok {
		t.Error("TB.TotNbrDl.sum stored with a missing dl_nof_ok")
	}
	if why := r.SuppressedReasons["TB.TotNbrDl.sum"]; !strings.Contains(why, "lacked the value in 1 of 1") {
		t.Errorf("reason %q", why)
	}
	// The other sums of the same report are complete, and their zeros are real.
	for _, n := range []string{"TB.ErrTotNbrDl.sum", "TB.TotNbrUl.sum", "TB.ErrTotNbrUl.sum"} {
		if v, ok := r.Measurements[n]; !ok || v != 0 {
			t.Errorf("%s = %v (present %v), want a real 0", n, v, ok)
		}
	}
}

func TestUeMacRateUlRenamed(t *testing.T) {
	if _, ok := Lookup("DRB.UEThpUl"); ok {
		t.Error("DRB.UEThpUl is reserved for a TS 28.552 implementation: not in the table")
	}
	m, ok := Lookup(MeasUeMacRateUl)
	if !ok || m.Fidelity != VendorSpecific || HistoryName(MeasUeMacRateUl) != "vs_ocudu_uemacrateulmean" ||
		!strings.Contains(m.Note, "NOT DRB.UEThpUl") {
		t.Fatalf("row %+v", m)
	}
}
