// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package series

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

const (
	sliceKey = "1-010203"
	amfID    = "913a2f38-d92d-428b-8af2-15cba6eb8d7e"
	upfID    = "07619c4b-96fa-478b-923a-fb04af84b420"
)

var t0 = time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)

type fakeNRF struct{}

func (fakeNRF) Instances() []nrfload.Instance { return []nrfload.Instance{{ID: amfID, NFType: "AMF"}} }

func (fakeNRF) StatusSamples(string) []nrfload.StatusSample {
	return []nrfload.StatusSample{
		{At: t0.Add(-10 * time.Second), Status: gen.NFStatusREGISTERED}, // previous bucket
		{At: t0.Add(10 * time.Second), Status: gen.NFStatusREGISTERED},
		{At: t0.Add(40 * time.Second), Status: gen.NFStatusSUSPENDED},
	}
}

func (fakeNRF) Series(string) []observation.Measurement {
	return []observation.Measurement{
		{Time: t0.Add(-5 * time.Second), Value: 99},
		{Time: t0.Add(5 * time.Second), Value: 10},
		{Time: t0.Add(35 * time.Second), Value: 30},
		{Time: t0.Add(time.Minute), Value: 77}, // next bucket
	}
}

type fakeSlices struct{}

func (fakeSlices) Slices() []sliceload.Slice {
	sd := "010203"
	return []sliceload.Slice{{Snssai: gen.Snssai{Sst: 1, Sd: &sd}, Capacity: 100}}
}

func (fakeSlices) Samples(int) []sliceload.Sample {
	return []sliceload.Sample{{At: t0, Sessions: 2}, {At: t0.Add(10 * time.Second), Sessions: 4}, {At: t0.Add(20 * time.Second), Sessions: 6, Inconsistent: true}}
}

type fakeUEs struct{}

// 3 UEs from before the bucket, 5 from 0:45: time-weighted mean (3·45 + 5·15) / 60 = 3.5.
func (fakeUEs) Samples(gen.Snssai, time.Time, time.Time) []uecount.Sample {
	return []uecount.Sample{{At: t0.Add(-time.Minute), UEs: 3}, {At: t0.Add(45 * time.Second), UEs: 5}}
}

// TASamples: the same counts for the tracking area.
func (fakeUEs) TASamples(string, time.Time, time.Time) []uecount.Sample {
	return []uecount.Sample{{At: t0.Add(-time.Minute), UEs: 3}, {At: t0.Add(45 * time.Second), UEs: 5}}
}

type rec struct {
	mu     sync.Mutex
	points map[string]int
	writes map[string]int
}

func (r *rec) ObserveHistoryPoints(series, result string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.points == nil {
		r.points = map[string]int{}
	}
	r.points[series+"/"+result] += n
}

func (r *rec) ObserveHistoryWrite(result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writes == nil {
		r.writes = map[string]int{}
	}
	r.writes[result]++
}

func newAgg(t *testing.T, st store.History, r *rec) (*Aggregator, *clock.Manual) {
	t.Helper()
	clk := clock.NewManual(t0.Add(30 * time.Second))
	sd := "010203"
	a := New(Options{Store: st, Clock: clk, NRF: fakeNRF{}, Recorder: r})
	a.SetSources(nil, fakeSlices{}, fakeUEs{}, []gen.Snssai{{Sst: 1, Sd: &sd}})
	a.SetTASources(fakeUEs{}, []string{"001-01-000001"})
	return a, clk
}

func rng(t *testing.T, h store.History, q store.HistoryQuery) []store.HistoryPoint {
	t.Helper()
	got, err := h.Range(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func find(t *testing.T, points []store.HistoryPoint, series string) store.HistoryPoint {
	t.Helper()
	for _, p := range points {
		if p.Series == series {
			return p
		}
	}
	t.Fatalf("no %s point in %+v", series, points)
	return store.HistoryPoint{}
}

// TestBuild: each series of the bucket [t0, t0+1m) is computed from the samples inside it only.
func TestBuild(t *testing.T) {
	a, _ := newAgg(t, nil, &rec{})
	points := a.Build(t0.Add(time.Minute))
	// nf_load is built NRFLag (one interval) later: the pass at t0+2m holds its bucket t0.
	nf := find(t, a.Build(t0.Add(2*time.Minute)), store.SeriesNFLoad)
	if v := nf.Values; v["load_mean"] != 20 || v["load_max"] != 30 || v["load_min"] != 10 || v["load_count"] != 2 ||
		v["status_registered"] != 0.5 || v["status_samples"] != 2 {
		t.Errorf("nf_load %v", nf.Values)
	}
	if nf.Subject[store.SubjectNFType] != "AMF" || !nf.Start.Equal(t0) || nf.Interval != time.Minute {
		t.Errorf("nf_load point %+v", nf)
	}
	ss := find(t, points, store.SeriesSliceSessions)
	if v := ss.Values; v["sessions_mean"] != 4 || v["sessions_max"] != 6 || v["sessions_last"] != 6 || v["inconsistent_samples"] != 1 || v["capacity"] != 100 {
		t.Errorf("slice_sessions %v", ss.Values)
	}
	ue := find(t, points, store.SeriesSliceUEs)
	if v := ue.Values; v["ues_mean"] != 3.5 || v["ues_max"] != 5 || v["ues_last"] != 5 || v["known_seconds"] != 60 {
		t.Errorf("slice_ues %v", ue.Values)
	}
	if ue.Subject[store.SubjectSnssai] != sliceKey {
		t.Errorf("slice key %v", ue.Subject)
	}
	ta := find(t, points, store.SeriesTAUEs)
	if v := ta.Values; v["ues_mean"] != 3.5 || v["ues_max"] != 5 || ta.Subject[store.SubjectTAI] != "001-01-000001" {
		t.Errorf("ta_ues %+v", ta)
	}
}

// TestUsageAndEvents: UPF usage and event counts are summed per bucket, written once, and later
// data for a written bucket is late (dropped and counted), not merged.
func TestUsageAndEvents(t *testing.T) {
	r := &rec{}
	st := memory.New(memory.Options{Clock: clock.NewManual(t0)})
	a, clk := newAgg(t, st.History(), r)
	sd := "010203"
	slice := &gen.Snssai{Sst: 1, Sd: &sd}
	a.ObserveUsage(upfID, datacollection.Usage{Slice: slice, Start: t0.Add(-30 * time.Second), At: t0.Add(5 * time.Second), ULBytes: 100, DLBytes: 200, ULPackets: 1, DLPackets: 2})
	a.ObserveUsage(upfID, datacollection.Usage{Slice: slice, Start: t0.Add(-30 * time.Second), At: t0.Add(6 * time.Second), ULBytes: 50, DLBytes: 50, ULPackets: 1, DLPackets: 1})
	a.ObserveUsage(upfID, datacollection.Usage{At: t0.Add(7 * time.Second), ULBytes: 9})
	// Session peaks: summed (an upper bound of the UPF's peak) and their maximum.
	a.ObserveUsage(upfID, datacollection.Usage{Slice: slice, At: t0.Add(8 * time.Second), Peak: true, ULPeakBps: 1000, DLPeakBps: 4000})
	a.ObserveUsage(upfID, datacollection.Usage{Slice: slice, At: t0.Add(9 * time.Second), Peak: true, ULPeakBps: 3000, DLPeakBps: 1000})
	a.ObserveEEReport("AMF_EE", "REGISTRATION_STATE_REPORT")
	a.ObserveEEReport("AMF_EE", "REGISTRATION_STATE_REPORT")
	a.ObserveEEReport("AMF_EE", "not a valid event") // dropped at validation, not in the store
	a.Pass(context.Background(), t0.Add(time.Minute))

	got := rng(t, st.History(), store.HistoryQuery{Series: store.SeriesUPFUsage, Subject: map[string]string{store.SubjectSnssai: sliceKey}})
	if len(got) != 1 || got[0].Values["ul_bytes"] != 150 || got[0].Values["dl_packets"] != 3 || got[0].Values["reports"] != 4 ||
		got[0].Values["session_seconds"] != 71 || got[0].Subject[store.SubjectUPF] != upfID {
		t.Errorf("upf_usage %+v", got)
	}
	if v := got[0].Values; v["peak_reports"] != 2 || v["ul_peak_bps_sum"] != 4000 || v["dl_peak_bps_sum"] != 5000 ||
		v["ul_session_peak_bps_max"] != 3000 || v["dl_session_peak_bps_max"] != 4000 {
		t.Errorf("peaks %v", v)
	}
	if unknown := rng(t, st.History(), store.HistoryQuery{Series: store.SeriesUPFUsage, Subject: map[string]string{store.SubjectSnssai: "unknown"}}); len(unknown) == 1 {
		if _, ok := unknown[0].Values["peak_reports"]; ok {
			t.Errorf("peaks without statistics: %v", unknown[0].Values)
		}
	}
	unknown := rng(t, st.History(), store.HistoryQuery{Series: store.SeriesUPFUsage, Subject: map[string]string{store.SubjectSnssai: "unknown"}})
	if len(unknown) != 1 || unknown[0].Values["ul_bytes"] != 9 {
		t.Errorf("unknown-slice usage %+v", unknown)
	}
	ev := rng(t, st.History(), store.HistoryQuery{Series: store.SeriesEEReports})
	if len(ev) != 1 || ev[0].Values["reports"] != 2 {
		t.Errorf("ee_reports %+v", ev)
	}
	if r.points["ee_reports/invalid"] != 1 {
		t.Errorf("invalid not counted: %v", r.points)
	}
	// A report for the written bucket arrives late.
	_ = clk
	a.ObserveUsage(upfID, datacollection.Usage{Slice: slice, At: t0.Add(50 * time.Second), ULBytes: 1})
	if r.points["upf_usage/late"] != 1 {
		t.Errorf("late not counted: %v", r.points)
	}
	got = rng(t, st.History(), store.HistoryQuery{Series: store.SeriesUPFUsage, Subject: map[string]string{store.SubjectSnssai: sliceKey}})
	if got[0].Values["ul_bytes"] != 150 {
		t.Errorf("stored point changed by a late report: %v", got[0].Values)
	}
}

type failing struct {
	store.History
	fail bool
	puts int
}

func (f *failing) Put(ctx context.Context, p []store.HistoryPoint) error {
	f.puts++
	if f.fail {
		return errors.New("down")
	}
	return f.History.Put(ctx, p)
}

// TestStoreFailureKeepsPoints: points of a failed write are written with the next pass.
func TestStoreFailureKeepsPoints(t *testing.T) {
	r := &rec{}
	mem := memory.New(memory.Options{Clock: clock.NewManual(t0)})
	f := &failing{History: mem.History(), fail: true}
	a, _ := newAgg(t, f, r)
	a.Pass(context.Background(), t0.Add(time.Minute))
	if got := rng(t, mem.History(), store.HistoryQuery{Series: store.SeriesNFLoad}); len(got) != 0 {
		t.Fatalf("written while failing: %v", got)
	}
	f.fail = false
	a.Pass(context.Background(), t0.Add(2*time.Minute))
	got := rng(t, mem.History(), store.HistoryQuery{Series: store.SeriesNFLoad})
	// nf_load lags one interval: the passes at t0+1m and t0+2m hold its buckets t0-1m and t0.
	if len(got) != 2 || !got[0].Start.Equal(t0.Add(-time.Minute)) || !got[1].Start.Equal(t0) {
		t.Errorf("pending point not written with the next bucket: %+v", got)
	}
	if r.writes[ResultFailed] != 1 || r.writes[ResultOK] != 1 {
		t.Errorf("writes %v", r.writes)
	}
}

// TestRunSchedule: Run writes the bucket Delay after it ends.
func TestRunSchedule(t *testing.T) {
	mem := memory.New(memory.Options{Clock: clock.NewManual(t0)})
	a, clk := newAgg(t, mem.History(), &rec{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.Run(ctx)
	if _, ok := clk.WaitForTimer(time.Second); !ok {
		t.Fatal("no timer")
	}
	clk.Advance(40 * time.Second) // t0+1m10s: bucket [t0, t0+1m) is due
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := rng(t, mem.History(), store.HistoryQuery{Series: store.SeriesNFLoad}); len(got) == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("bucket not written by Run")
}

// lateNRF is an NRF load source whose samples become visible over time, as the NF status
// manager's discovery sees them (at most a discovery interval after the NF's heart-beat).
type lateNRF struct {
	mu      sync.Mutex
	samples []observation.Measurement
}

func (*lateNRF) Instances() []nrfload.Instance               { return fakeNRF{}.Instances() }
func (*lateNRF) StatusSamples(string) []nrfload.StatusSample { return nil }
func (l *lateNRF) Series(string) []observation.Measurement {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]observation.Measurement(nil), l.samples...)
}

func (l *lateNRF) see(m observation.Measurement) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.samples = append(l.samples, m)
}

// TestNFLoadLateDiscovery: heart-beats at second 51 of each minute,
// discovery at second 38 of the next one: every load sample is seen after its bucket was due
// (end + Delay = second 10). With NRFLag every bucket still gets its sample; each point is
// written once, in time order.
func TestNFLoadLateDiscovery(t *testing.T) {
	mem := memory.New(memory.Options{Clock: clock.NewManual(t0)})
	l := &lateNRF{}
	a := New(Options{Store: mem.History(), Clock: clock.NewManual(t0), NRF: l})
	for i := 1; i <= 5; i++ {
		b := t0.Add(time.Duration(i) * time.Minute)
		// At b+10s the pass for the bucket that ends at b runs; at b+38s the discovery first
		// sees the heart-beat of b-1m+51s, which belongs to that bucket.
		a.Pass(context.Background(), b)
		l.see(observation.Measurement{Time: b.Add(-time.Minute + 51*time.Second), Value: float64(i)})
	}
	a.Pass(context.Background(), t0.Add(6*time.Minute))
	a.Pass(context.Background(), t0.Add(7*time.Minute))
	got := rng(t, mem.History(), store.HistoryQuery{Series: store.SeriesNFLoad})
	var loaded []store.HistoryPoint
	for _, p := range got {
		if _, ok := p.Values["load_mean"]; ok {
			loaded = append(loaded, p)
		}
	}
	got = loaded
	if len(got) != 5 {
		t.Fatalf("%d nf_load points with a load, want 5: %+v", len(got), got)
	}
	for i, p := range got {
		if !p.Start.Equal(t0.Add(time.Duration(i)*time.Minute)) || p.Values["load_mean"] != float64(i+1) || p.Values["load_count"] != 1 {
			t.Errorf("point %d: %+v", i, p)
		}
	}
}

// TestNRFLagRounded: the lag is whole intervals.
func TestNRFLagRounded(t *testing.T) {
	for _, c := range []struct{ interval, lag, want time.Duration }{
		{time.Minute, 0, time.Minute},
		{10 * time.Second, 0, time.Minute},
		{5 * time.Minute, 0, 5 * time.Minute},
		{time.Minute, 90 * time.Second, 2 * time.Minute},
	} {
		if got := New(Options{Interval: c.interval, NRFLag: c.lag}).o.NRFLag; got != c.want {
			t.Errorf("interval %s lag %s: %s, want %s", c.interval, c.lag, got, c.want)
		}
	}
}
