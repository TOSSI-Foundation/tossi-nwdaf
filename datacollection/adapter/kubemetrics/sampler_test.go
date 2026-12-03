// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package kubemetrics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

var t0 = time.Date(2026, 10, 24, 8, 18, 20, 0, time.UTC) // 9 s after the fixture's AMF timestamp

// The AMF and SMF of the fixture's deployment, as NRF discovery returns them.
const (
	nfSMF      = "SMF"
	labSMFRoot = "https://smf:29502"
	labAMFID   = "8f028760-dd91-5b19-8181-b45e2f446da6"
	labSMFID   = "4ca692ec-e662-4de2-b90c-365e1f211b90"
)

type fakeLister struct {
	mu   sync.Mutex
	list PodMetricsList
	err  error
	n    int
}

func (f *fakeLister) List(ctx context.Context) (PodMetricsList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	return f.list, f.err
}

func (f *fakeLister) Namespace() string { return testNamespace }

func (f *fakeLister) set(list PodMetricsList, err error) {
	f.mu.Lock()
	f.list, f.err = list, err
	f.mu.Unlock()
}

type fakeResolver map[string][]nfctx.Producer

func (r fakeResolver) Producers(nfType string) []nfctx.Producer { return r[nfType] }

type countRecorder struct {
	mu      sync.Mutex
	polls   map[string]int
	samples map[string]int
}

func newCountRecorder() *countRecorder {
	return &countRecorder{polls: map[string]int{}, samples: map[string]int{}}
}

func (c *countRecorder) ObserveResourceMetricsPoll(result string) {
	c.mu.Lock()
	c.polls[result]++
	c.mu.Unlock()
}

func (c *countRecorder) ObserveResourceMetricsSample(workload, result string) {
	c.mu.Lock()
	c.samples[workload+"/"+result]++
	c.mu.Unlock()
}

func (c *countRecorder) sample(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.samples[key]
}

// The fixture deployment's producers, as the inventory holds them (API roots from NRF discovery).
var labInventory = fakeResolver{
	nfAMF: {{NfInstanceID: labAMFID, NfType: nfAMF, APIRoot: "https://amf:29518"}},
	nfSMF: {{NfInstanceID: labSMFID, NfType: nfSMF, APIRoot: labSMFRoot}},
}

var labWorkloads = []Workload{
	{App: appAMF, NFType: nfAMF},
	{App: "smf", NFType: nfSMF},
	{App: "nrf", NFType: "NRF"},
	{App: "upf", NFType: "UPF"},
	{App: "pcf", NFType: "PCF"},
}

func labList(t *testing.T) PodMetricsList {
	t.Helper()
	var l PodMetricsList
	if err := json.Unmarshal(fixture(t), &l); err != nil {
		t.Fatal(err)
	}
	return l
}

func newTestSampler(l Lister, r Resolver, rec Recorder, clk clock.Clock) *Sampler {
	return New(Options{
		Lister: l, Resolver: r, Workloads: labWorkloads, Clock: clk, Recorder: rec,
		Interval: 30 * time.Second, Timeout: 5 * time.Second, Retention: 10 * time.Minute, StaleAfter: 90 * time.Second,
	})
}

func mustPoll(t *testing.T, s *Sampler) {
	t.Helper()
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func approx(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

func TestSamplerMapsTheLabPods(t *testing.T) {
	clk := clock.NewManual(t0)
	rec := newCountRecorder()
	s := newTestSampler(&fakeLister{list: labList(t)}, labInventory, rec, clk)
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}

	byKey := map[string]observation.Measurement{}
	for _, m := range s.Latest() {
		byKey[m.Scope.Workload+" "+string(m.Name)] = m
	}
	if len(byKey) != 8 { // amf, smf, nrf, upf × cpu, memory; pcf has no pod; kafka is not configured
		t.Fatalf("%d series, want 8: %v", len(byKey), byKey)
	}

	amf := byKey["amf nf.resource.cpu.usage"]
	if !approx(amf.Value, 0.031506418) || amf.Unit != observation.UnitCores {
		t.Errorf("AMF CPU %v %s", amf.Value, amf.Unit)
	}
	if amf.Scope != (observation.Scope{NFType: nfAMF, NFInstanceID: labAMFID, Workload: appAMF}) {
		t.Errorf("AMF scope %+v", amf.Scope)
	}
	wantProv := observation.Provenance{
		Collector: Collector, Basis: observation.BasisMapped3GPP, SpecRef: SpecRef,
		Interval: 18540 * time.Millisecond, Collected: t0, Quality: 0,
	}
	if amf.Prov != wantProv || !amf.Time.Equal(time.Date(2026, 10, 24, 8, 18, 11, 0, time.UTC)) {
		t.Errorf("AMF provenance %+v at %v, want %+v", amf.Prov, amf.Time, wantProv)
	}
	if m := byKey["amf nf.resource.memory.usage"]; !approx(m.Value, 26592*1024) || m.Unit != observation.UnitBytes {
		t.Errorf("AMF memory %v %s", m.Value, m.Unit)
	}
	if m := byKey["smf nf.resource.cpu.usage"]; m.Scope.NFInstanceID != labSMFID || m.Prov.Quality != 0 {
		t.Errorf("SMF %+v", m)
	}

	// The NRF and the UPF are not in the inventory (it follows only AMF and SMF): the NF
	// type is known, the instance is not.
	for _, w := range []string{"nrf", "upf"} {
		m := byKey[w+" nf.resource.cpu.usage"]
		if m.Scope.NFInstanceID != "" || m.Prov.Quality != observation.QualityInstanceUnresolved {
			t.Errorf("%s: instance %q quality %v, want unresolved", w, m.Scope.NFInstanceID, m.Prov.Quality)
		}
	}
	// The UPF pod's five containers are summed (bessd, pfcp-agent, routectl, web, arping).
	if m := byKey["upf nf.resource.cpu.usage"]; !approx(m.Value, (38825777+4133522+791491633+609503+152095189)*1e-9) {
		t.Errorf("UPF CPU %v", m.Value)
	}

	if rec.sample("amf/"+SampleStored) != 1 || rec.sample("pcf/"+SampleMissing) != 1 || rec.polls[PollOK] != 1 {
		t.Errorf("counters polls %v samples %v", rec.polls, rec.samples)
	}
}

func TestSamplerDuplicateStaleAndFuture(t *testing.T) {
	clk := clock.NewManual(t0)
	rec := newCountRecorder()
	l := &fakeLister{list: labList(t)}
	s := newTestSampler(l, labInventory, rec, clk)
	mustPoll(t, s)

	// The same API timestamp again: not stored twice.
	clk.Advance(10 * time.Second)
	mustPoll(t, s)
	if n := len(s.Series(appAMF, observation.NFCPUUsage)); n != 1 || rec.sample("amf/"+SampleDuplicate) != 1 {
		t.Errorf("after a repeated sample: %d stored, duplicates %d", n, rec.sample("amf/"+SampleDuplicate))
	}

	// metrics-server stopped refreshing: a new timestamp, but 2 min old when read.
	clk.Advance(5 * time.Minute)
	stale := labList(t)
	for i := range stale.Items {
		stale.Items[i].Timestamp = clk.Now().Add(-2 * time.Minute)
	}
	l.set(stale, nil)
	mustPoll(t, s)
	ser := s.Series(appAMF, observation.NFCPUUsage)
	if len(ser) != 2 || !ser[1].Prov.Quality.Has(observation.QualityStale) || rec.sample("amf/"+SampleStale) != 1 {
		t.Errorf("stale sample: series %d, quality %v", len(ser), ser[len(ser)-1].Prov.Quality)
	}

	// An older timestamp after a newer one: never stored out of order.
	older := labList(t)
	for i := range older.Items {
		older.Items[i].Timestamp = clk.Now().Add(-3 * time.Minute)
	}
	l.set(older, nil)
	mustPoll(t, s)
	if n := len(s.Series(appAMF, observation.NFCPUUsage)); n != 2 {
		t.Errorf("an older sample was stored: %d", n)
	}

	// Dated beyond the tolerance in the future: rejected.
	future := labList(t)
	for i := range future.Items {
		future.Items[i].Timestamp = clk.Now().Add(5 * time.Minute)
	}
	l.set(future, nil)
	mustPoll(t, s)
	if n := len(s.Series(appAMF, observation.NFCPUUsage)); n != 2 || rec.sample("amf/"+SampleInvalid) != 1 {
		t.Errorf("a future sample: %d stored, invalid %d", n, rec.sample("amf/"+SampleInvalid))
	}
}

func pod(app, name string, ts time.Time, window string, containers ...ContainerMetrics) PodMetrics {
	var p PodMetrics
	p.Metadata.Name = name
	p.Metadata.Labels = map[string]string{"app": app}
	p.Timestamp, p.Window, p.Containers = ts, window, containers
	return p
}

func ctr(name, cpu, mem string) ContainerMetrics {
	u := map[string]string{}
	if cpu != "" {
		u["cpu"] = cpu
	}
	if mem != "" {
		u["memory"] = mem
	}
	return ContainerMetrics{Name: name, Usage: u}
}

func TestSamplerQualityFlags(t *testing.T) {
	ts := t0.Add(-5 * time.Second)
	cases := []struct {
		name      string
		pods      []PodMetrics
		inventory fakeResolver
		cpu, mem  float64 // -1: no measurement
		cpuQ      observation.Quality
		memQ      observation.Quality
		interval  time.Duration
		instance  string
	}{
		{
			name: "rolling update: two pods summed, oldest time, longest window",
			pods: []PodMetrics{
				pod("smf", "smf-a", ts, "15s", ctr("smf", "100m", "10Mi")),
				pod("smf", "smf-b", ts.Add(-3*time.Second), "18s", ctr("smf", "50m", "5Mi")),
			},
			inventory: labInventory, cpu: 0.15, mem: 15 << 20,
			cpuQ: observation.QualityMultipleSources, memQ: observation.QualityMultipleSources,
			interval: 18 * time.Second, instance: labSMFID,
		},
		{
			name:      "a container without memory: memory partial",
			pods:      []PodMetrics{pod("smf", "smf-a", ts, "15s", ctr("smf", "100m", "10Mi"), ctr("side", "1m", ""))},
			inventory: labInventory, cpu: 0.101, mem: 10 << 20, memQ: observation.QualityPartial,
			interval: 15 * time.Second, instance: labSMFID,
		},
		{
			name:      "an unparsable CPU: CPU partial",
			pods:      []PodMetrics{pod("smf", "smf-a", ts, "15s", ctr("smf", "lots", "10Mi"), ctr("b", "2m", "1Mi"))},
			inventory: labInventory, cpu: 0.002, mem: 11 << 20, cpuQ: observation.QualityPartial,
			interval: 15 * time.Second, instance: labSMFID,
		},
		{
			name: "two SMF instances with the same Service: ambiguous",
			pods: []PodMetrics{pod("smf", "smf-a", ts, "15s", ctr("smf", "1", "1Ki"))},
			inventory: fakeResolver{nfSMF: {
				{NfInstanceID: "a", APIRoot: labSMFRoot}, {NfInstanceID: "b", APIRoot: "http://smf.aether-5gc.svc.cluster.local:29502"},
			}},
			cpu: 1, mem: 1024, cpuQ: observation.QualityAmbiguous, memQ: observation.QualityAmbiguous, interval: 15 * time.Second,
		},
		{
			name:      "no usable value at all",
			pods:      []PodMetrics{pod("smf", "smf-a", ts, "15s", ctr("smf", "x", "y"))},
			inventory: labInventory, cpu: -1, mem: -1,
		},
		{
			name:      "bad window",
			pods:      []PodMetrics{pod("smf", "smf-a", ts, "soon", ctr("smf", "1", "1"))},
			inventory: labInventory, cpu: -1, mem: -1,
		},
		{
			name:      "no timestamp",
			pods:      []PodMetrics{pod("smf", "smf-a", time.Time{}, "15s", ctr("smf", "1", "1"))},
			inventory: labInventory, cpu: -1, mem: -1,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := New(Options{
				Lister: &fakeLister{list: PodMetricsList{Kind: "PodMetricsList", Items: c.pods}}, Resolver: c.inventory,
				Workloads: []Workload{{App: "smf", NFType: nfSMF}}, Clock: clock.NewManual(t0),
				Interval: 30 * time.Second, Timeout: time.Second, Retention: time.Hour, StaleAfter: time.Minute,
			})
			if err := s.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			check := func(name observation.MetricName, want float64, q observation.Quality) {
				ser := s.Series("smf", name)
				if want < 0 {
					if len(ser) != 0 {
						t.Errorf("%s: stored %+v, want nothing", name, ser)
					}
					return
				}
				if len(ser) != 1 {
					t.Fatalf("%s: %d samples", name, len(ser))
				}
				m := ser[0]
				if !approx(m.Value, want) || m.Prov.Quality != q || m.Prov.Interval != c.interval || m.Scope.NFInstanceID != c.instance {
					t.Errorf("%s: value %v quality %v interval %v instance %q; want %v %v %v %q",
						name, m.Value, m.Prov.Quality, m.Prov.Interval, m.Scope.NFInstanceID, want, q, c.interval, c.instance)
				}
				if name == observation.NFCPUUsage && len(c.pods) > 1 && !m.Time.Equal(c.pods[1].Timestamp) {
					t.Errorf("time %v, want the oldest pod's", m.Time)
				}
			}
			check(observation.NFCPUUsage, c.cpu, c.cpuQ)
			check(observation.NFMemoryUsage, c.mem, c.memQ)
		})
	}
}

func TestSamplerRetentionAndPollErrors(t *testing.T) {
	clk := clock.NewManual(t0)
	rec := newCountRecorder()
	l := &fakeLister{}
	s := New(Options{
		Lister: l, Resolver: labInventory, Workloads: []Workload{{App: appAMF, NFType: nfAMF}}, Clock: clk, Recorder: rec,
		Interval: 30 * time.Second, Timeout: time.Second, Retention: 2 * time.Minute, StaleAfter: time.Minute,
	})
	for i := 0; i < 10; i++ {
		l.set(PodMetricsList{Items: []PodMetrics{pod(appAMF, "amf-x", clk.Now().Add(-time.Second), "15s", ctr(appAMF, fmt.Sprint(i), "1Mi"))}}, nil)
		if err := s.Poll(context.Background()); err != nil {
			t.Fatal(err)
		}
		clk.Advance(30 * time.Second)
	}
	// Ten samples 30 s apart, each dated 1 s before its poll; the last poll ran at
	// t0+4m30s, so the 2 min window keeps the samples dated from t0+2m30s on: values 6..9
	// (value 5 is dated t0+2m29s, just outside).
	ser := s.Series(appAMF, observation.NFCPUUsage)
	if len(ser) != 4 || ser[0].Value != 6 || ser[3].Value != 9 {
		vals := []float64{}
		for _, m := range ser {
			vals = append(vals, m.Value)
		}
		t.Errorf("retained %v, want [6 7 8 9]", vals)
	}

	last, err := s.Status()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("x: %w", ErrForbidden), PollForbidden},
		{fmt.Errorf("x: %w", ErrUnavailable), PollUnavailable},
		{fmt.Errorf("x: %w", ErrInvalidResponse), PollInvalid},
		{context.DeadlineExceeded, PollTimeout},
		{errors.New("connection refused"), PollError},
	} {
		l.set(PodMetricsList{}, c.err)
		if err := s.Poll(context.Background()); !errors.Is(err, c.err) {
			t.Errorf("Poll error %v, want %v", err, c.err)
		}
		if rec.polls[c.want] != 1 {
			t.Errorf("poll result %q not counted: %v", c.want, rec.polls)
		}
	}
	// A failed poll keeps the data and the time of the last success; nothing is invented.
	if got, err := s.Status(); !got.Equal(last) || err == nil {
		t.Errorf("Status() = %v, %v", got, err)
	}
	if n := len(s.Series(appAMF, observation.NFCPUUsage)); n != 4 {
		t.Errorf("a failed poll changed the series: %d", n)
	}
}

func TestSamplerRunPollsUntilCancelled(t *testing.T) {
	clk := clock.NewManual(t0)
	l := &fakeLister{list: labList(t)}
	var beats []time.Duration
	var mu sync.Mutex
	s := New(Options{
		Lister: l, Resolver: labInventory, Workloads: labWorkloads, Clock: clk,
		Interval: 30 * time.Second, Timeout: 5 * time.Second, Retention: time.Hour, StaleAfter: time.Minute,
		Heartbeat: func(d time.Duration) { mu.Lock(); beats = append(beats, d); mu.Unlock() },
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	for i := 0; i < 3; i++ {
		if d, ok := clk.WaitForTimer(5 * time.Second); !ok || d != 30*time.Second {
			t.Fatalf("poll %d: timer %v %v", i, d, ok)
		}
		clk.Advance(30 * time.Second)
	}
	if _, ok := clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("no fourth wait")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	l.mu.Lock()
	n := l.n
	l.mu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	if n != 4 || len(beats) != 4 || beats[0] != 35*time.Second {
		t.Errorf("%d polls, beats %v", n, beats)
	}
}

func TestHostMatches(t *testing.T) {
	cases := []struct {
		root string
		want bool
	}{
		{labSMFRoot, true},
		{"https://SMF:29502", true},
		{"http://smf.aether-5gc.svc.cluster.local:29502", true},
		{"https://smf.aether-5gc:29502", true},
		{"https://smf.other-ns.svc.cluster.local:29502", false},
		{"https://smf-2:29502", false},
		{"https://10.42.0.95:29502", false}, // pod IPs never match
		{"https://[fd00::1]:29502", false},
		{"::not a url", false},
		{"", false},
	}
	for _, c := range cases {
		if got := hostMatches(c.root, "smf", testNamespace); got != c.want {
			t.Errorf("hostMatches(%q) = %t, want %t", c.root, got, c.want)
		}
	}
	if got := hostMatches("https://nwdaf.aether-5gc.svc.cluster.local:29520", "nwdaf", testNamespace); !got {
		t.Error("the NWDAF's own FQDN form does not match")
	}
	// Workload.Service overrides the label value.
	id, q := resolveInstance(labInventory, Workload{App: "amf-pod", NFType: nfAMF, Service: appAMF}, testNamespace)
	if id == "" || q != 0 {
		t.Errorf("Service override: %q %v", id, q)
	}
	if id, q := resolveInstance(nil, Workload{App: appAMF, NFType: nfAMF}, testNamespace); id != "" || q != observation.QualityInstanceUnresolved {
		t.Errorf("nil resolver: %q %v", id, q)
	}
}

func TestQualityString(t *testing.T) {
	if s := observation.Quality(0).String(); s != "ok" {
		t.Errorf("zero quality %q", s)
	}
	q := observation.QualityStale | observation.QualityInstanceUnresolved
	if s := q.String(); s != "stale,instance-unresolved" {
		t.Errorf("quality %q", s)
	}
	if observation.BasisMapped3GPP.String() != "mapped-3gpp" {
		t.Error("basis name")
	}
}

// TestInstanceSeries (NF_LOAD input): the samples attributed to one NF instance, by
// metric; an unresolved instance (the NRF, the UPF) and the empty ID match nothing.
func TestInstanceSeries(t *testing.T) {
	clk := clock.NewManual(t0)
	s := newTestSampler(&fakeLister{list: labList(t)}, labInventory, newCountRecorder(), clk)
	mustPoll(t, s)
	cpu := s.InstanceSeries(labAMFID, observation.NFCPUUsage)
	if len(cpu) != 1 || !approx(cpu[0].Value, 0.031506418) || cpu[0].Scope.NFInstanceID != labAMFID {
		t.Errorf("AMF CPU series %+v", cpu)
	}
	if mem := s.InstanceSeries(labSMFID, observation.NFMemoryUsage); len(mem) != 1 || mem[0].Unit != observation.UnitBytes {
		t.Errorf("SMF memory series %+v", mem)
	}
	if got := s.InstanceSeries("", observation.NFCPUUsage); got != nil {
		t.Errorf("empty instance ID: %+v", got)
	}
	if got := s.InstanceSeries("not-followed", observation.NFCPUUsage); len(got) != 0 {
		t.Errorf("unknown instance: %+v", got)
	}
}
