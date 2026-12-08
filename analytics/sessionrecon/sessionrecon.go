// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package sessionrecon is a release check of the limited TOO_FREQUENT_SERVICE_ACCESS: the
// PDU_SES_EST events received for a window and DNN are compared with the SMF's own count of the
// PDU_SES_EST events it generated, smf_pdu_session_established_events_total{id, dnn} (counted in
// the SMF exactly where the event is raised; id is the SMF instance, which a restart changes).
// It reads the counter from the core KPI scrapes (corekpi.Options.Tap), in memory only, and passes
// the window's exact SMF count to ueprivate.Frequency.Reconcile.
//
// The count over a window [s, e) is used only when it is exact:
//   - Counter values carry the scrape time, the events their SMF timestamp. A boundary b is exact
//     only when every SMF series has the same value at the last successful scrape at or before
//     b − Margin and at the first at or after b + Margin: no event near b, so the count at b is
//     known. Margin covers clock skew between the SMF and this NWDAF.
//   - Every SMF instance seen at either boundary must be present at both (an instance appearing
//     or leaving is an SMF change, withheld by the collection check anyway). A value that goes
//     down is a reset. Either way the window is not reconciled.
//   - No series for the DNN at a boundary (an SMF without the counter) is no source, never a
//     count of zero.
//   - A window that cannot be reconciled stays unreconciled, and is therefore withheld.
//
// Equality is necessary, not sufficient: a lost and a duplicated notification cancel out.
// ueprivate keeps a matching window withheld unless its reconciliation is trusted, which it is not
// (see ueprivate.Frequency).
package sessionrecon

import (
	"sort"
	"sync"
	"time"
)

// Reasons a count is not exact.
const (
	whyBusy     = "boundary-busy"
	whyNoScrape = "no-scrape"
	whyNoSeries = "no-series"
	whyInstance = "instance-change"
	whyReset    = "reset"
)

// Target is ueprivate.Frequency.
type Target interface {
	PendingReconciliation() []Pending
	Reconcile(dnn string, start time.Time, smfAccepted int) bool
}

// Pending mirrors ueprivate.Pending.
type Pending struct {
	DNN        string
	Start, End time.Time
}

// Sample is one series of the counter at one scrape.
type Sample struct {
	SMF, DNN string
	Value    float64
}

// Options configure the Reconciler.
type Options struct {
	Margin time.Duration // default 5 s
	Keep   time.Duration // scrape history kept; default 3 h
	Grace  time.Duration // the windows' grace (ueprivate.Frequency.Grace)
}

type scrape struct {
	at     time.Time
	values map[[2]string]float64 // (SMF, DNN) → value; nil for a failed scrape
}

// Stats count why windows could not be reconciled (aggregate).
type Stats struct {
	Reconciled, BoundaryBusy, NoScrape, NoSeries, InstanceChange, Reset int
}

// Reconciler keeps the recent scrapes of the counter. Safe for concurrent use.
type Reconciler struct {
	mu      sync.Mutex
	o       Options
	scrapes []scrape // ascending
	stats   Stats
}

// New returns a Reconciler.
func New(o Options) *Reconciler {
	if o.Margin <= 0 {
		o.Margin = 5 * time.Second
	}
	if o.Keep <= 0 {
		o.Keep = 3 * time.Hour
	}
	return &Reconciler{o: o}
}

// ObserveScrape records one scrape of the SMF metrics: the samples of the counter when ok, nothing
// usable otherwise.
func (r *Reconciler) ObserveScrape(at time.Time, ok bool, samples []Sample) {
	sc := scrape{at: at}
	if ok {
		sc.values = map[[2]string]float64{}
		for _, s := range samples {
			if s.SMF == "" || s.DNN == "" {
				continue
			}
			sc.values[[2]string{s.SMF, s.DNN}] = s.Value
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	i := sort.Search(len(r.scrapes), func(i int) bool { return r.scrapes[i].at.After(at) })
	r.scrapes = append(r.scrapes, scrape{})
	copy(r.scrapes[i+1:], r.scrapes[i:])
	r.scrapes[i] = sc
	cut := at.Add(-r.o.Keep)
	j := 0
	for j < len(r.scrapes) && r.scrapes[j].at.Before(cut) {
		j++
	}
	r.scrapes = r.scrapes[j:]
}

// countAt returns the per-SMF values of dnn at b when b is exact, and why not otherwise. r.mu held.
func (r *Reconciler) countAt(dnn string, b time.Time) (map[string]float64, string) {
	var before, after *scrape
	for i := range r.scrapes {
		s := &r.scrapes[i]
		if s.values == nil {
			continue
		}
		if !s.at.After(b.Add(-r.o.Margin)) {
			before = s
		}
		if !s.at.Before(b.Add(r.o.Margin)) && after == nil {
			after = s
		}
	}
	if before == nil || after == nil {
		return nil, whyNoScrape
	}
	vb, va := perSMF(before.values, dnn), perSMF(after.values, dnn)
	if len(vb) == 0 && len(va) == 0 {
		return nil, whyNoSeries // an SMF without the counter, or no event on the DNN yet: no source
	}
	if len(vb) != len(va) {
		return nil, whyInstance
	}
	for smf, v := range vb {
		w, ok := va[smf]
		switch {
		case !ok:
			return nil, whyInstance
		case w < v:
			return nil, whyReset
		case w != v:
			return nil, whyBusy
		}
	}
	return vb, ""
}

func perSMF(values map[[2]string]float64, dnn string) map[string]float64 {
	out := map[string]float64{}
	for k, v := range values {
		if k[1] == dnn {
			out[k[0]] = v
		}
	}
	return out
}

// Count returns the SMF's count of PDU_SES_EST events for dnn over [start, end), and whether it is
// exact.
func (r *Reconciler) Count(dnn string, start, end time.Time) (int, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	vs, why := r.countAt(dnn, start)
	if why != "" {
		return 0, why
	}
	ve, why := r.countAt(dnn, end)
	if why != "" {
		return 0, why
	}
	if len(vs) != len(ve) {
		return 0, whyInstance
	}
	n := 0.0
	for smf, v := range vs {
		w, ok := ve[smf]
		switch {
		case !ok:
			return 0, whyInstance
		case w < v:
			return 0, whyReset
		}
		n += w - v
	}
	return int(n), ""
}

// SMFTarget (experiment) is a Target that reconciles per SMF instance (ueprivate.Frequency.ReconcileSMF).
type SMFTarget interface {
	ReconcileSMF(dnn string, start time.Time, smfAccepted map[string]int) bool
}

// CountPerSMF is Count per SMF instance (experiment).
func (r *Reconciler) CountPerSMF(dnn string, start, end time.Time) (map[string]int, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	vs, why := r.countAt(dnn, start)
	if why != "" {
		return nil, why
	}
	ve, why := r.countAt(dnn, end)
	if why != "" {
		return nil, why
	}
	if len(vs) != len(ve) {
		return nil, whyInstance
	}
	out := map[string]int{}
	for smf, v := range vs {
		w, ok := ve[smf]
		switch {
		case !ok:
			return nil, whyInstance
		case w < v:
			return nil, whyReset
		}
		out[smf] = int(w - v)
	}
	return out, ""
}

// Tick reconciles every pending window whose end boundary can already be judged (now past its
// end + grace + margin). A window that cannot be reconciled is left pending and is retried, and
// stays withheld while it is pending.
func (r *Reconciler) Tick(now time.Time, t Target) {
	for _, p := range t.PendingReconciliation() {
		if now.Before(p.End.Add(r.o.Grace + r.o.Margin)) {
			continue
		}
		n, why := r.Count(p.DNN, p.Start, p.End)
		var per map[string]int
		st, perSMF := t.(SMFTarget)
		if perSMF && why == "" {
			per, why = r.CountPerSMF(p.DNN, p.Start, p.End)
		}
		r.mu.Lock()
		switch why {
		case "":
			r.stats.Reconciled++
		case whyBusy:
			r.stats.BoundaryBusy++
		case whyNoScrape:
			r.stats.NoScrape++
		case whyNoSeries:
			r.stats.NoSeries++
		case whyInstance:
			r.stats.InstanceChange++
		case whyReset:
			r.stats.Reset++
		}
		r.mu.Unlock()
		switch {
		case why == "" && perSMF:
			st.ReconcileSMF(p.DNN, p.Start, per)
		case why == "":
			t.Reconcile(p.DNN, p.Start, n)
		}
	}
}

// Stats returns the counters.
func (r *Reconciler) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}
