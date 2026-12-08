// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// The per-cell, per-minute aggregator. It is the only place where per-UE samples exist, and only
// as anonymous values inside the bucket of the current minute: a record carries per-cell values
// and a UE count, never a UE identifier or a per-UE value.

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Defaults.
const (
	DefaultInterval  = time.Minute
	DefaultRetention = 2 * time.Hour
	DefaultGrace     = 5 * time.Second
	DefaultMaxSkew   = 2 * time.Minute
	// DefaultMinUEs is the minimum-UE guard k: a minimum of k = 5 UEs per scheduler report.
	DefaultMinUEs = 5
	// DefaultMaxObjects bounds the cells, DUs and CU-CPs tracked at once.
	DefaultMaxObjects = 64
)

// CellID identifies the object of a record: infrastructure identifiers only.
type CellID struct {
	// Scope is ScopeCell, ScopeDU or ScopeCUCP.
	Scope string `json:"scope"`
	// PCI of an NR cell (scope cell). OCUDU's JSON carries no NR Cell Identity (NCI) or CGI.
	PCI *int `json:"pci,omitempty"`
	// GnbDuID of a gNB-DU (scope du).
	GnbDuID *uint64 `json:"gnbDuId,omitempty"`
	// PLMN is the operator-configured PLMN of the gNB ("00101"); OCUDU's JSON has no cell PLMN.
	PLMN string `json:"plmn,omitempty"`
}

// Key is the canonical, history-safe form of the object: "pci-<n>", "du-<n>" or "cucp".
func (c CellID) Key() string {
	switch {
	case c.Scope == ScopeCell && c.PCI != nil:
		return "pci-" + strconv.Itoa(*c.PCI)
	case c.Scope == ScopeDU && c.GnbDuID != nil:
		return "du-" + strconv.FormatUint(*c.GnbDuID, 10)
	case c.Scope == ScopeCUCP:
		return "cucp"
	}
	return ""
}

// CellKeyPattern is what Key returns.
var CellKeyPattern = regexp.MustCompile(`^(pci-[0-9]{1,4}|du-[0-9]{1,11}|cucp)$`)

// Record is one object's measurements over [Start, Start+Interval).
type Record struct {
	CellID CellID `json:"cellId"`
	// MeasuredObject is the 3GPP object class closest to the scope (NRCellDU) or a description
	// of the aggregate OCUDU reports.
	MeasuredObject string    `json:"measuredObject"`
	Start          time.Time `json:"start"`
	// Interval in seconds.
	Interval     int                `json:"interval"`
	Measurements map[string]float64 `json:"measurements"`
	// Partial marks the first minute of an object after the adapter (re)connected: its sums and
	// counter increases are left out.
	Partial bool `json:"partial,omitempty"`
	// UEsSampled (scope cell) is the largest number of UE entries in one scheduler report of the
	// minute: a count only, a lower bound on the distinct UEs.
	UEsSampled *int `json:"ues_sampled,omitempty"`
	// Reports is the number of OCUDU reports aggregated.
	Reports int `json:"reports"`
	// Suppressed lists the per-UE-derived measurements withheld by the minimum-UE guard.
	Suppressed []string `json:"suppressed,omitempty"`
	// SuppressedReasons gives, for each name in Suppressed, why it was withheld.
	SuppressedReasons map[string]string `json:"suppressedReasons,omitempty"`
	// Experimental holds values under evaluation (AggregatorOptions.MacVolume, scope cell). They
	// are not in the mapping table: the collector never stores them as history.
	Experimental *Experimental `json:"experimental,omitempty"`
}

// Experimental is the evaluation output of the cell DL MAC volume (ExpMacVolDl).
type Experimental struct {
	// MacVolDlKbit is the HARQ-ACKed DL MAC transport-block volume of the minute in kbit; nil
	// when withheld (Withheld says why). Zero is a real value.
	MacVolDlKbit *float64 `json:"VS.OCUDU.MacVolDl,omitempty"`
	// Withheld is why MacVolDlKbit is absent.
	Withheld string `json:"withheld,omitempty"`
	// SchedReports, ShortReports and FewContributorReports: scheduler reports of the minute, those
	// with fewer than k listed UEs, and those with a non-zero total from fewer than k UEs with
	// DL traffic. Counts only: no per-UE value.
	SchedReports          int `json:"schedReports"`
	ShortReports          int `json:"shortReports"`
	FewContributorReports int `json:"fewContributorReports"`
	// ReportGapsMs are the wall-clock gaps (OCUDU timestamps) from each report's predecessor to
	// it, for the reports of the minute; MaxReportGapMs is the largest; CloseGapMs is the gap from
	// the minute's last report to the first report of a later minute (nil: none arrived before
	// the minute was finalised). They are the completeness signal: OCUDU's JSON has no sequence
	// number.
	ReportGapsMs   []int64 `json:"reportGapsMs,omitempty"`
	MaxReportGapMs int64   `json:"maxReportGapMs"`
	CloseGapMs     *int64  `json:"closeGapMs,omitempty"`
}

// MacVolumeOptions enables the experimental cell DL MAC volume.
type MacVolumeOptions struct {
	// ReportPeriod is the gNB's metrics.periodicity.du_report_period. OCUDU computes dl_brate as
	// ACKed bytes x 8 / the report's duration, and in steady state a report lasts exactly this
	// period, so dl_brate [bit/s] x ReportPeriod [s] is the report's ACKed volume.
	ReportPeriod time.Duration
	// MaxReportGap: a larger wall-clock gap between consecutive scheduler reports (including the
	// gap to the next minute's first report, which closes the minute) means a report may be
	// missing: the minute is withheld.
	// OCUDU's JSON has no report sequence number or slot count, so this gap is the only
	// completeness signal. Required (no default): it is wall-clock time and must be calibrated on
	// the radio in use; a simulated (ZMQ) radio reports about every 4 s with a 1 s period.
	MaxReportGap time.Duration
}

// AggregatorOptions configures an Aggregator.
type AggregatorOptions struct {
	Interval  time.Duration // bucket length (one minute)
	Retention time.Duration // how long finished records are kept
	// Grace is how long after a bucket ends it stays open for late messages.
	Grace time.Duration
	// MaxSkew: a message timestamp further than this from the local clock is not trusted and the
	// receive time is used instead.
	MaxSkew time.Duration
	// MinUEs is k of the minimum-UE guard: a per-UE-derived value based on fewer than k UEs is
	// omitted. Default 5: applied per scheduler report, see addSchedCell.
	MinUEs int
	// MaxObjects bounds the objects tracked.
	MaxObjects int
	// PLMN, when set, is added to every cell identifier (an operator setting; must be 5 or 6 digits).
	PLMN string
	// MacVolume, when set, computes the experimental cell DL MAC volume (Record.Experimental).
	MacVolume *MacVolumeOptions
	// Now is the clock (time.Now by default).
	Now func() time.Time
}

var plmnPattern = regexp.MustCompile(`^[0-9]{5,6}$`)

// Stats counts what the aggregator did.
type Stats struct {
	Messages        map[Kind]int64
	Invalid         int64
	SkewedClock     int64
	LateDropped     int64
	ObjectsRejected int64
	RecordsEmitted  int64
	Suppressed      int64
}

// mean accumulates a mean, with the number of values behind it.
type mean struct {
	sum float64
	n   int
}

func (m *mean) add(v float64) {
	if finite(v) {
		m.sum += v
		m.n++
	}
}

func (m *mean) value() (float64, bool) {
	if m.n == 0 {
		return 0, false
	}
	return m.sum / float64(m.n), true
}

type sum struct {
	v    float64
	seen bool
}

func (s *sum) add(v float64) {
	if finite(v) {
		s.v += v
		s.seen = true
	}
}

type maxv struct {
	v    float64
	seen bool
}

func (m *maxv) add(v float64) {
	if finite(v) && (!m.seen || v > m.v) {
		m.v, m.seen = v, true
	}
}

// ratio is sum(num)/sum(den) over UEs.
type ratio struct {
	num, den float64
}

type bucket struct {
	id      CellID
	start   time.Time
	reports int
	// Values by measurement name.
	means  map[string]*mean
	sums   map[string]*sum
	maxes  map[string]*maxv
	ratios map[string]*ratio
	maxUEs int
	// guarded: per per-UE-derived measurement, the reports that qualified (at least k UEs
	// contributed in that one report) and those that did not.
	guarded map[string]*guardCount
	// partial: the first bucket of the object after the adapter (re)connected; its per-minute
	// sums and counter increases are incomplete and are left out (means, maxima and ratios stay).
	partial bool
	// vol: the experimental DL MAC volume (MacVolume): kbit summed over the reports with at least
	// k listed UEs, the scheduler reports, those with fewer than k listed UEs, a non-finite
	// dl_brate seen, the largest gap between reports, whether the first report had no predecessor
	// in the session, the gaps, whether a later report closed it, and whether the session ended.
	vol           float64
	volReports    int
	volShort      int
	volFewContrib int
	volInvalid    bool
	volOutOfOrder bool
	volNoPrev     bool
	volGaps       []time.Duration
	volMaxGap     time.Duration
	volClosed     bool          // a report of a later minute arrived (the minute is complete)
	volCloseGap   time.Duration // the gap from this minute's last report to that report
	sessionEnded  bool
}

type guardCount struct {
	qualifying, rejected int
	rejectedEmpty        int  // rejected reports without any UE entry (part of rejected)
	rejectedMissing      int  // rejected reports where a listed UE lacked a summed value (part of rejected)
	maxUEs               int  // the most UEs contributing in one qualifying report
	sum                  bool // a per-cell sum: valid only when every report of the minute qualified
}

func newBucket(id CellID, start time.Time) *bucket {
	return &bucket{
		id: id, start: start, means: map[string]*mean{}, sums: map[string]*sum{},
		maxes: map[string]*maxv{}, ratios: map[string]*ratio{},
	}
}

func (b *bucket) mean(name string) *mean {
	m := b.means[name]
	if m == nil {
		m = &mean{}
		b.means[name] = m
	}
	return m
}

func (b *bucket) sum(name string) *sum {
	s := b.sums[name]
	if s == nil {
		s = &sum{}
		b.sums[name] = s
	}
	return s
}

func (b *bucket) max(name string) *maxv {
	m := b.maxes[name]
	if m == nil {
		m = &maxv{}
		b.maxes[name] = m
	}
	return m
}

func (b *bucket) ratio(name string) *ratio {
	r := b.ratios[name]
	if r == nil {
		r = &ratio{}
		b.ratios[name] = r
	}
	return r
}

// Aggregator turns OCUDU messages into per-object one-minute records.
type Aggregator struct {
	o       AggregatorOptions
	mu      sync.Mutex
	open    map[string]*bucket  // object key + start
	base    map[string]float64  // cumulative counters: object key + "/" + name -> last value
	objects map[string]struct{} // tracked objects
	records []Record            // finished, by start then object key
	// watermark: buckets starting at or before it are finished.
	watermark time.Time
	stats     Stats
	// gen counts the connections (ResetBaselines); seenGen is the connection in which each
	// object was last seen. The first bucket of an object in a connection is partial: it misses
	// the reports before the (re)connection and the first report only sets counter baselines.
	gen     int
	seenGen map[string]int
	// lastSched: per cell object, the time of the last scheduler report of the session (MacVolume).
	lastSched  map[string]time.Time
	lastBucket map[string]*bucket
}

// NewAggregator returns an Aggregator.
//
// The minimum-UE guard k is at least DefaultMinUEs (privacy rule: k is never lowered; a larger
// k is stricter and allowed; 0 means the default): a smaller one is refused.
func NewAggregator(o AggregatorOptions) (*Aggregator, error) {
	if o.MinUEs < 0 || (o.MinUEs > 0 && o.MinUEs < DefaultMinUEs) {
		return nil, fmt.Errorf("ranpm: minimum-UE guard k=%d is below %d", o.MinUEs, DefaultMinUEs)
	}
	return newAggregator(o)
}

// newAggregator builds the aggregator for any k: the package's tests use it to check the
// aggregation arithmetic on recorded fixtures of one to three UEs. Nothing outside the package
// can reach it; NewAggregator is the only exported constructor.
func newAggregator(o AggregatorOptions) (*Aggregator, error) {
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Interval < time.Second || o.Interval%time.Second != 0 {
		return nil, fmt.Errorf("ranpm: interval %s is not a whole number of seconds", o.Interval)
	}
	if o.Retention <= 0 {
		o.Retention = DefaultRetention
	}
	if o.Grace <= 0 {
		o.Grace = DefaultGrace
	}
	if o.MaxSkew <= 0 {
		o.MaxSkew = DefaultMaxSkew
	}
	if o.MinUEs <= 0 {
		o.MinUEs = DefaultMinUEs
	}
	if o.MaxObjects <= 0 {
		o.MaxObjects = DefaultMaxObjects
	}
	if o.PLMN != "" && !plmnPattern.MatchString(o.PLMN) {
		return nil, fmt.Errorf("ranpm: PLMN %q (want 5 or 6 digits)", o.PLMN)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if v := o.MacVolume; v != nil {
		c := *v
		if c.ReportPeriod <= 0 || c.ReportPeriod%time.Millisecond != 0 {
			return nil, fmt.Errorf("ranpm: MAC volume report period %s is not a positive whole number of ms", c.ReportPeriod)
		}
		if c.MaxReportGap <= 0 {
			return nil, fmt.Errorf("ranpm: the MAC volume needs a max report gap calibrated on the radio in use " +
				"(wall-clock cadence; a simulated radio reports slower than its period)")
		}
		if c.MaxReportGap < c.ReportPeriod {
			return nil, fmt.Errorf("ranpm: MAC volume max report gap %s is below the report period %s", c.MaxReportGap, c.ReportPeriod)
		}
		if o.Grace < c.MaxReportGap {
			return nil, fmt.Errorf("ranpm: grace %s is below the MAC volume max report gap %s: a minute could not be closed "+
				"by its next report before it is finalised", o.Grace, c.MaxReportGap)
		}
		o.MacVolume = &c
	}
	return &Aggregator{
		o: o, open: map[string]*bucket{}, base: map[string]float64{},
		objects: map[string]struct{}{}, stats: Stats{Messages: map[Kind]int64{}}, gen: 1, seenGen: map[string]int{},
		lastSched: map[string]time.Time{}, lastBucket: map[string]*bucket{},
	}, nil
}

// Options returns the effective options.
func (a *Aggregator) Options() AggregatorOptions { return a.o }

// ResetBaselines forgets the last values of the cumulative counters; call it when the connection
// to the gNB is (re)established, since the gNB may have restarted. The first report after it
// only sets the baselines.
func (a *Aggregator) ResetBaselines() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.base = map[string]float64{}
	a.lastSched, a.lastBucket = map[string]time.Time{}, map[string]*bucket{}
	a.gen++
}

// EndSession marks the open buckets as ending with the session: the gNB's last report before a
// cell deactivation is shorter than the period, so the MAC volume of those minutes is withheld.
// Call it when the connection to the gNB ends.
func (a *Aggregator) EndSession() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, b := range a.open {
		b.sessionEnded = true
	}
	a.lastSched, a.lastBucket = map[string]time.Time{}, map[string]*bucket{}
}

// Ingest decodes and adds one raw message received at recv.
func (a *Aggregator) Ingest(data []byte, recv time.Time) (Kind, error) {
	m, err := Decode(data)
	if err != nil {
		a.mu.Lock()
		a.stats.Invalid++
		a.mu.Unlock()
		return m.Kind, err
	}
	a.Add(m, recv)
	return m.Kind, nil
}

// Add adds one decoded message received at recv.
func (a *Aggregator) Add(m Message, recv time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stats.Messages[m.Kind]++
	if !m.Kind.Used() {
		return
	}
	at := recv
	if !m.Timestamp.IsZero() {
		if d := m.Timestamp.Sub(recv); d <= a.o.MaxSkew && d >= -a.o.MaxSkew {
			at = m.Timestamp
		} else {
			a.stats.SkewedClock++
		}
	}
	start := at.UTC().Truncate(a.o.Interval)
	switch m.Kind {
	case KindScheduler:
		for _, c := range m.Scheduler {
			pci := c.PCI
			id := CellID{Scope: ScopeCell, PCI: &pci, PLMN: a.o.PLMN}
			if b := a.bucketFor(id, start); b != nil {
				addSchedCell(b, c, a.o.MinUEs)
				a.addVolume(b, id.Key(), c, at)
			}
		}
	case KindCUCP:
		if m.CUCP == nil {
			return
		}
		for _, d := range m.CUCP.DUs {
			id := d.GnbDuID
			if b := a.bucketFor(CellID{Scope: ScopeDU, GnbDuID: &id, PLMN: a.o.PLMN}, start); b != nil {
				a.addDU(b, d)
			}
		}
		if b := a.bucketFor(CellID{Scope: ScopeCUCP, PLMN: a.o.PLMN}, start); b != nil {
			a.addCUCP(b, m.CUCP)
		}
	}
}

// bucketFor returns the open bucket of an object, nil when the bucket is already finished or
// the object limit is reached.
func (a *Aggregator) bucketFor(id CellID, start time.Time) *bucket {
	key := id.Key()
	if _, ok := a.objects[key]; !ok {
		if len(a.objects) >= a.o.MaxObjects {
			a.stats.ObjectsRejected++
			return nil
		}
		a.objects[key] = struct{}{}
	}
	// Every bucket starting at or before the watermark is finished, for all objects alike, so a
	// reader that saw a minute has seen every object of it.
	if !a.watermark.IsZero() && !start.After(a.watermark) {
		a.stats.LateDropped++
		return nil
	}
	bk := key + "@" + strconv.FormatInt(start.UnixMilli(), 10)
	b := a.open[bk]
	if b == nil {
		b = newBucket(id, start)
		a.open[bk] = b
	}
	if a.seenGen[key] != a.gen {
		b.partial = true
		a.seenGen[key] = a.gen
	}
	b.reports++
	return b
}

func meanOf(xs []float64) (float64, bool) {
	if len(xs) == 0 {
		return 0, false
	}
	s := 0.0
	for _, x := range xs {
		if !finite(x) {
			return 0, false
		}
		s += x
	}
	return s / float64(len(xs)), true
}

func addSchedCell(b *bucket, c SchedCell, k int) {
	if v, ok := meanOf(c.PdschPrbsPerTddSlot); ok {
		b.mean("RRU.PrbUsedDl").add(v)
	}
	if v, ok := meanOf(c.PuschPrbsPerTddSlot); ok {
		b.mean("RRU.PrbUsedUl").add(v)
	}
	b.sum("VS.OCUDU.Msg3Ok").add(c.Msg3Ok)
	b.sum("VS.OCUDU.Msg3Nok").add(c.Msg3Nok)
	b.sum("VS.OCUDU.ErrorIndications").add(c.ErrorIndications)
	b.sum("VS.OCUDU.FailedPdcchAllocs").add(c.FailedPdcchAllocs)
	b.sum("VS.OCUDU.FailedUciAllocs").add(c.FailedUciAllocs)
	b.sum("VS.OCUDU.LateDlHarqs").add(c.LateDlHarqs)
	b.sum("VS.OCUDU.LateUlHarqs").add(c.LateUlHarqs)
	b.mean("VS.OCUDU.SchedLatencyMeanUs").add(c.AverageLatencyUs)
	b.max("VS.OCUDU.SchedLatencyMaxUs").add(c.MaxLatencyUs)
	b.mean("VS.OCUDU.PucchRbUsageMean").add(c.PucchRbUsageAvg)
	b.mean("VS.OCUDU.UeCountMean").add(float64(len(c.UEs)))
	if len(c.UEs) > b.maxUEs {
		b.maxUEs = len(c.UEs)
	}

	// Per-UE samples: folded into cell values here, never kept. The minimum-UE guard applies per
	// report: a per-UE-derived measurement takes this report's samples only when at least k UE
	// entries of this one report contribute to it (a qualifying report). Reports with fewer UEs
	// add nothing to it, so a stored value never mixes in a report that describes fewer than k
	// UEs. Non-qualifying reports are only counted, to list the measurement as suppressed.
	type acc struct {
		sum, num, den float64
		n             int
		kind          byte // 'm' mean, 's' sum, 'r' ratio
		missing       bool // a listed UE lacked the value of a sum: the report cannot count
	}
	local := map[string]*acc{}
	get := func(name string, kind byte) *acc {
		x := local[name]
		if x == nil {
			x = &acc{kind: kind}
			local[name] = x
		}
		return x
	}
	addMean := func(name string, v float64) {
		if finite(v) {
			x := get(name, 'm')
			x.sum += v
			x.n++
		}
	}
	addSum := func(name string, v float64) {
		x := get(name, 's')
		if !finite(v) {
			x.missing = true
			return
		}
		x.sum += v
		x.n++
	}
	addRatio := func(name string, num, den float64) {
		if den > 0 && finite(num) && finite(den) {
			x := get(name, 'r')
			x.num += num
			x.den += den
			x.n++
		}
	}
	// The per-UE sums exist for every report, so a report listing fewer than k UEs (none
	// included) counts as non-qualifying and the minute's sum is withheld (see finish).
	for _, name := range perUESums {
		get(name, 's')
	}
	for _, u := range c.UEs {
		if u.DlBrateBps > 0 {
			addMean(MeasUeMacRateDl, u.DlBrateBps/1e3)
		}
		if u.UlBrateBps > 0 {
			addMean(MeasUeMacRateUl, u.UlBrateBps/1e3)
		}
		addSum("TB.TotNbrDl.sum", u.DlNofOk+u.DlNofNok)
		addSum("TB.ErrTotNbrDl.sum", u.DlNofNok)
		addSum("TB.TotNbrUl.sum", u.UlNofOk+u.UlNofNok)
		addSum("TB.ErrTotNbrUl.sum", u.UlNofNok)
		if u.CQI != nil {
			addMean("VS.OCUDU.CqiMean", *u.CQI)
		}
		if u.PuschSnrDb != nil {
			addMean("VS.OCUDU.PuschSnrMeanDb", *u.PuschSnrDb)
		}
		if u.PuschRsrpDb != nil {
			addMean("VS.OCUDU.PuschRsrpMeanDb", *u.PuschRsrpDb)
		}
		if u.DlNofOk+u.DlNofNok > 0 {
			addMean("VS.OCUDU.DlMcsMean", u.DlMcs)
		}
		if u.UlNofOk+u.UlNofNok > 0 {
			addMean("VS.OCUDU.UlMcsMean", u.UlMcs)
		}
		addRatio("VS.OCUDU.DlHarqNackRatio", u.DlNofNok, u.DlNofOk+u.DlNofNok)
		addRatio("VS.OCUDU.UlCrcKoRatio", u.UlNofNok, u.UlNofOk+u.UlNofNok)
	}
	if b.guarded == nil {
		b.guarded = map[string]*guardCount{}
	}
	for name, x := range local {
		g := b.guarded[name]
		if g == nil {
			g = &guardCount{sum: x.kind == 's'}
			b.guarded[name] = g
		}
		if x.n < k || x.missing {
			g.rejected++
			if len(c.UEs) == 0 {
				g.rejectedEmpty++
			}
			if x.missing {
				g.rejectedMissing++
			}
			continue
		}
		g.qualifying++
		if x.n > g.maxUEs {
			g.maxUEs = x.n
		}
		switch x.kind {
		case 'm':
			m := b.mean(name)
			m.sum += x.sum
			m.n += x.n
		case 's':
			b.sum(name).add(x.sum)
		case 'r':
			r := b.ratio(name)
			r.num += x.num
			r.den += x.den
		}
	}
}

// perUESums are the per-UE-derived measurements that are per-cell sums.
var perUESums = []string{"TB.TotNbrDl.sum", "TB.ErrTotNbrDl.sum", "TB.TotNbrUl.sum", "TB.ErrTotNbrUl.sum"}

// addVolume adds one scheduler report of a cell to the experimental DL MAC volume: the sum over
// every listed UE (zero-traffic entries included) of dl_brate x the report period, only from a
// report listing at least k UEs; a report with fewer makes the minute invalid (finish).
func (a *Aggregator) addVolume(b *bucket, key string, c SchedCell, at time.Time) {
	v := a.o.MacVolume
	if v == nil {
		return
	}
	b.volReports++
	k := a.o.MinUEs
	if len(c.UEs) < k {
		b.volShort++
	} else {
		vol, contributors, invalid := 0.0, 0, false
		for _, u := range c.UEs {
			if !finite(u.DlBrateBps) || u.DlBrateBps < 0 {
				invalid = true
				continue
			}
			if u.DlBrateBps > 0 {
				contributors++
			}
			vol += u.DlBrateBps * v.ReportPeriod.Seconds() / 1e3
		}
		switch {
		case invalid:
			b.volInvalid = true
		case vol > 0 && contributors < k:
			// Five listed UEs are not five contributors: a non-zero total needs k UEs with traffic.
			b.volFewContrib++
		default:
			b.vol += vol // a total of 0 over >= k listed UEs is a real zero
		}
	}
	prev, ok := a.lastSched[key]
	switch {
	case !ok:
		b.volNoPrev = true
	case at.Before(prev):
		b.volOutOfOrder = true
	default:
		g := at.Sub(prev)
		b.volGaps = append(b.volGaps, g)
		if g > b.volMaxGap {
			b.volMaxGap = g
		}
		// Closure: the first report of a later minute closes the previous report's minute. The
		// report stream is in order (one WebSocket, timestamps rising), so no report of that
		// minute can arrive after this one.
		if pb := a.lastBucket[key]; pb != nil && pb != b && !pb.volClosed {
			pb.volClosed, pb.volCloseGap = true, g
		}
	}
	a.lastSched[key], a.lastBucket[key] = at, b
}

// volume returns the experimental output of a finished cell bucket.
func (a *Aggregator) volume(b *bucket) *Experimental {
	v := a.o.MacVolume
	e := &Experimental{
		SchedReports: b.volReports, ShortReports: b.volShort, FewContributorReports: b.volFewContrib,
		MaxReportGapMs: b.volMaxGap.Milliseconds(),
	}
	for _, g := range b.volGaps {
		e.ReportGapsMs = append(e.ReportGapsMs, g.Milliseconds())
	}
	if b.volClosed {
		c := b.volCloseGap.Milliseconds()
		e.CloseGapMs = &c
	}
	k := a.o.MinUEs
	switch {
	case b.partial:
		e.Withheld = "first minute of the cell in this session: reports before the connection are missing"
	case b.sessionEnded:
		e.Withheld = "the session with the gNB ended in this minute: its last report may be shorter than the period"
	case b.volReports == 0:
		e.Withheld = "no scheduler report"
	case b.volShort > 0:
		e.Withheld = fmt.Sprintf("fewer than k=%d listed UEs in %d of %d scheduler reports", k, b.volShort, b.volReports)
	case b.volFewContrib > 0:
		e.Withheld = fmt.Sprintf("a non-zero total from fewer than k=%d UEs with DL traffic in %d of %d scheduler reports",
			k, b.volFewContrib, b.volReports)
	case b.volInvalid:
		e.Withheld = "a listed UE has a missing or non-finite dl_brate"
	case b.volOutOfOrder:
		e.Withheld = "a report older than its predecessor: the stream is not in order"
	case b.volNoPrev:
		e.Withheld = "no earlier report in this session: the start of the minute is not covered"
	case b.volMaxGap > v.MaxReportGap:
		e.Withheld = fmt.Sprintf("report gap %s exceeds %s: a scheduler report may be missing", b.volMaxGap, v.MaxReportGap)
	case !b.volClosed:
		e.Withheld = "not closed: no later report arrived before the minute was finalised (grace)"
	case b.volCloseGap > v.MaxReportGap:
		e.Withheld = fmt.Sprintf("gap %s to the next minute's first report exceeds %s: a report may be missing", b.volCloseGap, v.MaxReportGap)
	default:
		vol := b.vol
		e.MacVolDlKbit = &vol
	}
	return e
}

func (a *Aggregator) addGauge(b *bucket, name string, v *float64, takeMax bool) {
	if v == nil {
		return
	}
	if takeMax {
		b.max(name).add(*v)
	} else {
		b.mean(name).add(*v)
	}
}

// addDelta adds the increase of a cumulative counter since the previous report.
func (a *Aggregator) addDelta(b *bucket, name string, v *float64) {
	if v == nil || !finite(*v) || *v < 0 {
		return
	}
	key := b.id.Key() + "/" + name
	prev, ok := a.base[key]
	a.base[key] = *v
	if !ok {
		return // the first report only sets the baseline
	}
	d := *v - prev
	if d < 0 {
		d = *v // the gNB restarted: the counter started again from zero
	}
	b.sum(name).add(d)
}

func (a *Aggregator) addDU(b *bucket, d DUReport) {
	a.addGauge(b, "RRC.ConnMean", d.ConnMean, false)
	a.addGauge(b, "RRC.ConnMax", d.ConnMax, true)
	a.addGauge(b, "RRC.InactiveConnMean", d.InactiveMean, false)
	a.addGauge(b, "RRC.InactiveConnMax", d.InactiveMax, true)
	a.addDelta(b, "RRC.ConnEstabAtt.sum", d.EstabAtt)
	a.addDelta(b, "RRC.ConnEstabSucc.sum", d.EstabSucc)
	a.addDelta(b, "RRC.ReEstabAtt", d.ReEstabAtt)
	a.addDelta(b, "RRC.ReEstabSuccWithUeContext", d.ReEstabSuccWithCtx)
	a.addDelta(b, "RRC.ReEstabSuccWithoutUeContext", d.ReEstabSuccWithoutCtx)
	a.addDelta(b, "RRC.ResumeAtt.sum", d.ResumeAtt)
	a.addDelta(b, "RRC.ResumeSucc.sum", d.ResumeSucc)
	a.addDelta(b, "RRC.ResumeSuccByFallback.sum", d.ResumeSuccFallback)
	a.addDelta(b, "RRC.ResumeFollowedbyNetworkRelease", d.ResumeNetworkRelease)
	a.addDelta(b, "RRC.ResumeFallbackToSetupAtt.sum", d.ResumeFallbackToSetup)
}

func (a *Aggregator) addCUCP(b *bucket, r *CUCPReport) {
	a.addDelta(b, "MM.HoPrepInterReq", r.HoPrepReq)
	a.addDelta(b, "MM.HoPrepInterSucc", r.HoPrepSucc)
	a.addDelta(b, "MM.HoExeIntraReq", r.HoExeReq)
	a.addDelta(b, "MM.HoExeIntraSucc", r.HoExeSucc)
	a.addDelta(b, "PAG.ReceivedNbrCnInitiated", r.PagingCN)
}

var measuredObjects = map[string]string{
	ScopeCell: "NRCellDU",
	ScopeDU:   "GNBDUFunction (OCUDU CU-CP per-DU aggregate of its cells)",
	ScopeCUCP: "GNBCUCPFunction (OCUDU CU-CP total)",
}

// finish turns a bucket into a record: only table measurements, per-UE values behind the guard.
func (a *Aggregator) finish(b *bucket) Record {
	r := Record{
		CellID: b.id, MeasuredObject: measuredObjects[b.id.Scope], Start: b.start,
		Interval: int(a.o.Interval / time.Second), Measurements: map[string]float64{}, Reports: b.reports, Partial: b.partial,
	}
	if b.id.Scope == ScopeCell {
		n := b.maxUEs
		r.UEsSampled = &n
	}
	for _, m := range Measurements {
		if m.Scope != b.id.Scope {
			continue
		}
		var v float64
		ok := false
		if x := b.means[m.Name]; x != nil {
			v, ok = x.value()
		} else if x := b.sums[m.Name]; x != nil {
			v, ok = x.v, x.seen && !b.partial
		} else if x := b.maxes[m.Name]; x != nil {
			v, ok = x.v, x.seen
		} else if x := b.ratios[m.Name]; x != nil && x.den > 0 {
			v, ok = x.num/x.den, true
		}
		if m.PerUE {
			g := b.guarded[m.Name]
			switch {
			case g == nil:
				continue
			case g.qualifying == 0:
				// A minute without any UE entry has no per-UE value to withhold: not listed.
				if g.rejected > g.rejectedEmpty {
					if g.sum {
						a.suppress(&r, m.Name, sumReason(a.o.MinUEs, g))
					} else {
						a.suppress(&r, m.Name, fmt.Sprintf("fewer than k=%d contributing UEs in each of the %d reports",
							a.o.MinUEs, g.rejected))
					}
				}
				continue
			case g.sum && g.rejected > 0:
				// A per-cell sum over only the qualifying reports would undercount the minute.
				a.suppress(&r, m.Name, sumReason(a.o.MinUEs, g))
				continue
			}
		}
		if ok && finite(v) {
			r.Measurements[m.Name] = v
		}
	}
	sort.Strings(r.Suppressed)
	if a.o.MacVolume != nil && b.id.Scope == ScopeCell {
		r.Experimental = a.volume(b)
	}
	return r
}

// sumReason explains a withheld per-UE sum.
func sumReason(k int, g *guardCount) string {
	n := g.rejected + g.qualifying
	if g.rejectedMissing > 0 {
		return fmt.Sprintf("incomplete sum: a listed UE lacked the value in %d of %d reports (fewer than k=%d listed UEs in %d)",
			g.rejectedMissing, n, k, g.rejected-g.rejectedMissing)
	}
	return fmt.Sprintf("incomplete sum: fewer than k=%d listed UEs in %d of %d reports", k, g.rejected, n)
}

func (a *Aggregator) suppress(r *Record, name, reason string) {
	r.Suppressed = append(r.Suppressed, name)
	if r.SuppressedReasons == nil {
		r.SuppressedReasons = map[string]string{}
	}
	r.SuppressedReasons[name] = reason
	a.stats.Suppressed++
}

// Flush finishes every bucket that ended Grace or more before now and drops records older than
// the retention. It returns the number of records finished.
func (a *Aggregator) Flush(now time.Time) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	var done []*bucket
	for k, b := range a.open {
		if !now.Before(b.start.Add(a.o.Interval + a.o.Grace)) {
			done = append(done, b)
			delete(a.open, k)
		}
	}
	if w := now.Add(-a.o.Interval - a.o.Grace); w.After(a.watermark) {
		a.watermark = w
	}
	sort.Slice(done, func(i, j int) bool {
		if !done[i].start.Equal(done[j].start) {
			return done[i].start.Before(done[j].start)
		}
		return done[i].id.Key() < done[j].id.Key()
	})
	for _, b := range done {
		a.records = append(a.records, a.finish(b))
		a.stats.RecordsEmitted++
	}
	if len(done) > 0 {
		sort.SliceStable(a.records, func(i, j int) bool { return a.records[i].Start.Before(a.records[j].Start) })
	}
	cut := now.Add(-a.o.Retention)
	i := 0
	for i < len(a.records) && a.records[i].Start.Before(cut) {
		i++
	}
	if i > 0 {
		a.records = append([]Record(nil), a.records[i:]...)
	}
	// A bound on the records, whatever the clock does: the retention at the configured objects.
	if limit := a.maxRecords(); len(a.records) > limit {
		a.records = append([]Record(nil), a.records[len(a.records)-limit:]...)
	}
	return len(done)
}

func (a *Aggregator) maxRecords() int {
	per := int(a.o.Retention/a.o.Interval) + 1
	return per * a.o.MaxObjects
}

// Records returns copies of the finished records whose start is at or after since (all when
// since is zero), oldest first.
func (a *Aggregator) Records(since time.Time) []Record {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := []Record{}
	for _, r := range a.records {
		if !since.IsZero() && r.Start.Before(since) {
			continue
		}
		c := r
		c.Measurements = make(map[string]float64, len(r.Measurements))
		for k, v := range r.Measurements {
			c.Measurements[k] = v
		}
		c.Suppressed = append([]string(nil), r.Suppressed...)
		if r.SuppressedReasons != nil {
			c.SuppressedReasons = make(map[string]string, len(r.SuppressedReasons))
			for k, v := range r.SuppressedReasons {
				c.SuppressedReasons[k] = v
			}
		}
		if r.Experimental != nil {
			e := *r.Experimental
			if e.MacVolDlKbit != nil {
				v := *e.MacVolDlKbit
				e.MacVolDlKbit = &v
			}
			if e.CloseGapMs != nil {
				v := *e.CloseGapMs
				e.CloseGapMs = &v
			}
			e.ReportGapsMs = append([]int64(nil), e.ReportGapsMs...)
			c.Experimental = &e
		}
		if r.UEsSampled != nil {
			n := *r.UEsSampled
			c.UEsSampled = &n
		}
		out = append(out, c)
	}
	return out
}

// Snapshot returns a copy of the counters.
func (a *Aggregator) Snapshot() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.stats
	s.Messages = make(map[Kind]int64, len(a.stats.Messages))
	for k, v := range a.stats.Messages {
		s.Messages[k] = v
	}
	return s
}

// OpenBuckets returns the number of buckets still accumulating.
func (a *Aggregator) OpenBuckets() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.open)
}
