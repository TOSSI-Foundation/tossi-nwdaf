// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ueprivate

// Frequency is the per-window state of the limited TOO_FREQUENT_SERVICE_ACCESS interpretation
// (successful PDU session establishments): per DNN one active Periodic Time T, fixed by the
// subscriptions that use it; per UE and window one last establishment time and one flag. It is not
// complete application-service access detection.
//
// Rules, in addition to those of Windows:
//   - Windows are fixed, non-overlapping and aligned to the Unix epoch. An establishment belongs to
//     the window of its own timestamp (the SMF's timeStamp), not to that of its arrival. A window
//     accepts establishments until Grace after its end and closes then.
//   - Per UE (pseudonym HMAC(k_w, DNN, SUPI)) and window only: the DNN, the latest establishment
//     time seen and one flag. The flag is set when two establishments of the UE in the window are
//     closer than T x (1 - Tolerance). Equal timestamps are one establishment (a duplicate). An
//     out-of-order establishment is compared with the latest one only: a missed pair can only
//     lower the count (under-detection), never add an affected UE.
//   - The test needs T ≤ the window length (observation sufficiency): Activate refuses a longer T.
//     Pairs that straddle a window boundary are never compared (no cross-window correlation).
//   - A DNN is evaluated in a window only if its T was active when the window opened; a T that
//     changes is refused while another is active (ErrPeriodConflict); a T released mid-window
//     drops that DNN from the open windows.
//   - Completeness is fail-closed: a closed window is released only if (1) it began after the
//     process started, (2) it did not hit the UE bound, (3) the SMF collection was reported
//     complete (CollectionState: every SMF subscription in scope ACTIVE) continuously from the
//     window's start to the end of its grace, (4) its establishments were reconciled with the SMF's
//     own counter (Reconcile) and that reconciliation is trusted, (5) nothing marked it
//     incomplete (MarkIncomplete: an SMF instance change or restart, a known collection gap), and
//     (6) no establishment for it arrived late or with a future timestamp. No report means
//     incomplete.
//   - Reconciliation is necessary, not sufficient: equal totals do not prove complete delivery
//     (a loss and a duplicate cancel). It is not trusted until the lifecycle transition that the
//     PDU_SES_EST event and the SMF counter each represent is shown to be the same: until then a
//     matching window is withheld as reasonUnverified. Only the package's tests and the
//     disposable validation build (build tag tfsa_vm_trust, VMTrustBuild) set
//     trustReconciliation.
//   - Release applies k on both sides (affected ≥ K and not affected ≥ K) per window, whole
//     windows only, and only for the T asked for: different T values never share counts.
//
// Nothing is logged, persisted or returned per UE. Only the counts of closed windows outlive them.

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Reasons a window is withheld (FrequencyCounts.Reasons; MarkIncomplete takes the marking ones).
const (
	reasonIncompleteWindow      = "started-before-process-or-saturated"
	reasonSMFRestart            = "smf-restart"
	reasonCollectionGap         = "collection-gap"
	reasonLate                  = "late-event"
	reasonFuture                = "future-timestamp"
	reasonIdentityMissing       = "event-identity-missing"
	reasonFingerprintFull       = "fingerprint-capacity"
	reasonCollection            = "collection-not-continuous"
	reasonUnverified            = "reconciliation-unverified"
	reasonFewerReceived         = "reconciliation-fewer-received"
	reasonMoreReceived          = "reconciliation-more-received"
	reasonReconciliationMissing = "reconciliation-missing"
	reasonPeriodReleased        = "periodic-time-released"
	// Experiments (off by default): per-SMF reconciliation, the producer set, a bound on
	// how far an event's timestamp may lie behind its arrival.
	reasonSMFMismatch = "reconciliation-smf-mismatch"
	reasonProducerSet = "reconciliation-producer-set"
	reasonPastSkew    = "past-timestamp"
)

// reconciliation is the result of Reconcile for one window and DNN.
type reconciliation int

const (
	recMatch         reconciliation = iota + 1
	recFewerReceived                // the SMF counted more: notifications missing
	recMoreReceived                 // more received than counted: duplicates or a re-report
)

type transition struct {
	at time.Time
	up bool
}

// ErrPeriodConflict: another Periodic Time is active for the DNN (option A: one at a time).
var ErrPeriodConflict = errors.New("ueprivate: another periodic time is active for this DNN")

// ErrPeriod: the Periodic Time is not a positive duration within the window length.
var ErrPeriod = errors.New("ueprivate: the periodic time must be positive and at most the window length")

// Establishment is one PDU_SES_EST event as received: the identity fields of the notification
// (TS 29.508 NsmfEventExposureNotification: notifId, eventNotifs[].supi, .dnn, .pduSeId, .timeStamp)
// and the SMF it came from. SUPI and the other fields are used for the window's HMACs only and are
// not kept.
type Establishment struct {
	Subscription string // the NWDAF's subscription at the SMF (the notification correlation ID)
	Producer     string // the SMF's NF instance ID
	SUPI, DNN    string
	PDUSessionID *int
	At           time.Time // the SMF's timeStamp
}

// FrequencyOptions configure Frequency.
type FrequencyOptions struct {
	Window time.Duration // grid step; default 15 min
	Grace  time.Duration // late acceptance after a window's end; default 2 min, < Window
	MaxUEs int           // UE records per window, all DNNs; default 100000
	Keep   int           // closed windows kept (counts only); default 96
	// MaxFingerprints bounds the duplicate fingerprints of one window (default 200000); a window
	// that would need more is incomplete.
	MaxFingerprints int
	Tolerance       float64       // the flag is set below T x (1 - Tolerance); 0 ≤ Tolerance < 1
	FutureSkew      time.Duration // timestamps later than now + FutureSkew are refused; default 5 s
	// PastSkew (experiment, 0 = off): an event whose timestamp is more than PastSkew before its
	// arrival marks its window incomplete (it bounds a backward SMF clock, at the price of
	// withholding windows with slow deliveries).
	PastSkew time.Duration
	Now      func() time.Time

	// trustReconciliation lets a matching reconciliation release a window. Unexported: only this
	// package's tests set it, and NewFrequency from the build tag (vmTrustBuild).
	trustReconciliation bool
}

type ftrack struct {
	dnn  string
	last time.Time
	flag bool
}

type fwindow struct {
	start     time.Time
	key       []byte
	ues       map[Pseudonym]*ftrack
	periods   map[string]time.Duration                  // the DNNs evaluated, with their T (fixed at open)
	events    map[string]int                            // establishments accepted, per DNN (aggregate)
	fpKey     []byte                                    // the window's fingerprint key (separate from key)
	fps       map[string]map[[sha256.Size]byte]struct{} // per DNN: dropped with the DNN's T
	nfps      int                                       // fingerprints held, all DNNs (MaxFingerprints)
	complete  bool                                      // began after the process started
	saturated bool
	dropped   map[string]time.Duration // DNNs whose T was released while the window was open
	// byProducer counts the establishments per DNN and SMF (experiment: per-SMF reconciliation);
	// producers are the SMFs reported subscribed during the window (SMFProducers).
	byProducer map[string]map[string]int
	producers  map[string]bool
	marked     map[string]bool // reasons it is incomplete (MarkIncomplete, late, future)
}

type fcount struct {
	period             time.Duration
	observed, affected int
	events             int
	dropped            bool // the T was released while the window was open: its data are discarded
	byProducer         map[string]int
}

type fclosed struct {
	start, end time.Time
	complete   bool
	collection bool // collection complete continuously over [start, end + grace]
	marked     map[string]bool
	perDNN     map[string]fcount
	reconciled map[string]reconciliation
	producers  map[string]bool
	smfWhy     map[string]string // per DNN: why the per-SMF reconciliation failed (experiment)
}

type activation struct {
	period time.Duration
	refs   int
}

// Frequency holds the open windows and the counts of the closed ones. Safe for concurrent use.
type Frequency struct {
	mu      sync.Mutex
	o       FrequencyOptions
	started time.Time
	active  map[string]*activation
	open    []*fwindow // ascending start; at most two (the current one and one in its grace)
	closed  []fclosed
	trans   []transition // SMF collection state changes, ascending; the first is the baseline
	stats   FrequencyStats
}

// FrequencyStats are aggregate counters for monitoring (never per UE).
type FrequencyStats struct {
	Late, Future, Saturated, Duplicates, IdentityMissing, FingerprintFull int
}

// FrequencyCounts are the released figures of one DNN and T.
type FrequencyCounts struct {
	Counts
	Withheld int            // closed windows with data that failed a completeness condition
	Reasons  map[string]int // why, per condition (aggregate)
}

// NewFrequency returns the state; the window the process starts in is incomplete.
func NewFrequency(o FrequencyOptions) *Frequency {
	if o.Window <= 0 {
		o.Window = 15 * time.Minute
	}
	if o.Grace <= 0 || o.Grace >= o.Window {
		o.Grace = min(2*time.Minute, o.Window/2)
	}
	if o.MaxUEs <= 0 {
		o.MaxUEs = 100_000
	}
	if o.Keep <= 0 {
		o.Keep = 96
	}
	if o.MaxFingerprints <= 0 {
		o.MaxFingerprints = 200_000
	}
	if o.Tolerance < 0 || o.Tolerance >= 1 {
		o.Tolerance = 0
	}
	if o.FutureSkew <= 0 {
		o.FutureSkew = 5 * time.Second
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	o.trustReconciliation = vmTrustBuild
	return &Frequency{o: o, started: o.Now(), active: map[string]*activation{}}
}

// VMTrustWarning is logged at start, and with every released window, by the experiment build.
const VMTrustWarning = "UNTRUSTED EXPERIMENTAL OUTPUT: this NWDAF is the tfsa_vm_trust build for the " +
	"disposable validation build only; TOO_FREQUENT_SERVICE_ACCESS releases windows on matching counts, " +
	"which do not prove complete event delivery. Not valid analytics; never deploy it."

// VMTrustBuild reports whether this binary is the disposable validation build (build tag
// tfsa_vm_trust) in which a matching reconciliation releases windows.
func VMTrustBuild() bool { return vmTrustBuild }

// Step is the window length.
func (f *Frequency) Step() time.Duration { return f.o.Window }

// Activate makes T the Periodic Time of dnn from the next window on, for one more user (a
// subscription). Users of the same T share it. It returns a release function (idempotent).
func (f *Frequency) Activate(dnn string, period time.Duration) (func(), error) {
	if dnn == "" || period <= 0 || period > f.o.Window {
		return nil, ErrPeriod
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	a := f.active[dnn]
	switch {
	case a == nil:
		f.active[dnn] = &activation{period: period, refs: 1}
	case a.period != period:
		return nil, ErrPeriodConflict
	default:
		a.refs++
	}
	var once sync.Once
	return func() { once.Do(func() { f.release(dnn) }) }, nil
}

// Active returns the Periodic Time active for dnn and how many users hold it (0 when none). It
// changes nothing (the subscription manager's dry run before an update).
func (f *Frequency) Active(dnn string) (time.Duration, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a := f.active[dnn]; a != nil {
		return a.period, a.refs
	}
	return 0, 0
}

func (f *Frequency) release(dnn string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a := f.active[dnn]
	if a == nil {
		return
	}
	if a.refs--; a.refs > 0 {
		return
	}
	delete(f.active, dnn)
	for _, w := range f.open { // T no longer active for the whole window: the DNN is dropped
		if p, ok := w.periods[dnn]; ok {
			w.dropped[dnn] = p // reported as withheld, never silently missing
		}
		delete(w.periods, dnn)
		delete(w.events, dnn)
		w.nfps -= len(w.fps[dnn]) // its fingerprints go with it, at once
		delete(w.fps, dnn)
		for p, t := range w.ues {
			if t.dnn == dnn {
				delete(w.ues, p)
			}
		}
	}
}

func (f *Frequency) align(t time.Time) time.Time { return t.Truncate(f.o.Window) }

func (f *Frequency) openWindow(start time.Time) *fwindow {
	key, fpKey := make([]byte, 32), make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic(errors.New("ueprivate: no random key"))
	}
	if _, err := rand.Read(fpKey); err != nil {
		panic(errors.New("ueprivate: no random key"))
	}
	periods := map[string]time.Duration{}
	for dnn, a := range f.active {
		periods[dnn] = a.period
	}
	return &fwindow{
		start: start, key: key, fpKey: fpKey, fps: map[string]map[[sha256.Size]byte]struct{}{},
		ues: map[Pseudonym]*ftrack{}, periods: periods, events: map[string]int{},
		complete: !start.Before(f.started), marked: map[string]bool{}, dropped: map[string]time.Duration{},
		byProducer: map[string]map[string]int{}, producers: map[string]bool{},
	}
}

// Tick closes the windows whose grace has passed, so their keys, fingerprints and per-UE records
// go when the window ends even when no event or query arrives (the runtime calls it periodically).
func (f *Frequency) Tick() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
}

// advance closes the open windows whose grace has passed and opens the window now is in. f.mu held.
func (f *Frequency) advance(now time.Time) {
	keep := f.open[:0]
	for _, w := range f.open {
		if now.Before(w.start.Add(f.o.Window + f.o.Grace)) {
			keep = append(keep, w)
			continue
		}
		f.close(w)
	}
	f.open = keep
	cur := f.align(now)
	if n := len(f.open); n == 0 || f.open[n-1].start.Before(cur) {
		f.open = append(f.open, f.openWindow(cur))
	}
}

func (f *Frequency) close(w *fwindow) {
	c := fclosed{
		start: w.start, end: w.start.Add(f.o.Window), complete: w.complete && !w.saturated,
		collection: f.collectionUp(w.start, w.start.Add(f.o.Window+f.o.Grace)),
		marked:     w.marked, perDNN: map[string]fcount{}, reconciled: map[string]reconciliation{},
		producers: w.producers, smfWhy: map[string]string{},
	}
	for dnn, period := range w.periods {
		c.perDNN[dnn] = fcount{period: period, events: w.events[dnn], byProducer: w.byProducer[dnn]}
	}
	for dnn, period := range w.dropped {
		if _, again := c.perDNN[dnn]; !again {
			c.perDNN[dnn] = fcount{period: period, dropped: true}
		}
	}
	for _, t := range w.ues {
		fc, ok := c.perDNN[t.dnn]
		if !ok {
			continue
		}
		fc.observed++
		if t.flag {
			fc.affected++
		}
		c.perDNN[t.dnn] = fc
	}
	clear(w.key) // the keys go with the window, and every per-UE record and fingerprint with them
	clear(w.fpKey)
	w.ues, w.fps, w.nfps = nil, nil, 0
	f.closed = append(f.closed, c)
	if len(f.closed) > f.o.Keep {
		f.closed = f.closed[len(f.closed)-f.o.Keep:]
	}
	f.pruneTransitions()
}

// collectionUp: the collection was reported complete at from and stayed so until to. f.mu held.
func (f *Frequency) collectionUp(from, to time.Time) bool {
	up := false
	for _, t := range f.trans {
		switch {
		case !t.at.After(from):
			up = t.up // the state at from
		case t.at.Before(to):
			if !t.up {
				return false // a change to incomplete inside the interval
			}
		}
	}
	return up
}

// pruneTransitions drops the changes no open window can need, keeping the last one before them as
// the baseline. f.mu held.
func (f *Frequency) pruneTransitions() {
	if len(f.open) == 0 {
		return
	}
	cut := f.open[0].start
	i := 0
	for i+1 < len(f.trans) && !f.trans[i+1].at.After(cut) {
		i++
	}
	f.trans = f.trans[i:]
}

// CollectionState reports the state of SMF event collection at at: complete when at least one SMF
// is followed and every SMF subscription in scope is active. Repeated states are ignored.
func (f *Frequency) CollectionState(complete bool, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.trans)
	if n > 0 && f.trans[n-1].up == complete {
		return
	}
	if n > 0 && at.Before(f.trans[n-1].at) {
		at = f.trans[n-1].at // never out of order
	}
	f.trans = append(f.trans, transition{at: at, up: complete})
}

// fingerprint is the window-keyed HMAC-SHA-256 of an event's identity, the minimum that tells two
// establishments apart: event type, SMF, SUPI, DNN, PDU session ID and the timestamp with
// nanoseconds. The NWDAF's own subscription is not part of it: the same event delivered on two
// subscriptions to one SMF is one event. Fields are length-prefixed, so no two distinct field lists
// give the same input. The key is the window's (random, zeroed at close): fingerprints are
// ephemeral pseudonymous data, never comparable across windows or processes.
func fingerprint(key []byte, e Establishment) [sha256.Size]byte {
	m := hmac.New(sha256.New, key)
	for _, v := range []string{
		"PDU_SES_EST", e.Producer, e.SUPI, e.DNN,
		strconv.Itoa(*e.PDUSessionID), e.At.UTC().Format(time.RFC3339Nano),
	} {
		var n [4]byte
		binary.BigEndian.PutUint32(n[:], uint32(len(v)))
		m.Write(n[:])
		m.Write([]byte(v))
	}
	var out [sha256.Size]byte
	copy(out[:], m.Sum(nil))
	return out
}

func (f *Frequency) pseudonym(w *fwindow, dnn, supi string) Pseudonym {
	m := hmac.New(sha256.New, w.key)
	m.Write([]byte(dnn))
	m.Write([]byte{0})
	m.Write([]byte(supi))
	var p Pseudonym
	copy(p[:], m.Sum(nil))
	return p
}

// markAt marks the window containing t incomplete, open or closed. f.mu held.
func (f *Frequency) markAt(t time.Time, reason string) {
	start := f.align(t)
	for _, w := range f.open {
		if w.start.Equal(start) {
			w.marked[reason] = true
			return
		}
	}
	for i := range f.closed {
		if f.closed[i].start.Equal(start) {
			f.closed[i].marked[reason] = true
			return
		}
	}
}

// ObserveEstablishment records one successful PDU session establishment (a PDU_SES_EST event).
// The SUPI is used for the window's HMACs only and is not kept. An event without its full identity
// (subscription, SMF, SUPI, DNN, PDU session ID, timestamp) cannot be deduplicated: it marks its
// window incomplete. An exact duplicate (same fingerprint in the window) is dropped.
func (f *Frequency) ObserveEstablishment(e Establishment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.o.Now()
	f.advance(now)
	if e.Subscription == "" || e.Producer == "" || e.SUPI == "" || e.DNN == "" || e.PDUSessionID == nil || e.At.IsZero() {
		f.stats.IdentityMissing++
		at := e.At
		if at.IsZero() {
			at = now
		}
		f.markAt(at, reasonIdentityMissing)
		return
	}
	supi, dnn, at := e.SUPI, e.DNN, e.At
	if at.After(now.Add(f.o.FutureSkew)) {
		f.stats.Future++
		f.open[len(f.open)-1].marked[reasonFuture] = true
		return
	}
	var w *fwindow
	for _, o := range f.open {
		if !at.Before(o.start) && at.Before(o.start.Add(f.o.Window)) {
			w = o
		}
	}
	if w == nil {
		if at.Before(f.open[0].start) {
			f.stats.Late++
			f.markAt(at, reasonLate)
		}
		return // within the skew but in a window not open yet: nothing to evaluate
	}
	period, ok := w.periods[dnn]
	if !ok {
		return // no T active for this DNN over the whole window: nothing is kept
	}
	fp := fingerprint(w.fpKey, e)
	if _, dup := w.fps[dnn][fp]; dup {
		f.stats.Duplicates++
		return
	}
	if w.nfps >= f.o.MaxFingerprints {
		f.stats.FingerprintFull++
		w.marked[reasonFingerprintFull] = true // duplicates can no longer be told apart
		return
	}
	if w.fps[dnn] == nil {
		w.fps[dnn] = map[[sha256.Size]byte]struct{}{}
	}
	w.fps[dnn][fp] = struct{}{}
	w.nfps++
	if f.o.PastSkew > 0 && now.Sub(at) > f.o.PastSkew {
		w.marked[reasonPastSkew] = true // experiment: a backward SMF clock (or a slow delivery)
	}
	p := f.pseudonym(w, dnn, supi)
	t := w.ues[p]
	if t == nil {
		if len(w.ues) >= f.o.MaxUEs {
			w.saturated = true
			f.stats.Saturated++
			return
		}
		w.ues[p] = &ftrack{dnn: dnn, last: at}
		w.events[dnn]++
		w.countProducer(dnn, e.Producer)
		return
	}
	// Exact duplicates were dropped by the fingerprint above. Another event of this UE at the same
	// instant (another SMF or PDU session ID) is a distinct event: counted, with a gap of 0.
	w.events[dnn]++
	w.countProducer(dnn, e.Producer)
	gap := at.Sub(t.last)
	if gap < 0 {
		gap = -gap
	}
	if float64(gap) < float64(period)*(1-f.o.Tolerance) {
		t.flag = true
	}
	if at.After(t.last) {
		t.last = at
	}
}

func (w *fwindow) countProducer(dnn, producer string) {
	m := w.byProducer[dnn]
	if m == nil {
		m = map[string]int{}
		w.byProducer[dnn] = m
	}
	m[producer]++
}

// SMFProducers (experiment) records the SMF instances with an active NWDAF subscription at at; a
// window's producer set is the union over its lifetime.
func (f *Frequency) SMFProducers(ids []string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	for _, w := range f.open {
		if !at.Before(w.start) && at.Before(w.start.Add(f.o.Window)) {
			for _, id := range ids {
				w.producers[id] = true
			}
		}
	}
}

// ReconcileSMF (experiment) is Reconcile per SMF instance: smfAccepted is the SMF counter's count
// per instance. It matches only if the counter's instance set equals both the SMFs the events came
// from and the SMFs reported subscribed (SMFProducers), and every per-instance count is equal.
// A match is still count equality per SMF, not event-set equality.
func (f *Frequency) ReconcileSMF(dnn string, start time.Time, smfAccepted map[string]int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	for i := range f.closed {
		c := &f.closed[i]
		if !c.start.Equal(start) {
			continue
		}
		fc, ok := c.perDNN[dnn]
		if !ok {
			return false
		}
		total := 0
		for _, n := range smfAccepted {
			total += n
		}
		switch {
		case !sameSet(c.producers, smfAccepted):
			c.reconciled[dnn], c.smfWhy[dnn] = recFewerReceived, reasonProducerSet
		case fc.events != total:
			c.reconciled[dnn] = map[bool]reconciliation{true: recFewerReceived, false: recMoreReceived}[fc.events < total]
		default:
			c.reconciled[dnn] = recMatch
			for smf, n := range smfAccepted {
				if fc.byProducer[smf] != n {
					c.reconciled[dnn], c.smfWhy[dnn] = recFewerReceived, reasonSMFMismatch
				}
			}
			for smf := range fc.byProducer {
				if _, ok := smfAccepted[smf]; !ok {
					c.reconciled[dnn], c.smfWhy[dnn] = recMoreReceived, reasonSMFMismatch
				}
			}
		}
		return true
	}
	return false
}

func sameSet(a map[string]bool, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range b {
		if !a[k] {
			return false
		}
	}
	return true
}

// MarkIncomplete marks every window overlapping [from, to) incomplete (an SMF restart, a known
// collection gap). Such a window is never released.
func (f *Frequency) MarkIncomplete(from, to time.Time, reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	for _, w := range f.open {
		if w.start.Before(to) && w.start.Add(f.o.Window).After(from) {
			w.marked[reason] = true
		}
	}
	for i := range f.closed {
		c := &f.closed[i]
		if c.start.Before(to) && c.end.After(from) {
			c.marked[reason] = true
		}
	}
}

// Reconcile compares the establishments received for dnn in the closed window starting at start
// with smfAccepted, the SMF's own count of accepted establishments for that DNN and window. A
// difference withholds the window; a match withholds it too until the reconciliation is trusted.
// It reports whether the window was found.
func (f *Frequency) Reconcile(dnn string, start time.Time, smfAccepted int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	for i := range f.closed {
		c := &f.closed[i]
		if !c.start.Equal(start) {
			continue
		}
		fc, ok := c.perDNN[dnn]
		if !ok {
			return false
		}
		switch {
		case fc.events == smfAccepted:
			c.reconciled[dnn] = recMatch
		case fc.events < smfAccepted:
			c.reconciled[dnn] = recFewerReceived
		default:
			c.reconciled[dnn] = recMoreReceived
		}
		return true
	}
	return false
}

// Pending is a closed window and DNN that still needs Reconcile.
type Pending struct {
	DNN        string
	Start, End time.Time
}

// PendingReconciliation lists the closed windows (with their DNNs) that could be released but for
// the reconciliation: complete, collection continuous, not marked, and not yet reconciled.
func (f *Frequency) PendingReconciliation() []Pending {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	var out []Pending
	for _, c := range f.closed {
		if !c.complete || !c.collection || len(c.marked) > 0 {
			continue
		}
		for dnn, fc := range c.perDNN {
			if _, done := c.reconciled[dnn]; !done && !fc.dropped {
				out = append(out, Pending{DNN: dnn, Start: c.start, End: c.end})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Start.Equal(out[j].Start) {
			return out[i].Start.Before(out[j].Start)
		}
		return out[i].DNN < out[j].DNN
	})
	return out
}

// Grace is how long after its end a window accepts late establishments.
func (f *Frequency) Grace() time.Duration { return f.o.Grace }

// Establishments returns the establishments accepted for dnn in the closed window starting at
// start (for reconciliation with the SMF's counter), and whether that window is known.
func (f *Frequency) Establishments(dnn string, start time.Time) (int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	for _, c := range f.closed {
		if c.start.Equal(start) {
			fc, ok := c.perDNN[dnn]
			if fc.dropped { // the T was released while the window was open: no count is known
				return 0, false
			}
			return fc.events, ok
		}
	}
	return 0, false
}

// Released returns the counts of dnn for the Periodic Time period over the closed windows that end
// in (from, to], meet every completeness condition and pass the k guard.
func (f *Frequency) Released(dnn string, period time.Duration, from, to time.Time) FrequencyCounts {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.advance(f.o.Now())
	out := FrequencyCounts{Reasons: map[string]int{}}
	var ratios []float64
	for _, c := range f.closed {
		if !c.end.After(from) || c.end.After(to) {
			continue
		}
		fc, ok := c.perDNN[dnn]
		if !ok || fc.period != period {
			continue // not evaluated for this DNN and T: different T values never share counts
		}
		if fc.dropped {
			out.Withheld++
			out.Reasons[reasonPeriodReleased]++
			continue
		}
		if why := f.incomplete(c, dnn); why != "" {
			out.Withheld++
			out.Reasons[why]++
			continue
		}
		// A window without any observation is suppressed like any window below the guard, so
		// the answer does not tell a DNN with one UE from a DNN with none.
		if fc.affected < K || fc.observed-fc.affected < K {
			out.Suppressed++
			continue
		}
		out.Affected += fc.affected
		out.Observed += fc.observed
		out.Windows++
		if out.Start.IsZero() {
			out.Start = c.start
		}
		out.End = c.end
		ratios = append(ratios, float64(fc.affected)/float64(fc.observed))
	}
	if n := len(ratios); n > 0 {
		out.Last = &ratios[n-1]
		if n > 1 {
			out.Prev = &ratios[n-2]
		}
	}
	return out
}

// incomplete names the first completeness condition a closed window fails for dnn, "" if none.
// f.mu held.
func (f *Frequency) incomplete(c fclosed, dnn string) string {
	switch {
	case !c.complete:
		return reasonIncompleteWindow
	case len(c.marked) > 0:
		for _, r := range []string{reasonSMFRestart, reasonCollectionGap, reasonLate, reasonFuture, reasonPastSkew, reasonIdentityMissing, reasonFingerprintFull} {
			if c.marked[r] {
				return r
			}
		}
		return "marked"
	}
	if !c.collection {
		return reasonCollection
	}
	if why := c.smfWhy[dnn]; why != "" {
		return why
	}
	switch c.reconciled[dnn] {
	case recMatch:
		if !f.o.trustReconciliation {
			return reasonUnverified
		}
		return ""
	case recFewerReceived:
		return reasonFewerReceived
	case recMoreReceived:
		return reasonMoreReceived
	}
	return reasonReconciliationMissing
}

// Stats returns the aggregate counters.
func (f *Frequency) Stats() FrequencyStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}
