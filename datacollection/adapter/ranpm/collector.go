// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// The NWDAF-side OAM collector: it polls the adapter's records endpoint and turns each record into
// a history point of series ran_cell {cell}. It is a series.PointSource (TakePoints). Only names of
// the mapping table are accepted; anything else in a record is dropped.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// Collector defaults.
const (
	DefaultPollInterval = 30 * time.Second
	DefaultPollTimeout  = 10 * time.Second
	DefaultLookback     = 10 * time.Minute
	// maxPending bounds the points held when nobody takes them (2 h of 64 objects).
	maxPending = 121 * DefaultMaxObjects
	// MaxRecordsBytes bounds one response.
	MaxRecordsBytes = 16 << 20
)

// Value names of the ran_cell points besides the measurements.
const (
	ValueReports    = "reports"
	ValueUEsSampled = "ues_sampled"
)

// CollectorOptions configures a Collector.
type CollectorOptions struct {
	// URL is the adapter base URL ("http://ran-pm-adapter:9095").
	URL      string
	Interval time.Duration // between polls
	Timeout  time.Duration
	// Lookback: the first poll asks for the records of this period.
	Lookback time.Duration
	Client   *http.Client
	Clock    clock.Clock
}

// CollectorStats counts what the collector did.
type CollectorStats struct {
	Polls, PollFailures, Points, Invalid, UnknownValues int64
	// GuardDropped counts per-UE-derived values dropped because their record's ues_sampled is
	// below the minimum-UE guard k (see PointOf).
	GuardDropped int64
}

// Collector polls a RAN PM adapter.
type Collector struct {
	o       CollectorOptions
	base    string
	mu      sync.Mutex
	since   time.Time
	pending map[string]store.HistoryPoint
	stats   CollectorStats
}

// NewCollector returns a Collector for the adapter at o.URL; Run starts it.
func NewCollector(o CollectorOptions) (*Collector, error) {
	u, err := url.Parse(o.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("ranpm: collector URL %q", o.URL)
	}
	if o.Interval <= 0 {
		o.Interval = DefaultPollInterval
	}
	if o.Timeout <= 0 {
		o.Timeout = DefaultPollTimeout
	}
	if o.Lookback <= 0 {
		o.Lookback = DefaultLookback
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Client == nil {
		o.Client = &http.Client{Timeout: o.Timeout}
	}
	return &Collector{o: o, base: strings.TrimRight(o.URL, "/"), pending: map[string]store.HistoryPoint{}}, nil
}

// Run polls every Interval until ctx ends.
func (c *Collector) Run(ctx context.Context) {
	for {
		if err := c.PollOnce(ctx); err != nil {
			logger.AppLog.Debugf("RAN PM: poll of %s failed: %v", c.base, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-c.o.Clock.After(c.o.Interval):
		}
	}
}

// PollOnce fetches the records since the last one seen and converts them.
func (c *Collector) PollOnce(ctx context.Context) error {
	c.mu.Lock()
	since := c.since
	if since.IsZero() {
		since = c.o.Clock.Now().UTC().Add(-c.o.Lookback).Truncate(time.Minute)
	}
	c.stats.Polls++
	c.mu.Unlock()

	recs, err := c.fetch(ctx, since)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.stats.PollFailures++
		return err
	}
	for _, r := range recs {
		p, err := c.point(r)
		if err != nil {
			c.stats.Invalid++
			logger.AppLog.Debugf("RAN PM: record dropped: %v", err)
			continue
		}
		key := p.Series + "|" + p.Key() + "|" + p.Start.Format(time.RFC3339)
		c.pending[key] = p
		c.stats.Points++
		if next := r.Start.Add(time.Duration(r.Interval) * time.Second); next.After(c.since) {
			c.since = next
		}
	}
	if c.since.IsZero() {
		c.since = since
	}
	c.trim()
	return nil
}

func (c *Collector) fetch(ctx context.Context, since time.Time) ([]Record, error) {
	ctx, cancel := context.WithTimeout(ctx, c.o.Timeout)
	defer cancel()
	u := c.base + RecordsPath + "?since=" + url.QueryEscape(since.UTC().Format(time.RFC3339))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.o.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var body RecordsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, MaxRecordsBytes)).Decode(&body); err != nil {
		return nil, err
	}
	return body.Records, nil
}

// PointOf converts one record into a ran_cell history point (validated).
//
// It re-checks the adapter's minimum-UE guard (privacy rule: k = DefaultMinUEs, fixed here:
// never lowered).
// The adapter releases a per-UE-derived value only from scheduler reports with at least k UEs,
// and ues_sampled is the largest UE count of one report in the minute. A record whose ues_sampled
// is below k (or absent) can therefore carry no per-UE-derived value; one that does comes from an
// adapter whose guard was lowered or bypassed, and those values are dropped, not stored. (A
// necessary condition only: the collector cannot see the per-report counts.)
func PointOf(r Record) (store.HistoryPoint, int, error) {
	p, unknown, _, err := pointOf(r)
	return p, unknown, err
}

// pointOf is PointOf, with the number of per-UE-derived values the guard re-check dropped.
func pointOf(r Record) (store.HistoryPoint, int, int, error) {
	key := r.CellID.Key()
	if !CellKeyPattern.MatchString(key) {
		return store.HistoryPoint{}, 0, 0, fmt.Errorf("record object %+v", r.CellID)
	}
	if r.Interval <= 0 {
		return store.HistoryPoint{}, 0, 0, fmt.Errorf("record interval %d", r.Interval)
	}
	values := map[string]float64{ValueReports: float64(r.Reports)}
	if r.UEsSampled != nil {
		values[ValueUEsSampled] = float64(*r.UEsSampled)
	}
	sampled := 0
	if r.UEsSampled != nil {
		sampled = *r.UEsSampled
	}
	unknown, dropped := 0, 0
	names := make([]string, 0, len(r.Measurements))
	for n := range r.Measurements {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		m, ok := Lookup(n)
		if !ok || m.Scope != r.CellID.Scope {
			unknown++
			continue
		}
		if m.PerUE && sampled < DefaultMinUEs {
			dropped++
			continue
		}
		values[HistoryName(n)] = r.Measurements[n]
	}
	p := store.HistoryPoint{
		Series: store.SeriesRANCell, Subject: map[string]string{store.SubjectCell: key},
		Start: r.Start.UTC(), Interval: time.Duration(r.Interval) * time.Second, Values: values,
	}
	if err := store.ValidateHistoryPoint(p); err != nil {
		return store.HistoryPoint{}, unknown, dropped, err
	}
	return p, unknown, dropped, nil
}

func (c *Collector) point(r Record) (store.HistoryPoint, error) {
	p, unknown, dropped, err := pointOf(r)
	c.stats.UnknownValues += int64(unknown)
	if dropped > 0 {
		c.stats.GuardDropped += int64(dropped)
		logger.AppLog.Warnf("RAN PM record of %s: %d per-UE-derived values dropped: ues_sampled below k=%d "+
			"(adapter guard lowered or bypassed)", r.CellID.Scope, dropped, DefaultMinUEs)
	}
	return p, err
}

func (c *Collector) trim() {
	if len(c.pending) <= maxPending {
		return
	}
	keys := make([]string, 0, len(c.pending))
	for k := range c.pending {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return c.pending[keys[i]].Start.Before(c.pending[keys[j]].Start) })
	for _, k := range keys[:len(keys)-maxPending] {
		delete(c.pending, k)
	}
}

// TakePoints removes and returns the points of every record that ended at or before end
// (series.PointSource).
func (c *Collector) TakePoints(end time.Time) []store.HistoryPoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []store.HistoryPoint
	for k, p := range c.pending {
		if !p.Start.Add(p.Interval).After(end) {
			out = append(out, p)
			delete(c.pending, k)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Start.Equal(out[j].Start) {
			return out[i].Start.Before(out[j].Start)
		}
		return out[i].Key() < out[j].Key()
	})
	return out
}

// Stats returns a copy of the counters.
func (c *Collector) Stats() CollectorStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}
