// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package forecast

// historyCache keeps, per series and subject, the history points of the lookback that were
// read, so that a prediction reads only the buckets written since the previous one. Without
// it every prediction read the whole lookback (8 days by default) from MongoDB, once per value:
// its latency grew with the history.
//
// The history buckets are written once, a delay after they end, and a late point for a written
// bucket is dropped (analytics/series); so a bucket read once does not change. The refresh reads
// again from refreshOverlap before the newest cached bucket, which covers points of the same
// pass that were still being written, and merges by point identity. Entries not used for
// cacheIdle are dropped, and at most maxCacheEntries are kept.

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

const (
	refreshOverlap  = 2 // buckets read again at each refresh
	cacheIdle       = time.Hour
	maxCacheEntries = 512
)

type cacheKey struct{ series, subject string }

type cacheEntry struct {
	mu     sync.Mutex
	points []store.HistoryPoint // sorted by start, then key; within [from, newest]
	from   time.Time            // the start of what was read
	newest time.Time            // the newest bucket start read (zero: nothing yet)
	used   time.Time
	loaded bool
}

type historyCache struct {
	mu      sync.Mutex
	entries map[cacheKey]*cacheEntry
}

func newHistoryCache() *historyCache { return &historyCache{entries: map[cacheKey]*cacheEntry{}} }

func pointID(p store.HistoryPoint) string { return p.Key() + "|" + p.Start.UTC().Format(time.RFC3339) }

// rangeOf returns the points of series/subject in [from, to), reading from h only what the cache
// does not hold yet.
func (c *historyCache) rangeOf(ctx context.Context, h store.History, series string, subject map[string]string,
	from, to time.Time, step time.Duration,
) ([]store.HistoryPoint, error) {
	k := cacheKey{series, store.HistoryPoint{Series: series, Subject: subject}.Key()}
	c.mu.Lock()
	e := c.entries[k]
	if e == nil {
		c.evictLocked(to)
		e = &cacheEntry{}
		c.entries[k] = e
	}
	c.mu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	e.used = to
	switch {
	case !e.loaded || from.Before(e.from):
		points, err := h.Range(ctx, store.HistoryQuery{Series: series, Subject: subject, From: from, To: to})
		if err != nil {
			return nil, err
		}
		e.points, e.from, e.loaded = sortPoints(points), from, true
	default:
		since := from
		if !e.newest.IsZero() {
			since = e.newest.Add(-refreshOverlap * step)
		}
		fresh, err := h.Range(ctx, store.HistoryQuery{Series: series, Subject: subject, From: since, To: to})
		if err != nil {
			return nil, err
		}
		e.points = merge(e.points, fresh)
	}
	// Keep the lookback only.
	i := sort.Search(len(e.points), func(i int) bool { return !e.points[i].Start.Before(from) })
	e.points = e.points[i:]
	e.from = from
	if n := len(e.points); n > 0 {
		e.newest = e.points[n-1].Start
	}
	out := make([]store.HistoryPoint, 0, len(e.points))
	for _, p := range e.points {
		if p.Start.Before(to) {
			out = append(out, p)
		}
	}
	return out, nil
}

func sortPoints(ps []store.HistoryPoint) []store.HistoryPoint {
	sort.SliceStable(ps, func(i, j int) bool {
		if !ps[i].Start.Equal(ps[j].Start) {
			return ps[i].Start.Before(ps[j].Start)
		}
		return ps[i].Key() < ps[j].Key()
	})
	return ps
}

// merge adds fresh to cached, a fresh point replacing a cached one of the same identity.
func merge(cached, fresh []store.HistoryPoint) []store.HistoryPoint {
	if len(fresh) == 0 {
		return cached
	}
	seen := make(map[string]int, len(fresh))
	for i, p := range fresh {
		seen[pointID(p)] = i
	}
	out := make([]store.HistoryPoint, 0, len(cached)+len(fresh))
	for _, p := range cached {
		if _, dup := seen[pointID(p)]; !dup {
			out = append(out, p)
		}
	}
	return sortPoints(append(out, fresh...))
}

// evictLocked drops the idle entries, then the least recently used beyond the bound. c.mu is held.
func (c *historyCache) evictLocked(now time.Time) {
	for k, e := range c.entries {
		if e.mu.TryLock() {
			idle := now.Sub(e.used) > cacheIdle
			e.mu.Unlock()
			if idle {
				delete(c.entries, k)
			}
		}
	}
	for len(c.entries) >= maxCacheEntries {
		var oldest cacheKey
		var t time.Time
		for k, e := range c.entries {
			if t.IsZero() || e.used.Before(t) {
				oldest, t = k, e.used
			}
		}
		delete(c.entries, oldest)
	}
}
