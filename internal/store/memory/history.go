// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package memory

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// DefaultHistoryRetention and MaxHistoryPoints bound the in-memory history: it is for tests and
// isolated runs, not for 35 days of production data (that is the MongoDB store's job).
const (
	DefaultHistoryRetention = 35 * 24 * time.Hour
	MaxHistoryPoints        = 200_000
)

type historyKey struct {
	series, subject string
	start           int64
}

type history struct{ s *Store }

func (s *Store) History() store.History { return history{s} }

func (h history) Put(_ context.Context, points []store.HistoryPoint) error {
	for _, p := range points {
		if err := store.ValidateHistoryPoint(p); err != nil {
			return err
		}
	}
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return store.ErrUnavailable
	}
	if s.hist == nil {
		s.hist = map[historyKey]store.HistoryPoint{}
	}
	for _, p := range points {
		p.Start = store.Normalize(p.Start)
		p.Subject = maps.Clone(p.Subject)
		p.Values = maps.Clone(p.Values)
		s.hist[historyKey{p.Series, p.Key(), p.Start.UnixMilli()}] = p
	}
	h.pruneLocked()
	return nil
}

// pruneLocked drops the points older than the retention, then the oldest beyond the cap.
func (h history) pruneLocked() {
	s := h.s
	retention := s.opts.HistoryRetention
	if retention <= 0 {
		retention = DefaultHistoryRetention
	}
	limit := s.opts.Clock.Now().Add(-retention)
	for k, p := range s.hist {
		if p.Start.Before(limit) {
			delete(s.hist, k)
		}
	}
	if len(s.hist) <= MaxHistoryPoints {
		return
	}
	keys := slices.Collect(maps.Keys(s.hist))
	slices.SortFunc(keys, func(a, b historyKey) int { return cmp.Compare(a.start, b.start) })
	for _, k := range keys[:len(keys)-MaxHistoryPoints] {
		delete(s.hist, k)
	}
}

func (h history) Range(_ context.Context, q store.HistoryQuery) ([]store.HistoryPoint, error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, store.ErrUnavailable
	}
	var out []store.HistoryPoint
	for _, p := range s.hist {
		if store.MatchesHistory(p, q) {
			p.Subject = maps.Clone(p.Subject)
			p.Values = maps.Clone(p.Values)
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b store.HistoryPoint) int {
		if c := cmp.Compare(a.Key(), b.Key()); c != 0 {
			return c
		}
		return a.Start.Compare(b.Start)
	})
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}
