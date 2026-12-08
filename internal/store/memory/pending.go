// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package memory

import (
	"context"
	"maps"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type pending struct{ s *Store }

// PendingPredictions returns the pending predictions.
func (s *Store) PendingPredictions() store.PendingPredictions { return pending{s} }

func (p pending) Put(_ context.Context, ps []store.PendingPrediction) error {
	for _, x := range ps {
		if err := store.ValidatePendingPrediction(x); err != nil {
			return err
		}
	}
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if p.s.closed {
		return store.ErrUnavailable
	}
	if p.s.pending == nil {
		p.s.pending = map[string]store.PendingPrediction{}
	}
	for _, x := range ps {
		x.Subject = maps.Clone(x.Subject)
		x.Base = cloneBase(x.Base)
		x.Made, x.ValidStart, x.ValidEnd = store.Normalize(x.Made), store.Normalize(x.ValidStart), store.Normalize(x.ValidEnd)
		p.s.pending[x.ID()] = x
	}
	return nil
}

func (p pending) Delete(_ context.Context, ids []string) error {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if p.s.closed {
		return store.ErrUnavailable
	}
	for _, id := range ids {
		delete(p.s.pending, id)
	}
	return nil
}

func (p pending) All(_ context.Context) ([]store.PendingPrediction, error) {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if p.s.closed {
		return nil, store.ErrUnavailable
	}
	out := make([]store.PendingPrediction, 0, len(p.s.pending))
	for _, x := range p.s.pending {
		x.Subject = maps.Clone(x.Subject)
		x.Base = cloneBase(x.Base)
		out = append(out, x)
	}
	return out, nil
}

func cloneBase(b *store.PendingBase) *store.PendingBase {
	if b == nil {
		return nil
	}
	c := *b
	return &c
}
