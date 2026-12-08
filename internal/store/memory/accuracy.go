// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package memory

import (
	"context"
	"slices"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type accuracy struct{ s *Store }

// Accuracy returns the accuracy groups.
func (s *Store) Accuracy() store.Accuracy { return accuracy{s} }

func (a accuracy) Put(_ context.Context, g store.AccuracyGroup) error {
	if err := store.ValidateAccuracyGroup(g); err != nil {
		return err
	}
	a.s.mu.Lock()
	defer a.s.mu.Unlock()
	if a.s.closed {
		return store.ErrUnavailable
	}
	if a.s.acc == nil {
		a.s.acc = map[string]store.AccuracyGroup{}
	}
	g.Outcomes = slices.Clone(g.Outcomes)
	g.Updated = store.Normalize(g.Updated)
	a.s.acc[store.AccuracyID(g.Key, g.Model, g.Bucket)] = g
	return nil
}

func (a accuracy) All(_ context.Context) ([]store.AccuracyGroup, error) {
	a.s.mu.Lock()
	defer a.s.mu.Unlock()
	if a.s.closed {
		return nil, store.ErrUnavailable
	}
	out := make([]store.AccuracyGroup, 0, len(a.s.acc))
	for _, g := range a.s.acc {
		g.Outcomes = slices.Clone(g.Outcomes)
		out = append(out, g)
	}
	return out, nil
}
