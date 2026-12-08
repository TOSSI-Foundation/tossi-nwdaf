// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package memory

import (
	"context"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type modelStates struct{ s *Store }

// ModelStates returns the model lifecycle states (one per artefact SHA-256).
func (s *Store) ModelStates() store.ModelStates { return modelStates{s} }

func (m modelStates) Put(_ context.Context, st store.ModelState) error {
	if err := store.ValidateModelState(st); err != nil {
		return err
	}
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	if m.s.closed {
		return store.ErrUnavailable
	}
	if m.s.mstates == nil {
		m.s.mstates = map[string]store.ModelState{}
	}
	st.At = store.Normalize(st.At)
	m.s.mstates[store.ModelStateID(st)] = st
	return nil
}

func (m modelStates) All(_ context.Context) ([]store.ModelState, error) {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	if m.s.closed {
		return nil, store.ErrUnavailable
	}
	out := make([]store.ModelState, 0, len(m.s.mstates))
	for _, st := range m.s.mstates {
		out = append(out, st)
	}
	return out, nil
}
