// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

// Collection ml_model_states: per MTLF model artefact, one document for the AnLF's lifecycle
// decision and one for the operator's request (store.ModelState, _id store.ModelStateID). No TTL: a
// revoked artefact must stay revoked. Aggregates only (keys and model IDs, nothing of a UE).

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const collModelStates = "ml_model_states"

type modelStateDoc struct {
	ID      string    `bson:"_id"` // store.ModelStateID
	SHA256  string    `bson:"sha"`
	Key     string    `bson:"key"`
	ModelID string    `bson:"model,omitempty"`
	State   string    `bson:"state"`
	Reason  string    `bson:"reason,omitempty"`
	At      time.Time `bson:"at"`
	By      string    `bson:"by"`
}

type modelStates struct{ s *Store }

// ModelStates returns the ml_model_states collection.
func (s *Store) ModelStates() store.ModelStates { return modelStates{s} }

func (m modelStates) Put(ctx context.Context, st store.ModelState) error {
	if err := store.ValidateModelState(st); err != nil {
		return err
	}
	d := modelStateDoc{
		ID: store.ModelStateID(st), SHA256: st.SHA256, Key: st.Key, ModelID: st.ModelID, State: st.State, Reason: st.Reason,
		At: store.Normalize(st.At), By: st.By,
	}
	err, _ := m.s.runWrite(ctx, "modelstate.put", func(ctx context.Context) error {
		cols, ctx, cancel, err := m.s.begin(ctx)
		if err != nil {
			return err
		}
		defer cancel()
		_, err = cols.mst.ReplaceOne(ctx, bson.D{{Key: fieldID, Value: d.ID}}, d, options.Replace().SetUpsert(true))
		return err
	})
	if err != nil && !errors.Is(err, store.ErrUnavailable) {
		return fmt.Errorf("%w: %s write: %v", store.ErrUnavailable, collModelStates, err)
	}
	return err
}

func (m modelStates) All(ctx context.Context) ([]store.ModelState, error) {
	cols, ctx, cancel, err := m.s.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	cur, err := cols.mst.Find(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("%w: %s read: %v", store.ErrUnavailable, collModelStates, err)
	}
	defer func() { _ = cur.Close(context.Background()) }()
	var out []store.ModelState
	for cur.Next(ctx) {
		var d modelStateDoc
		if err := cur.Decode(&d); err != nil {
			return nil, fmt.Errorf("%s: %w", collModelStates, err)
		}
		st := store.ModelState{
			SHA256: d.SHA256, Key: d.Key, ModelID: d.ModelID, State: d.State, Reason: d.Reason,
			At: d.At.UTC(), By: d.By,
		}
		if store.ValidateModelState(st) == nil {
			out = append(out, st)
		}
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("%w: %s read: %v", store.ErrUnavailable, collModelStates, err)
	}
	return out, nil
}
