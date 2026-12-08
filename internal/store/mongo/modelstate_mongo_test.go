// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//
//go:build mongo

package mongo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

// msUELike is a synthetic SUPI (internal/testids).
var msUELike = testids.SUPI(1)

const (
	msKey = "NF_LOAD/AMF/load_mean"
)

// TestModelStatesAndPairedOutcomes: ml_model_states keeps this AnLF's decision and the operator's
// request of one artefact apart (neither overwrites the other), refuses UE-like identifiers,
// and prediction_accuracy round-trips the paired outcome fields (absent in older documents).
func TestModelStatesAndPairedOutcomes(t *testing.T) {
	s := open(t, nil)
	ctx := context.Background()
	t0 := time.Date(2026, 11, 28, 2, 48, 0, 0, time.UTC)
	sha := strings.Repeat("ab", 32)
	ms := s.ModelStates()
	for _, st := range []store.ModelState{
		{SHA256: sha, Key: msKey, ModelID: "m1", State: store.ModelSuspended, Reason: "coverage below", At: t0, By: "anlf"},
		{SHA256: sha, Key: msKey, State: store.ModelReinstateApproved, At: t0.Add(time.Hour), By: "ops-1"},
		{SHA256: sha, Key: msKey, ModelID: "m1", State: store.ModelSuspended, Reason: "again", At: t0.Add(2 * time.Hour), By: "anlf"},
	} {
		if err := ms.Put(ctx, st); err != nil {
			t.Fatal(err)
		}
	}
	all, err := ms.All(ctx)
	if err != nil || len(all) != 2 {
		t.Fatalf("states %+v %v", all, err)
	}
	by := map[string]store.ModelState{}
	for _, st := range all {
		by[st.By] = st
	}
	if by["anlf"].Reason != "again" || by["ops-1"].State != store.ModelReinstateApproved || by["anlf"].SHA256 != sha {
		t.Fatalf("states %+v", by)
	}
	if err = ms.Put(ctx, store.ModelState{
		SHA256: sha, Key: msKey, State: store.ModelRevoked, At: t0,
		By: msUELike,
	}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("a UE identity stored as the actor: %v", err)
	}
	g := store.AccuracyGroup{Key: msKey, Model: "m1", Bucket: time.Hour, Updated: t0, Outcomes: []store.AccuracyOutcome{
		{Correct: false, AbsErr: 0.01, At: t0, Pair: &store.AccuracyPair{DIS: 0.04, DAE: 0, BaseCorrect: true}},
		{Correct: true, AbsErr: 0.002, At: t0.Add(5 * time.Minute)},
	}}
	if err = s.Accuracy().Put(ctx, g); err != nil {
		t.Fatal(err)
	}
	got, err := s.Accuracy().All(ctx)
	if err != nil || len(got) != 1 || got[0].Outcomes[0].Pair == nil || got[0].Outcomes[0].Pair.DIS != 0.04 ||
		!got[0].Outcomes[0].Pair.BaseCorrect || got[0].Outcomes[1].Pair != nil {
		t.Fatalf("accuracy %+v %v", got, err)
	}
}
