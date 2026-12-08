// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

// TestPendingPredictions: prediction_pending round-trips, replaces by identity, deletes by ID,
// refuses UE identities and carries the TTL index of the history retention.
func TestPendingPredictions(t *testing.T) {
	s := open(t, func(o *Options) { o.HistoryRetention = 48 * time.Hour })
	ctx := context.Background()
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	p := store.PendingPrediction{
		Key: "NSI_LOAD_LEVEL/2-0a0b0c/sessions_mean", Series: store.SeriesSliceSessions, Value: "sessions_mean", Model: "hw-2",
		Subject: map[string]string{store.SubjectSnssai: "2-0a0b0c"}, Made: t0, ValidStart: t0.Add(time.Hour),
		ValidEnd: t0.Add(2 * time.Hour), Mean: 11.5, AvgLo: 9, AvgHi: 14, HasInterval: true,
	}
	q := p
	q.ValidStart, q.ValidEnd = t0.Add(2*time.Hour), t0.Add(3*time.Hour)
	if err := s.PendingPredictions().Put(ctx, []store.PendingPrediction{p, q, p}); err != nil {
		t.Fatal(err)
	}
	all, err := s.PendingPredictions().All(ctx)
	if err != nil || len(all) != 2 {
		t.Fatalf("pending %+v %v", all, err)
	}
	for _, x := range all {
		if x.ID() == p.ID() && (x.Mean != 11.5 || !x.HasInterval || !x.ValidEnd.Equal(p.ValidEnd) || x.Subject[store.SubjectSnssai] != "2-0a0b0c") {
			t.Errorf("round trip %+v", x)
		}
	}
	if err = s.PendingPredictions().Delete(ctx, []string{p.ID()}); err != nil {
		t.Fatal(err)
	}
	if all, err = s.PendingPredictions().All(ctx); err != nil || len(all) != 1 || all[0].ID() != q.ID() {
		t.Errorf("after delete %+v", all)
	}
	bad := p
	bad.Subject = map[string]string{store.SubjectSnssai: testids.SUPI(1)}
	if err = s.PendingPredictions().Put(ctx, []store.PendingPrediction{bad}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("UE identity stored: %v", err)
	}
	if v := ttlOf(t, s, collPending, pendingTTLName); v != 48*3600 {
		t.Errorf("prediction_pending TTL %d", v)
	}
	// A shadow prediction with its paired baseline and resolution round-trips; a baseline model
	// name like a UE identity is refused.
	sh := p
	sh.Model, sh.Shadow, sh.Resolution = "hw-3", true, 1
	sh.Base = &store.PendingBase{Model: "seasonal-naive", Mean: 10, AvgLo: 8, AvgHi: 12, HasInterval: true}
	if err = s.PendingPredictions().Put(ctx, []store.PendingPrediction{sh}); err != nil {
		t.Fatal(err)
	}
	all, err = s.PendingPredictions().All(ctx)
	found := false
	for _, x := range all {
		if x.ID() == sh.ID() {
			found = true
			if !x.Shadow || x.Resolution != 1 || x.Base == nil || *x.Base != *sh.Base {
				t.Errorf("shadow round trip %+v base %+v", x, x.Base)
			}
		} else if x.Shadow || x.Base != nil || x.Resolution != 0 {
			t.Errorf("served prediction read back as %+v", x)
		}
	}
	if err != nil || !found {
		t.Fatalf("shadow prediction not kept: %v", err)
	}
	badBase := sh
	badBase.Base = &store.PendingBase{Model: testids.SUPI(2), Mean: 1}
	if err = s.PendingPredictions().Put(ctx, []store.PendingPrediction{badBase}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("UE identity as baseline model stored: %v", err)
	}
}
