// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build mongo

package mongo

import (
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// TestMetaInitOutcomes: Meta.Init reports ErrUnavailable only when it changed
// nothing, ErrUnknownOutcome when an attempt may have created the record and the read
// cannot tell, and never an error that matches both.
func TestMetaInitOutcomes(t *testing.T) {
	fresh := func(epoch string) store.Meta {
		return store.Meta{SchemaVersion: store.SchemaVersion, Epoch: epoch, CreatedAt: time.Now()}
	}
	readFails := func(string) error { return mongodriver.CommandError{Code: 89, Message: "synthetic: read failed"} }
	exactlyOne := func(t *testing.T, err, want, not error) {
		t.Helper()
		if !errors.Is(err, want) || errors.Is(err, not) {
			t.Errorf("got %v; want %v and not %v", err, want, not)
		}
	}

	t.Run("acknowledged insert needs no read", func(t *testing.T) {
		s := open(t, nil)
		s.beforeRead = readFails
		m, created, err := s.Meta().Init(ctx10(t), fresh("e1"))
		if err != nil || !created || m.Epoch != "e1" {
			t.Errorf("Init: %+v created=%t %v", m, created, err)
		}
	})
	t.Run("insert applied, acknowledgement lost, read fails", func(t *testing.T) {
		s := open(t, nil)
		lostAck(s)
		s.beforeRead = readFails
		_, _, err := s.Meta().Init(ctx10(t), fresh("e1"))
		exactlyOne(t, err, store.ErrUnknownOutcome, store.ErrUnavailable)
		s.afterWrite, s.beforeRead = nil, nil
		m, created, err := s.Meta().Init(ctx10(t), fresh("e2"))
		if err != nil || created || m.Epoch != "e1" {
			t.Errorf("Init afterwards: %+v created=%t %v; want the record of the lost acknowledgement", m, created, err)
		}
	})
	t.Run("existing record, read fails", func(t *testing.T) {
		s := open(t, nil)
		if _, _, err := s.Meta().Init(ctx10(t), fresh("e1")); err != nil {
			t.Fatal(err)
		}
		s.beforeRead = readFails
		_, _, err := s.Meta().Init(ctx10(t), fresh("e2"))
		exactlyOne(t, err, store.ErrUnavailable, store.ErrUnknownOutcome)
	})
	t.Run("refused before it ran", func(t *testing.T) {
		s := open(t, nil)
		s.beforeWrite = func(string) error {
			return mongodriver.CommandError{Code: 10107, Name: "NotWritablePrimary", Message: "synthetic"}
		}
		_, _, err := s.Meta().Init(ctx10(t), fresh("e1"))
		exactlyOne(t, err, store.ErrUnavailable, store.ErrUnknownOutcome)
		s.beforeWrite = nil
		if _, created, err := s.Meta().Init(ctx10(t), fresh("e2")); err != nil || !created {
			t.Errorf("Init afterwards: created=%t %v; the refused attempt must not have written", created, err)
		}
	})
}
