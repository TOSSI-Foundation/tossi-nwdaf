// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

// closeRecorder is a store whose Close records whether the NRF had received the
// NFDeregister request by then.
type closeRecorder struct {
	store.Store
	nrf             *fakenrf.NRF
	closed          atomic.Bool
	deregisteredYet atomic.Bool
}

func (c *closeRecorder) Close(ctx context.Context) error {
	c.deregisteredYet.Store(c.nrf.Count(http.MethodDelete) == 1)
	c.closed.Store(true)
	return c.Store.Close(ctx)
}

// TestShutdownClosesStoreAfterDeregistration: the store closes during shutdown,
// after the NWDAF has deregistered from the NRF (the fake waits 1 s before answering the
// DELETE), and calls fail with ErrUnavailable afterwards.
func TestShutdownClosesStoreAfterDeregistration(t *testing.T) {
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, DeregisterDelay: fakenrf.TossiCoreDeregisterDelay})
	rt := startRuntime(t, "http", nil, nil, useNRF(nrf)) // in-memory store (configYAML)
	waitReady(t, rt)
	rec := &closeRecorder{Store: rt.Store, nrf: nrf}
	rt.Store = rec

	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	start := time.Now()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("shutdown took %s", time.Since(start).Round(time.Millisecond))
	if !rec.closed.Load() {
		t.Fatal("the store was not closed at shutdown")
	}
	if !rec.deregisteredYet.Load() {
		t.Error("the store closed before the NRF had the NFDeregister request")
	}
	if time.Since(start) < fakenrf.TossiCoreDeregisterDelay {
		t.Error("shutdown returned before the NRF answered the deregistration")
	}
	if _, err := rec.Subscriptions().Get(context.Background(), "x"); !errors.Is(err, store.ErrUnavailable) {
		t.Errorf("a call after shutdown: %v, want ErrUnavailable", err)
	}
}
