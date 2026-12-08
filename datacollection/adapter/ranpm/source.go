// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// SubscribeCommand is the only command the adapter sends to the gNB (remote_server.cpp:92-111).
const SubscribeCommand = `{"cmd":"metrics_subscribe"}`

// SourceOptions configures a Source.
type SourceOptions struct {
	// URL of the OCUDU remote-control server, e.g. ws://127.0.0.1:8001 (remote_control_appconfig.h).
	URL string
	// IdleTimeout: reconnect when nothing (data or ping) arrived for this long. The OCUDU server
	// pings automatically and drops idle clients after 120 s.
	IdleTimeout time.Duration
	// MinBackoff and MaxBackoff bound the reconnect delay.
	MinBackoff, MaxBackoff time.Duration
	// DialTimeout bounds the TCP connect and the handshake.
	DialTimeout time.Duration
	// Observe is called for every message with its kind and decode error (may be nil).
	Observe func(kind Kind, err error)
	// OnState is called on connect (true) and disconnect (false) (may be nil).
	OnState func(connected bool, err error)
}

// Source keeps a subscription to the gNB metrics and feeds an Aggregator.
type Source struct {
	o   SourceOptions
	agg *Aggregator
	mu  sync.Mutex
	// last subscription response or error
	lastErr string
}

// NewSource returns a Source; Run starts it.
func NewSource(o SourceOptions, agg *Aggregator) (*Source, error) {
	if o.URL == "" {
		return nil, errors.New("ranpm: no WebSocket URL")
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = 150 * time.Second
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = time.Second
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = 30 * time.Second
	}
	if o.DialTimeout <= 0 {
		o.DialTimeout = 10 * time.Second
	}
	return &Source{o: o, agg: agg}, nil
}

// Run connects, subscribes and reads until ctx ends, reconnecting with a backoff.
func (s *Source) Run(ctx context.Context) {
	backoff := s.o.MinBackoff
	for ctx.Err() == nil {
		start := time.Now()
		err := s.session(ctx)
		if s.o.OnState != nil {
			s.o.OnState(false, err)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = s.o.MinBackoff
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > s.o.MaxBackoff {
			backoff = s.o.MaxBackoff
		}
	}
}

// session is one connection.
func (s *Source) session(ctx context.Context) error {
	dctx, cancel := context.WithTimeout(ctx, s.o.DialTimeout)
	c, err := DialWS(dctx, s.o.URL, MaxMessageBytes)
	cancel()
	if err != nil {
		return err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	// The gNB may have restarted: counters are cumulative, so start new baselines.
	s.agg.ResetBaselines()
	// The minutes open when the session ends may lack reports or end with a short one.
	defer s.agg.EndSession()
	if err := c.WriteText(SubscribeCommand); err != nil {
		return err
	}
	if s.o.OnState != nil {
		s.o.OnState(true, nil)
	}
	for {
		_ = c.SetReadDeadline(time.Now().Add(s.o.IdleTimeout)) //nolint:errcheck // a failure shows as a read error
		data, err := c.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		kind, derr := s.agg.Ingest(data, time.Now())
		if kind == KindError {
			if m, e := Decode(data); e == nil {
				s.setErr(fmt.Sprintf("gNB error for %q: %s", m.Cmd, m.Error))
			}
		}
		if s.o.Observe != nil {
			s.o.Observe(kind, derr)
		}
	}
}

func (s *Source) setErr(e string) {
	s.mu.Lock()
	s.lastErr = e
	s.mu.Unlock()
}

// LastGNBError returns the last error response of the gNB ("" when none).
func (s *Source) LastGNBError() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastErr
}
