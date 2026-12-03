// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package nfregistration keeps the NWDAF registered with the NRF: register, heartbeat,
// recover, deregister. It follows the TossiCore AMF behaviour
// (tossi-amf/nfregistration): retry registration every registrationRetry, send the
// heartbeat PATCH at the heartBeatTimer the NRF returns, and register again after any
// failed heartbeat. Differences: no package-level state (so it can be tested), the
// nwdafInfo PATCH workaround, and a readiness check that tolerates short NRF outages.
package nfregistration

import (
	"context"
	"errors"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// defaultHeartbeat is used when the NRF returns no heartBeatTimer (as in the TossiCore AMF).
const defaultHeartbeat = 60 * time.Second

// NRF is the part of consumer.NRF the registrar uses.
type NRF interface {
	Register(ctx context.Context, profile gen.NFProfile) (*consumer.RegisterResult, error)
	Update(ctx context.Context, id string, patch []gen.PatchItem) (*gen.NFProfile, error)
	Deregister(ctx context.Context, id string) error
}

// Observer receives registration metrics (implemented by the metrics package).
type Observer interface {
	SetNRFRegistered(registered bool)
	ObserveNRFOperation(operation string, ok bool)
}

// Options configures a Registrar.
type Options struct {
	Profile gen.NFProfile
	// PatchNwdafInfo sends "add /nwdafInfo" after registering when the NRF's copy of the
	// profile lacks it (the TossiCore NRF drops nwdafInfo at NFRegister).
	PatchNwdafInfo bool
	// RetryInterval separates registration attempts while the NRF is unavailable.
	RetryInterval time.Duration
	// LossTolerance is the number of heartbeat intervals without a successful NRF
	// exchange after which readiness turns false.
	LossTolerance int
	// RequireRegistration makes readiness depend on the NRF at all.
	RequireRegistration bool
	Clock               clock.Clock
	Observer            Observer
	// Deviations counts the tolerated departures from 3GPP in NRF responses.
	Deviations interop.Recorder
	// Heartbeat, when set, is told before each wait how long the loop will wait (the
	// liveness watchdog).
	Heartbeat func(within time.Duration)
}

// Registrar runs the registration loop. Create it with New, start Run in a goroutine,
// and call Deregister during shutdown.
type Registrar struct {
	nrf  NRF
	opts Options
	done chan struct{}

	mu                  sync.Mutex
	started             bool
	registered          bool
	everRegistered      bool
	lastContact         time.Time
	interval            time.Duration
	nwdafInfoPending    bool
	nwdafInfoRejections int
	warnedNwdafInfo     bool
}

// New returns a Registrar. The profile must carry the NF instance ID.
func New(nrf NRF, opts Options) *Registrar {
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.LossTolerance < 1 {
		opts.LossTolerance = 1
	}
	return &Registrar{nrf: nrf, opts: opts, done: make(chan struct{}), interval: defaultHeartbeat}
}

// Run registers and then heartbeats until ctx is cancelled. It never gives up: while the
// NRF is unreachable it retries every RetryInterval.
func (r *Registrar) Run(ctx context.Context) {
	r.mu.Lock()
	r.started = true
	r.mu.Unlock()
	defer close(r.done)

	wait := time.Duration(0)
	for {
		if r.opts.Heartbeat != nil {
			r.opts.Heartbeat(wait)
		}
		select {
		case <-ctx.Done():
			return
		case <-r.opts.Clock.After(wait):
		}
		if r.isRegistered() {
			wait = r.heartbeat(ctx)
		} else {
			wait = r.register(ctx)
		}
	}
}

func (r *Registrar) isRegistered() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registered
}

// register sends NFRegister and returns how long to wait before the next step.
func (r *Registrar) register(ctx context.Context) time.Duration {
	res, err := r.nrf.Register(ctx, r.opts.Profile)
	r.observe("NFRegister", err == nil)
	if err != nil {
		if ctx.Err() == nil {
			logger.NrfLog.Warnw("NRF registration failed, retrying", "retry_in", r.opts.RetryInterval, "error", err)
		}
		return r.opts.RetryInterval
	}

	r.mu.Lock()
	r.registered, r.everRegistered = true, true
	r.lastContact = r.opts.Clock.Now()
	r.interval = heartbeatInterval(res.Profile, r.interval)
	r.nwdafInfoPending = r.opts.PatchNwdafInfo && r.opts.Profile.NwdafInfo != nil &&
		(res.Profile == nil || res.Profile.NwdafInfo == nil)
	r.nwdafInfoRejections = 0
	pending, interval := r.nwdafInfoPending, r.interval
	r.mu.Unlock()
	r.setRegistered(true)

	if res.Created {
		logger.NrfLog.Infow("Registered with the NRF", "nf_instance", r.opts.Profile.NfInstanceId, "heartbeat_every", interval)
		tossilog.LogReady(logger.AppLog, "NWDAF", "nf_instance", r.opts.Profile.NfInstanceId)
	} else {
		logger.NrfLog.Infow("Registered with the NRF again: it replaced the existing registration", "nf_instance", r.opts.Profile.NfInstanceId, "heartbeat_every", interval)
	}
	for _, d := range res.Deviations {
		logger.NrfLog.Debugw("NFRegister response deviation", "d", d)
	}
	interop.Record(r.opts.Deviations, consumer.PeerNRF, res.Deviations)

	if pending {
		// The NRF stored the profile without nwdafInfo: add it now rather than waiting
		// for the first heartbeat.
		if lost := r.patchNwdafInfo(ctx); lost {
			return 0
		}
	}
	return interval
}

// heartbeat sends the NFUpdate keep-alive: replace /nfStatus REGISTERED, exactly what the
// TossiCore NFs send. Any failure leads to a new registration, as in the TossiCore AMF.
func (r *Registrar) heartbeat(ctx context.Context) time.Duration {
	patch := []gen.PatchItem{{Op: gen.PatchOperationReplace, Path: "/nfStatus", Value: gen.NFStatusREGISTERED}}
	updated, err := r.nrf.Update(ctx, r.opts.Profile.NfInstanceId, patch)
	r.observe("NFUpdate", err == nil)
	if err != nil {
		if ctx.Err() != nil {
			return 0
		}
		r.lose()
		if errors.Is(err, consumer.ErrNotFound) {
			logger.NrfLog.Warnw("NRF no longer knows this NWDAF (restart or expiry): registering again")
		} else {
			logger.NrfLog.Warnw("NRF heartbeat failed: registering again", "error", err)
		}
		return 0 // re-register at once; failures then back off by RetryInterval
	}

	r.mu.Lock()
	r.lastContact = r.opts.Clock.Now()
	r.interval = heartbeatInterval(updated, r.interval)
	pending, interval := r.nwdafInfoPending, r.interval
	r.mu.Unlock()

	if pending {
		if lost := r.patchNwdafInfo(ctx); lost {
			return 0
		}
	}
	return interval
}

// maxNwdafInfoRejections is how many times a 4xx answer to the nwdafInfo PATCH is
// tolerated before the NWDAF stops trying (the NRF then does not support it).
const maxNwdafInfoRejections = 3

// patchNwdafInfo sends "add /nwdafInfo" on its own, so that an NRF rejecting it cannot
// make the heartbeat fail. It reports lost=true only when the NRF no longer knows the
// instance; other failures leave the request pending for the next heartbeat.
func (r *Registrar) patchNwdafInfo(ctx context.Context) (lost bool) {
	updated, err := r.nrf.Update(ctx, r.opts.Profile.NfInstanceId, nwdafInfoPatch(r.opts.Profile.NwdafInfo))
	r.observe("NFUpdate", err == nil)

	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case err == nil:
		r.nwdafInfoPending = false
		r.lastContact = r.opts.Clock.Now()
		if updated != nil && updated.NwdafInfo == nil && !r.warnedNwdafInfo {
			r.warnedNwdafInfo = true
			logger.NrfLog.Warnw("NRF accepted the nwdafInfo update but does not return nwdafInfo: " +
				"discovery of this NWDAF by analytics event may not work with this NRF")
		}
		return false
	case errors.Is(err, consumer.ErrNotFound):
		r.registered = false
		r.setRegistered(false)
		return true
	case ctx.Err() != nil:
		return false
	}

	var se *client.StatusError
	if errors.As(err, &se) && se.Status >= 400 && se.Status < 500 {
		r.nwdafInfoRejections++
		if r.nwdafInfoRejections >= maxNwdafInfoRejections {
			r.nwdafInfoPending = false
			logger.NrfLog.Warnw("NRF rejected the nwdafInfo update too many times: giving up", "attempts", r.nwdafInfoRejections, "error", err)
			return false
		}
	}
	logger.NrfLog.Warnw("nwdafInfo update failed: retrying after the next heartbeat", "error", err)
	return false
}

// forget records that no registration remains, so a repeated Deregister sends nothing.
func (r *Registrar) forget() {
	r.mu.Lock()
	r.everRegistered = false
	r.mu.Unlock()
}

func (r *Registrar) lose() {
	r.mu.Lock()
	r.registered = false
	r.mu.Unlock()
	r.setRegistered(false)
}

// Deregister stops the loop (its context must already be cancelled, or be cancelled by
// the caller) and sends NFDeregister if the NWDAF ever registered. ctx bounds both.
func (r *Registrar) Deregister(ctx context.Context) error {
	r.mu.Lock()
	started := r.started
	r.mu.Unlock()
	if started {
		select {
		case <-r.done:
		case <-ctx.Done():
			return fmt.Errorf("NF deregistration: registration loop did not stop: %w", ctx.Err())
		}
	}

	r.mu.Lock()
	ever := r.everRegistered
	r.registered = false
	r.mu.Unlock()
	r.setRegistered(false)
	if !ever {
		return nil
	}
	err := r.nrf.Deregister(ctx, r.opts.Profile.NfInstanceId)
	r.observe("NFDeregister", err == nil || errors.Is(err, consumer.ErrNotFound))
	switch {
	case err == nil:
		r.forget()
		logger.NrfLog.Infow("Deregistered from the NRF")
		return nil
	case errors.Is(err, consumer.ErrNotFound):
		r.forget()
		logger.NrfLog.Infow("NRF had no registration to remove")
		return nil
	default:
		return fmt.Errorf("NF deregistration: %w", err)
	}
}

// Ready is the NRF readiness check. It fails until the first successful
// registration, and again only when no NRF exchange has succeeded for LossTolerance
// heartbeat intervals, so short outages do not remove the NWDAF from service.
func (r *Registrar) Ready() (bool, string) {
	if !r.opts.RequireRegistration {
		return true, ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.everRegistered {
		return false, "not yet registered with the NRF"
	}
	limit := time.Duration(r.opts.LossTolerance) * r.interval
	if since := r.opts.Clock.Now().Sub(r.lastContact); since > limit {
		return false, fmt.Sprintf("no successful NRF exchange for %s (tolerance %s)", since.Round(time.Second), limit)
	}
	return true, ""
}

// Registered reports whether the last NRF exchange left the NWDAF registered.
func (r *Registrar) Registered() bool { return r.isRegistered() }

func (r *Registrar) observe(op string, ok bool) {
	if r.opts.Observer != nil {
		r.opts.Observer.ObserveNRFOperation(op, ok)
	}
}

func (r *Registrar) setRegistered(v bool) {
	if r.opts.Observer != nil {
		r.opts.Observer.SetNRFRegistered(v)
	}
}

func heartbeatInterval(p *gen.NFProfile, current time.Duration) time.Duration {
	if p != nil && p.HeartBeatTimer != nil && *p.HeartBeatTimer > 0 {
		return time.Duration(*p.HeartBeatTimer) * time.Second
	}
	return current
}

func nwdafInfoPatch(info *gen.NwdafInfo) []gen.PatchItem {
	return []gen.PatchItem{{Op: gen.PatchOperationAdd, Path: "/nwdafInfo", Value: info}}
}
