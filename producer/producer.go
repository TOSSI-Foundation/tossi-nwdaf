// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package producer implements the Nnwdaf services the NWDAF provides (TS 29.520):
// Nnwdaf_EventsSubscription and Nnwdaf_AnalyticsInfo. The HTTP routes are in packages
// eventssubscription and analyticsinfo.
//
// Without engines (analytics.None) every request is validated and then rejected. With
// engines (NewWithEngines) the analytics they provide are computed (AnalyticsInfo) and
// subscribed to (EventsSubscription, through Subscriptions); every other analytics is
// still rejected in the same way.
package producer

import (
	"net/http"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

// Defaults of Options.
const (
	DefaultWindow           = 5 * time.Minute
	DefaultInstantTolerance = 2 * time.Minute
)

// Producer serves the Nnwdaf services.
type Producer struct {
	registry analytics.Registry
	engines  *analytics.Set // nil: no analytics engine (analytics requests are rejected)
	subs     Subscriptions  // nil: no subscription manager (subscriptions are rejected)
	subsRoot string         // .../nnwdaf-eventssubscription/v1/subscriptions, for Location
	clock    clock.Clock
	window   time.Duration
	instant  time.Duration
	recorder Recorder
	accuracy accuracy.Tallier // nil: no analytics accuracy information
}

// Recorder counts analytics requests by event and result (metrics.Metrics implements it).
type Recorder interface {
	ObserveAnalyticsRequest(event, result string)
}

// Options configures NewWithEngines.
type Options struct {
	Engines       *analytics.Set
	Subscriptions Subscriptions
	// SubscriptionsURI is the absolute URI of the subscriptions collection; a created
	// subscription's Location is SubscriptionsURI/{subscriptionId}.
	SubscriptionsURI string
	Clock            clock.Clock
	// DefaultWindow is the analytics target period of a request without startTs and endTs:
	// the most recent DefaultWindow. InstantTolerance serves a request for
	// one instant (startTs == endTs) from the samples that long before it.
	DefaultWindow    time.Duration
	InstantTolerance time.Duration
	Recorder         Recorder
	// Accuracy is the source of the analytics accuracy information (event-filter accuReq).
	Accuracy accuracy.Tallier
}

// New returns a Producer that asks registry which analytics are supported, without
// engines: every analytics request is rejected.
func New(registry analytics.Registry) *Producer {
	if registry == nil {
		registry = analytics.None{}
	}
	return &Producer{registry: registry, clock: clock.Real{}, window: DefaultWindow, instant: DefaultInstantTolerance}
}

// NewWithEngines returns a Producer serving the analytics of o.Engines. With no
// engine it behaves as New(analytics.None{}).
func NewWithEngines(o Options) *Producer {
	p := New(analytics.None{})
	if o.Engines != nil {
		p.registry, p.engines = o.Engines, o.Engines
	}
	p.subs, p.recorder, p.subsRoot, p.accuracy = o.Subscriptions, o.Recorder, o.SubscriptionsURI, o.Accuracy
	if o.Clock != nil {
		p.clock = o.Clock
	}
	if o.DefaultWindow > 0 {
		p.window = o.DefaultWindow
	}
	if o.InstantTolerance > 0 {
		p.instant = o.InstantTolerance
	}
	return p
}

// SetSubscriptionsURI changes the collection URI of Location (the port is known only at bind
// time in tests).
func (p *Producer) SetSubscriptionsURI(uri string) { p.subsRoot = uri }

func (p *Producer) observe(event, result string) {
	if p.recorder != nil {
		p.recorder.ObserveAnalyticsRequest(event, result)
	}
}

// notImplemented answers a request whose analytics the registry claims to support but that
// no engine or subscription manager was given to serve (a wiring fault, not a configuration
// the NWDAF builds). analytics.None never gets here.
func notImplemented(what string) *gen.ProblemDetails {
	return problem.New(http.StatusInternalServerError, problem.SystemFailure,
		what+" is not implemented in this phase")
}
