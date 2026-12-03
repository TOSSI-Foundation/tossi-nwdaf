// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package analytics is the boundary between the Nnwdaf services and the analytics
// engines. The services ask the registry whether an analytics event is supported: None
// when no engine is configured (every request is rejected), or the Set of configured
// engines (engine.go).
package analytics

import "github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"

// Registry tells the Nnwdaf services which analytics this NWDAF provides.
type Registry interface {
	// SupportsEvent reports whether the Nnwdaf_EventsSubscription event (TS 29.520
	// NwdafEvent) can be subscribed to.
	SupportsEvent(gen.NwdafEvent) bool
	// SupportsAnalytics reports whether the Nnwdaf_AnalyticsInfo analytics (TS 29.520
	// EventId, the "event-id" query parameter) can be requested.
	SupportsAnalytics(gen.EventId) bool
}

// None is the registry without engines (the default configuration): no analytics are
// supported.
type None struct{}

func (None) SupportsEvent(gen.NwdafEvent) bool  { return false }
func (None) SupportsAnalytics(gen.EventId) bool { return false }
