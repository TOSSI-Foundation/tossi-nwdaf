// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package producer

import (
	"context"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// Subscriptions keeps the Nnwdaf_EventsSubscription subscriptions of the engines' events
// and notifies them (analytics/subscriptions.Manager implements it). The producer
// validates a request and splits off the events no engine provides before calling it.
type Subscriptions interface {
	// CreateRaw stores a subscription from the request body as received and schedules its
	// reports. It returns the subscription ID and the representation to answer (with the
	// immediate report when evtReq.immRep asks, and failEventReports).
	CreateRaw(ctx context.Context, raw []byte) (string, gen.NnwdafEventsSubscription, *gen.ProblemDetails)
	// UpdateRaw replaces a subscription; 404 SUBSCRIPTION_NOT_FOUND when there is none.
	UpdateRaw(ctx context.Context, id string, raw []byte) (gen.NnwdafEventsSubscription, *gen.ProblemDetails)
	// Delete removes a subscription; 404 SUBSCRIPTION_NOT_FOUND when there is none.
	Delete(ctx context.Context, id string) *gen.ProblemDetails
}
