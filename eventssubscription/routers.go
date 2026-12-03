// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package eventssubscription routes the Nnwdaf_EventsSubscription service (TS 29.520 §5.1;
// TS29520_Nnwdaf_EventsSubscription.yaml 1.3.3) to package producer.
package eventssubscription

import (
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/gin-gonic/gin"
)

// API name and version (the service name in serviceNameList and in the NF profile).
const (
	API     = "nnwdaf-eventssubscription"
	Version = "v1"
)

// Resources served. The others of the API (/transfers, /transfers/{id})
// are not mounted, so they get 404 RESOURCE_URI_STRUCTURE_NOT_FOUND.
const (
	SubscriptionsPath = "/subscriptions"
	SubscriptionPath  = "/subscriptions/:subscriptionId"
)

// AddRoutes adds the Nnwdaf_EventsSubscription resources to g, the group of API/Version.
// Methods the YAML does not define on a resource get 405 with Allow from the engine.
func AddRoutes(g *gin.RouterGroup, p *producer.Producer) {
	g.POST(SubscriptionsPath, func(c *gin.Context) {
		var req producer.SubscriptionRequest
		if pd := readRequest(c, &req); pd != nil {
			problem.Abort(c, pd)
			return
		}
		analyticsinfo.Respond(c, p.Subscribe(c.Request.Context(), &req))
	})
	g.PUT(SubscriptionPath, func(c *gin.Context) {
		var req producer.SubscriptionRequest
		if pd := readRequest(c, &req); pd != nil {
			problem.Abort(c, pd)
			return
		}
		analyticsinfo.Respond(c, p.Resubscribe(c.Request.Context(), c.Param("subscriptionId"), &req))
	})
	g.DELETE(SubscriptionPath, func(c *gin.Context) {
		if pd := sbi.NoQueryParams(c); pd != nil {
			problem.Abort(c, pd)
			return
		}
		analyticsinfo.Respond(c, p.Unsubscribe(c.Request.Context(), c.Param("subscriptionId")))
	})
}

// readRequest checks that the operation got no query parameter (TS 29.500 §5.2.9) and
// decodes the NnwdafEventsSubscription body.
func readRequest(c *gin.Context, req *producer.SubscriptionRequest) *gen.ProblemDetails {
	if pd := sbi.NoQueryParams(c); pd != nil {
		return pd
	}
	return sbi.ReadJSON(c, req)
}
