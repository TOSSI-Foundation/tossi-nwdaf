// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package analyticsinfo routes the Nnwdaf_AnalyticsInfo service (TS 29.520 §5.2;
// TS29520_Nnwdaf_AnalyticsInfo.yaml 1.3.5) to package producer.
package analyticsinfo

import (
	"encoding/json"
	"net/http"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/gin-gonic/gin"
)

// API name and version (the service name in serviceNameList and in the NF profile).
const (
	API     = "nnwdaf-analyticsinfo"
	Version = "v1"
)

// AnalyticsPath is the resource served. /context is not mounted, so it gets
// 404 RESOURCE_URI_STRUCTURE_NOT_FOUND.
const AnalyticsPath = "/analytics"

// AddRoutes adds the Nnwdaf_AnalyticsInfo resources to g, the group of API/Version.
func AddRoutes(g *gin.RouterGroup, p *producer.Producer) {
	g.GET(AnalyticsPath, func(c *gin.Context) {
		Respond(c, p.Analytics(c.Request.URL.RawQuery))
	})
}

// Respond writes a producer answer: its ProblemDetails, 204 without a body, or the status
// with the body as application/json (and Location when set).
func Respond(c *gin.Context, a producer.Answer) {
	switch {
	case a.Problem != nil:
		problem.Abort(c, a.Problem)
		return
	case a.Body == nil:
		c.Status(a.Status)
		return
	}
	b, err := json.Marshal(a.Body)
	if err != nil {
		problem.Abort(c, problem.New(http.StatusInternalServerError, problem.SystemFailure, "response encoding: "+err.Error()))
		return
	}
	if a.Location != "" {
		c.Header("Location", a.Location)
	}
	c.Data(a.Status, "application/json", b)
}
