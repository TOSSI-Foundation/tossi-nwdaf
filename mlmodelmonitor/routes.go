// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mlmodelmonitor

import (
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/gin-gonic/gin"
)

// AddRoutes mounts the subscriptions of Nnwdaf_MLModelMonitor.
func AddRoutes(g *gin.RouterGroup, s *Service) {
	g.POST(SubscriptionsPath, func(c *gin.Context) {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "unreadable body"))
			return
		}
		_, loc, body, pd := s.Create(raw)
		if pd != nil {
			problem.Abort(c, pd)
			return
		}
		c.Header("Location", loc)
		c.JSON(http.StatusCreated, body)
	})
	g.PUT(SubscriptionsPath+"/:id", func(c *gin.Context) {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "unreadable body"))
			return
		}
		body, pd := s.Update(c.Param("id"), raw)
		if pd != nil {
			problem.Abort(c, pd)
			return
		}
		c.JSON(http.StatusOK, body)
	})
	g.DELETE(SubscriptionsPath+"/:id", func(c *gin.Context) {
		if pd := s.Delete(c.Param("id")); pd != nil {
			problem.Abort(c, pd)
			return
		}
		c.Status(http.StatusNoContent)
	})
}

// HTTPNotifier posts MLModelMonitorNotify with the SBI client.
type HTTPNotifier struct{ Client *client.Client }

// NotifyMonitor implements Notifier: 204 (or 200) is accepted.
func (n HTTPNotifier) NotifyMonitor(ctx context.Context, uri string, body MLModelMonitorNotify) error {
	resp, err := n.Client.Do(ctx, client.Request{
		Peer: "mtlf", Operation: "MLModelMonitor_Notify", Method: http.MethodPost, URL: uri, Body: body,
	})
	if err != nil {
		return err
	}
	if resp.Status != http.StatusNoContent && resp.Status != http.StatusOK {
		return fmt.Errorf("status %d", resp.Status)
	}
	return nil
}
