// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package callback serves the notifications other NFs send to the NWDAF, under the
// NWDAF-chosen API "nnwdaf-callback".
package callback

import (
	"net/http"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/gin-gonic/gin"
)

// API and version of the NWDAF's callback URIs (NWDAF-chosen paths).
const (
	API     = "nnwdaf-callback"
	Version = "v1"
	// NFStatusNotifyPath receives NFStatusNotify from the NRF.
	NFStatusNotifyPath = "/nf-status-notify"
)

// StatusSink takes a valid NFStatusNotify; it must not block.
type StatusSink interface {
	Notify(gen.NotificationData) bool
}

// NFStatusNotify handles POST /nnwdaf-callback/v1/nf-status-notify (TS 29.510 §5.2.2.6.2,
// NotificationData). A valid notification is answered 204 at once and
// handled asynchronously: the TossiCore NRF fails the registering NF's NFRegister when a
// notification fails (the NRF's producer/nf_management.go), so
// this handler never waits for NRF requests or the inventory. Missing or malformed
// mandatory attributes are answered 400 with ProblemDetails (TS 29.500 §5.2.7.2).
func NFStatusNotify(sink StatusSink) gin.HandlerFunc {
	return func(c *gin.Context) {
		var n gen.NotificationData
		if pd := sbi.ReadJSON(c, &n); pd != nil {
			problem.Abort(c, pd)
			return
		}
		switch {
		case n.Event == "":
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "event is missing",
				problem.Param("/event", "missing")))
			return
		case n.NfInstanceUri == "":
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "nfInstanceUri is missing",
				problem.Param("/nfInstanceUri", "missing")))
			return
		}
		if _, err := interop.NfInstanceID(n.NfInstanceUri); err != nil {
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.MandatoryIEIncorrect,
				"nfInstanceUri is not an NRF NF instance URI", problem.Param("/nfInstanceUri", "not .../nnrf-nfm/v1/nf-instances/{id}")))
			return
		}
		switch n.Event {
		case gen.NFREGISTERED, gen.NFDEREGISTERED, gen.NFPROFILECHANGED:
		default:
			// NotificationEventType is extensible; events the NWDAF did not subscribe to
			// are accepted and ignored. A 400 would fail the
			// registering NF's NFRegister at the TossiCore NRF.
			logger.CallbackLog.Debugw("NFStatusNotify ignored", "event", n.Event)
			c.Status(http.StatusNoContent)
			return
		}
		sink.Notify(n)
		c.Status(http.StatusNoContent)
	}
}
