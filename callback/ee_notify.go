// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

// Event Exposure notification callbacks.

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/gin-gonic/gin"
)

// Callback paths; the last segment is the NWDAF's correlation ID. AMFEventsPath and SMFEventsPath
// equal EventsPath of the AMF and SMF kinds; they are kept for code that registers the typed
// handlers below.
const (
	AMFEventsPath = "/amf-events/:corrId"
	SMFEventsPath = "/smf-events/:corrId"
	// UPFEventsPath equals EventsPath of the UPF kind (Nupf_EventExposure notifications).
	UPFEventsPath = "/upf-events/:corrId"
	// SMFSliceEventsPath receives the slice-filtered SMF subscriptions of the slice load
	// collector (analytics/sliceload).
	SMFSliceEventsPath = "/smf-slice-events/:corrId"
)

// SliceSink counts slice-filtered SMF notifications; sliceload.Collector implements it.
type SliceSink interface {
	Notification(ctx context.Context, corrID string, n gen.NsmfEventExposureNotification) *gen.ProblemDetails
}

// SMFSliceEventNotify handles POST /nnwdaf-callback/v1/smf-slice-events/{corrId}. With no
// sink (SLICE_LOAD_LEVEL not configured) every notification is answered 404
// SUBSCRIPTION_NOT_FOUND, so that an SMF ends a subscription left from an earlier
// configuration instead of sending to it until it expires.
func SMFSliceEventNotify(sink SliceSink) gin.HandlerFunc {
	return func(c *gin.Context) {
		var n gen.NsmfEventExposureNotification
		if pd := sbi.ReadJSON(c, &n); pd != nil {
			problem.Abort(c, pd)
			return
		}
		if sink == nil {
			problem.Abort(c, problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "slice load is not provided"))
			return
		}
		reply(c, sink.Notification(c.Request.Context(), c.Param("corrId"), n))
	}
}

// EESink handles Event Exposure notifications; datacollection.Manager implements it. It and
// AMFEventNotify / SMFEventNotify are kept for code that registers the AMF and SMF callbacks itself
// (the ee-interop harness); the runtime registers EventNotify for every producer kind
// (RegisterEventExposure).
type EESink interface {
	AmfNotification(ctx context.Context, corrID string, raw []byte, n gen.AmfEventNotification) *gen.ProblemDetails
	SmfNotification(ctx context.Context, corrID string, raw []byte, n gen.NsmfEventExposureNotification) *gen.ProblemDetails
}

// AMFEventNotify handles POST /nnwdaf-callback/v1/amf-events/{corrId}: an AmfEventNotification
// (TS 29.518 §5.3.2.4, §6.2.5.2). Malformed bodies get 400 INVALID_MSG_FORMAT (sbi.ReadJSON);
// the rest is decided by the sink. 204 on success (TS 29.518 §5.3.2.4.1 step 2a).
func AMFEventNotify(sink EESink) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body datacollection.RawBody[gen.AmfEventNotification]
		if pd := sbi.ReadJSON(c, &body); pd != nil {
			problem.Abort(c, pd)
			return
		}
		reply(c, sink.AmfNotification(c.Request.Context(), c.Param("corrId"), body.Raw, body.Value))
	}
}

// SMFEventNotify handles POST /nnwdaf-callback/v1/smf-events/{corrId}: an
// NsmfEventExposureNotification (TS 29.508 §4.2.2), with the rules of AMFEventNotify.
func SMFEventNotify(sink EESink) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body datacollection.RawBody[gen.NsmfEventExposureNotification]
		if pd := sbi.ReadJSON(c, &body); pd != nil {
			problem.Abort(c, pd)
			return
		}
		reply(c, sink.SmfNotification(c.Request.Context(), c.Param("corrId"), body.Raw, body.Value))
	}
}

func reply(c *gin.Context, pd *gen.ProblemDetails) {
	if pd != nil {
		problem.Abort(c, pd)
		return
	}
	c.Status(http.StatusNoContent)
}

// EventSink handles the notifications of every producer kind; datacollection.Manager implements
// it. Notify decodes raw into the kind's notification type: an error means the body is not of
// that type, and the handler answers it as sbi.ReadJSON answers a body that does not decode.
type EventSink interface {
	Notify(ctx context.Context, kind store.Kind, corrID string, raw []byte) (*gen.ProblemDetails, error)
}

// EventsPath is the callback route of a producer kind: its catalogue segment, then the correlation
// ID ("/amf-events/:corrId").
func EventsPath(k eekind.Info) string { return "/" + k.Callback + "/:corrId" }

// EventNotify handles POST /nnwdaf-callback/v1/{segment}/{corrId} for one producer kind. The body
// is read as JSON (sbi.ReadJSON: 400 INVALID_MSG_FORMAT when empty or malformed, 413 when too
// large) and handed to the sink as received; a body the sink cannot decode into the kind's
// notification type is answered 400 INVALID_MSG_FORMAT (sbi.DecodeProblem). The rest is decided by
// the sink; 204 on success. For the AMF and SMF it answers as AMFEventNotify and SMFEventNotify.
func EventNotify(sink EventSink, kind store.Kind) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body datacollection.RawBody[json.RawMessage]
		if pd := sbi.ReadJSON(c, &body); pd != nil {
			problem.Abort(c, pd)
			return
		}
		pd, err := sink.Notify(c.Request.Context(), kind, c.Param("corrId"), body.Raw)
		if err != nil {
			problem.Abort(c, sbi.DecodeProblem(err))
			return
		}
		reply(c, pd)
	}
}

// RegisterEventExposure registers EventNotify for every producer kind of internal/eekind on g, the
// /nnwdaf-callback/v1 group. gin panics on a route registered twice or in conflict with another,
// so a conflicting registration stops the start-up instead of being ignored.
func RegisterEventExposure(g *gin.RouterGroup, sink EventSink) {
	for _, k := range eekind.All {
		g.POST(EventsPath(k), EventNotify(sink, k.Kind))
	}
}
