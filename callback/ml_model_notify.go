// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

import (
	"context"
	"net/http"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodel"
	"github.com/gin-gonic/gin"
)

// MLModelNotifyPath receives Nnwdaf_MLModelProvision_Notify from the MTLF.
const MLModelNotifyPath = "/ml-model-notify/:corrId"

// MLModelSink receives the models notified (mlmodel.Client).
type MLModelSink interface {
	Notify(ctx context.Context, n mlmodel.NwdafMLModelProvNotif)
}

// MLModelNotify answers 204 at once and installs the models in the background (fetching an
// artefact must not hold the MTLF's request); a body without eventNotifs or subscriptionId is
// answered 400.
func MLModelNotify(sink MLModelSink) gin.HandlerFunc {
	return func(c *gin.Context) {
		var n mlmodel.NwdafMLModelProvNotif
		if pd := sbi.ReadJSON(c, &n); pd != nil {
			problem.Abort(c, pd)
			return
		}
		switch {
		case len(n.EventNotifs) == 0:
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "eventNotifs is missing",
				problem.Param("/eventNotifs", "missing")))
			return
		case n.SubscriptionID == "":
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "subscriptionId is missing",
				problem.Param("/subscriptionId", "missing")))
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			sink.Notify(ctx, n)
		}()
		c.Status(http.StatusNoContent)
	}
}
