// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package subscriptions

import (
	"context"
	"net/http"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
)

// PeerConsumer is the peer label of notifications in nwdaf_sbi_outbound_requests_total.
const PeerConsumer = "NWDAF_CONSUMER"

// HTTPNotifier posts Nnwdaf_EventsSubscription_Notify with the NWDAF's SBI client (TS 29.520
// Rel-18 callback "myNotification": POST {notificationURI}, body an array of
// NnwdafEventsSubscriptionNotification, answered 204).
type HTTPNotifier struct {
	Client *client.Client
}

// Notify sends one notification; status 0 with an error when no response arrived.
func (n HTTPNotifier) Notify(ctx context.Context, uri string, body []gen.NnwdafEventsSubscriptionNotification) (int, error) {
	resp, err := n.Client.Do(ctx, client.Request{
		Peer: PeerConsumer, Operation: "NnwdafEventsSubscriptionNotify", Method: http.MethodPost, URL: uri, Body: body,
	})
	if err != nil {
		return 0, err
	}
	return resp.Status, nil
}
