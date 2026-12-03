// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

// NFStatusSubscribe and NFStatusUnsubscribe (TS 29.510 §5.2.2.5, §5.2.2.7): the NWDAF
// subscribes to the registration events of each producer NF type.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// StatusSubscription is a created NRF status subscription.
type StatusSubscription struct {
	URI string // resource URI, from Location or (TossiCore) the subscriptionId
	ID  string
	// ValidityTime is when the NRF ends the subscription; zero if it set none (the
	// TossiCore NRF ignores and echoes the requested value).
	ValidityTime time.Time
	Deviations   []interop.Deviation
}

// StatusSubscriptionRequest builds the SubscriptionData for the producers of one NF type:
// notifications for every registration event of the NF instances offering its Event
// Exposure service, from the NWDAF nwdafID, to notifyURI. The condition is a
// ServiceNameCond, the same filter as discovery: the TossiCore NRF v3.1.2 refuses an
// NfTypeCond with 400, because its decoder (its OpenAPI library) finds {"nfType": ...} to
// match NfTypeCond, NfGroupCond and NfGroupListCond.
func StatusSubscriptionRequest(nfType gen.NFType, notifyURI, nwdafID string, validity time.Time) (gen.SubscriptionData, error) {
	service, ok := EventExposureService[nfType]
	if !ok {
		return gen.SubscriptionData{}, fmt.Errorf("no Event Exposure service known for NF type %s", nfType)
	}
	var cond gen.SubscrCond
	if err := cond.FromServiceNameCond(gen.ServiceNameCond{ServiceName: service}); err != nil {
		return gen.SubscriptionData{}, err
	}
	reqType := gen.NFTypeNWDAF
	events := []gen.NotificationEventType{
		gen.NFREGISTERED, gen.NFDEREGISTERED, gen.NFPROFILECHANGED,
	}
	sub := gen.SubscriptionData{
		NfStatusNotificationUri: notifyURI,
		ReqNfType:               &reqType,
		ReqNotifEvents:          &events,
		SubscrCond:              &cond,
	}
	if nwdafID != "" {
		id := nwdafID
		sub.ReqNfInstanceId = &id
	}
	if !validity.IsZero() {
		v := validity.UTC()
		sub.ValidityTime = &v
	}
	return sub, nil
}

// SubscribeStatus sends NFStatusSubscribe (POST /subscriptions, TS 29.510 §5.2.2.5.2).
func (n *NRF) SubscribeStatus(ctx context.Context, sub gen.SubscriptionData) (*StatusSubscription, error) {
	const op = "NFStatusSubscribe"
	collection := n.apiURL + "/subscriptions"
	resp, err := n.client.Do(ctx, client.Request{Peer: peerNRF, Operation: op, Method: http.MethodPost, URL: collection, Body: sub})
	if err != nil {
		return nil, err
	}
	if err = resp.Err(peerNRF, op); err != nil {
		return nil, err
	}
	var created gen.SubscriptionData
	if err = resp.Decode(&created); err != nil {
		return nil, fmt.Errorf("%s %s: decode SubscriptionData: %w", peerNRF, op, err)
	}
	res := &StatusSubscription{Deviations: interop.SuccessDeviation(resp.Status, http.StatusCreated)}
	if created.SubscriptionId != nil {
		res.ID = *created.SubscriptionId
	}
	uri, devs, err := interop.ResourceURI(resp.Header.Get("Location"), res.ID, collection)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", peerNRF, op, err)
	}
	res.URI, res.Deviations = uri, append(res.Deviations, devs...)
	if created.ValidityTime != nil {
		res.ValidityTime = *created.ValidityTime
	}
	return res, nil
}

// UnsubscribeStatus sends NFStatusUnsubscribe (DELETE /subscriptions/{subscriptionID},
// TS 29.510 §5.2.2.7.2). A subscription the NRF no longer knows (404) is already gone.
func (n *NRF) UnsubscribeStatus(ctx context.Context, uri string) error {
	const op = "NFStatusUnsubscribe"
	resp, err := n.client.Do(ctx, client.Request{Peer: peerNRF, Operation: op, Method: http.MethodDelete, URL: uri})
	if err != nil {
		return err
	}
	if resp.Status == http.StatusNotFound {
		return nil
	}
	return resp.Err(peerNRF, op)
}

// IsNotFound reports whether err is the NRF's "no such NF instance".
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }
