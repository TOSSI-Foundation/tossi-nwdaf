// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

// Nupf_EventExposure (TS 29.564 §5.2; TS29564_Nupf_EventExposure.yaml): the NWDAF subscribes to
// USER_DATA_USAGE_MEASURES at PER_SESSION granularity, any UE, reported periodically (UPF fork,
// pkg/nupf). Renewal is a JSON Patch of /eventReportingMode/expiry.

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// UpfSubscriptionParams describes the subscription the NWDAF requests from one UPF.
type UpfSubscriptionParams struct {
	Period    time.Duration // repPeriod of the PERIODIC reports
	Expiry    time.Time     // zero: no expiry requested
	NotifyURI string        // the NWDAF's upf-events callback for this subscription
	CorrID    string        // notifyCorrelationId, also the last path segment of NotifyURI
	NfID      string        // the NWDAF's NF instance ID
}

// UpfSubscriptionRequest builds the CreateEventSubscription the NWDAF sends: {eventList:
// [{type: USER_DATA_USAGE_MEASURES, granularityOfMeasurement: PER_SESSION, measurementTypes:
// [VOLUME_MEASUREMENT, THROUGHPUT_MEASUREMENT]}], eventNotifyUri, notifyCorrelationId,
// eventReportingMode {trigger: PERIODIC, repPeriod, expiry}, nfId, anyUe: true}.
func UpfSubscriptionRequest(p UpfSubscriptionParams) gen.CreateEventSubscription {
	granularity := gen.PERSESSION
	types := []gen.MeasurementType{gen.VOLUMEMEASUREMENT, gen.THROUGHPUTMEASUREMENT}
	period := int(p.Period / time.Second)
	anyUE := true
	mode := gen.UpfEventMode{Trigger: gen.UpfEventTriggerPERIODIC, RepPeriod: &period}
	if !p.Expiry.IsZero() {
		expiry := p.Expiry.UTC().Truncate(time.Second)
		mode.Expiry = &expiry
	}
	return gen.CreateEventSubscription{Subscription: gen.UpfEventSubscription{
		EventList: []gen.UpfEvent{{
			Type: gen.USERDATAUSAGEMEASURES, GranularityOfMeasurement: &granularity, MeasurementTypes: &types,
		}},
		EventNotifyUri: p.NotifyURI, NotifyCorrelationId: p.CorrID, EventReportingMode: mode,
		NfId: p.NfID, AnyUe: &anyUE,
	}}
}

// UpfCreated is the result of a successful Nupf_EventExposure Subscribe.
type UpfCreated struct {
	URI string // resource URI: Location, or subscriptionId
	ID  string // the last path segment of URI
	// Expiry is the expiry the UPF granted (eventReportingMode.expiry); zero if none.
	Expiry     time.Time
	Body       []byte // the 201 body as received
	Deviations []interop.Deviation
}

// UpfSubscribe sends Nupf_EventExposure Subscribe (POST {apiRoot}/nupf-ee/v1/ee-subscriptions,
// TS 29.564 §5.2.2.2). A non-2xx answer is returned as *client.StatusError; a UPF without the
// service answers 404 on the collection, counted as unsupported.
func (e *EventExposure) UpfSubscribe(ctx context.Context, apiRoot string, req gen.CreateEventSubscription) (*UpfCreated, error) {
	const op = "UpfEventExposureSubscribe"
	collection := strings.TrimRight(apiRoot, "/") + "/nupf-ee/v1/ee-subscriptions"
	x, err := e.do(ctx, client.Request{Peer: PeerUPF, Operation: op, Method: http.MethodPost, URL: collection, Body: req})
	if err != nil {
		return nil, err
	}
	resp, devs := x.resp, x.devs
	if err = resp.Err(PeerUPF, op); err != nil {
		return nil, withDeviations(err, devs)
	}
	var created gen.CreatedEventSubscription
	if err = resp.Decode(&created); err != nil {
		var uri string
		if u, _, uriErr := interop.ResourceURI(resp.Header.Get("Location"), "", x.url); uriErr == nil {
			uri = u
		}
		return nil, &UnusableCreatedError{URI: uri, Err: fmt.Errorf("%s %s: decode CreatedEventSubscription: %w", PeerUPF, op, err)}
	}
	res := &UpfCreated{Body: resp.Body}
	res.Deviations = append(devs, interop.SuccessDeviation(resp.Status, http.StatusCreated)...)
	// subscriptionId is a URI (TS 29.564); the Location header is the resource as well.
	uri, uriDevs, err := interop.ResourceURI(resp.Header.Get("Location"), created.SubscriptionId, x.url)
	if err != nil {
		return nil, &UnusableCreatedError{Err: fmt.Errorf("%s %s: %w", PeerUPF, op, err)}
	}
	res.URI, res.Deviations = uri, append(res.Deviations, uriDevs...)
	res.ID = uri[strings.LastIndex(uri, "/")+1:]
	if created.Subscription.EventReportingMode.Expiry != nil {
		res.Expiry = *created.Subscription.EventReportingMode.Expiry
	}
	return res, nil
}

// UpfRenew moves the subscription's expiry (PATCH {uri} with a JSON Patch replacing
// /eventReportingMode/expiry, TS 29.564 §5.2.2.3). The UPF answers 204 (or 200 with a
// PatchResult); the requested expiry is returned, and the new resource URI after a 308.
func (e *EventExposure) UpfRenew(ctx context.Context, uri string, expiry time.Time) (Renewed, error) {
	const op = "UpfEventExposureModify"
	expiry = expiry.UTC().Truncate(time.Second)
	body := []gen.PatchItem{{Op: gen.PatchOperationReplace, Path: "/eventReportingMode/expiry", Value: expiry.Format(time.RFC3339)}}
	x, err := e.do(ctx, client.Request{
		Peer: PeerUPF, Operation: op, Method: http.MethodPatch, URL: uri,
		ContentType: client.JSONPatch, Body: body,
	})
	if err != nil {
		return Renewed{}, err
	}
	res := Renewed{URI: x.moved, Deviations: x.devs}
	if err := x.resp.Err(PeerUPF, op); err != nil {
		return res, withDeviations(err, res.Deviations)
	}
	res.Deviations = append(res.Deviations, interop.SuccessDeviation(x.resp.Status, http.StatusOK, http.StatusNoContent)...)
	res.Expiry = expiry
	return res, nil
}

// UpfUnsubscribe sends Nupf_EventExposure Unsubscribe (DELETE {uri}, TS 29.564 §5.2.2.4): 204;
// 404 means the subscription is already gone.
func (e *EventExposure) UpfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error) {
	const op = "UpfEventExposureUnsubscribe"
	x, err := e.do(ctx, client.Request{Peer: PeerUPF, Operation: op, Method: http.MethodDelete, URL: uri})
	if err != nil {
		return nil, err
	}
	resp, devs := x.resp, x.devs
	if resp.Status == http.StatusNotFound {
		return devs, nil
	}
	if err := resp.Err(PeerUPF, op); err != nil {
		return devs, withDeviations(err, devs)
	}
	return append(devs, interop.SuccessDeviation(resp.Status, http.StatusNoContent)...), nil
}
