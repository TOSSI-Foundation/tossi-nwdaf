// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

// Namf_EventExposure (TS 29.518 §5.3; TS29518_Namf_EventExposure.yaml 1.3.1). Clause
// numbers are from the Rel-19 text, wire formats from the Rel-18 YAML.

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// AmfSubscriptionParams describes the subscription the NWDAF requests from one AMF.
type AmfSubscriptionParams struct {
	Events        []gen.AmfEvent
	AnyUE         bool
	Trigger       gen.AmfEventTrigger
	Expiry        time.Time // zero: no expiry requested
	NotifyURI     string    // the NWDAF's amf-events callback for this subscription
	CorrelationID string    // notifyCorrelationId, also the last path segment of NotifyURI
	NfID          string    // the NWDAF's NF instance ID
}

// AmfFeatureES3XX is Namf_EventExposure feature 4 (TS 29.518 Table 6.2.8-1): mandatory, and
// what EventExposure.do implements. The events the NWDAF uses need no other feature.
const AmfFeatureES3XX = 4

// AmfSubscriptionRequest builds the AmfCreateEventSubscription the NWDAF sends:
// subscription{eventList, eventNotifyUri, notifyCorrelationId, nfId, anyUE,
// options{trigger, expiry}, sourceNfType: NWDAF}, with supportedFeatures, which a consumer
// shall send when it creates the resource (TS 29.500 §6.6.2, TS 29.518 §6.2.8): ES3XX.
func AmfSubscriptionRequest(p AmfSubscriptionParams) gen.AmfCreateEventSubscription {
	source := gen.NFTypeNWDAF
	sub := gen.AmfEventSubscription{
		EventList:           p.Events,
		EventNotifyUri:      p.NotifyURI,
		NotifyCorrelationId: p.CorrelationID,
		NfId:                p.NfID,
		SourceNfType:        &source,
		Options:             &gen.AmfEventMode{Trigger: p.Trigger},
	}
	if p.AnyUE {
		anyUE := true
		sub.AnyUE = &anyUE
	}
	if !p.Expiry.IsZero() {
		expiry := p.Expiry.UTC().Truncate(time.Second)
		sub.Options.Expiry = &expiry
	}
	sf := features.Of(AmfFeatureES3XX).String()
	return gen.AmfCreateEventSubscription{Subscription: sub, SupportedFeatures: &sf}
}

// AmfCreated is the result of a successful Namf_EventExposure Subscribe.
type AmfCreated struct {
	URI string // resource URI: Location, or the subscriptionId resolved against the collection
	ID  string // subscriptionId as returned
	// Expiry is options.expiry of the returned subscription, as decided by the AMF; zero if
	// the AMF set none, in which case the subscription is valid without expiry (§5.3.2.2.2).
	Expiry  time.Time
	Reports []gen.AmfEventReport // immediate reports (reportList)
	Body    []byte               // the 201 body as received, kept for the immediate reports
	// Features negotiated: supportedFeatures of the 201, empty when absent (the TossiCore AMF
	// sends none).
	Features features.Set
	// Deviations of the response from TS 29.518 (counted by the caller).
	Deviations []interop.Deviation
}

// AmfSubscribe sends Namf_EventExposure Subscribe (POST {apiRoot}/namf-evts/v1/subscriptions,
// TS 29.518 §5.3.2.2.2). A non-2xx answer is returned as *client.StatusError.
// The TossiCore AMF answers 201 without Location and with a bare integer subscriptionId:
// the URI is then built from the collection URI.
func (e *EventExposure) AmfSubscribe(ctx context.Context, apiRoot string, req gen.AmfCreateEventSubscription) (*AmfCreated, error) {
	const op = "AmfEventExposureSubscribe"
	collection := strings.TrimRight(apiRoot, "/") + "/namf-evts/v1/subscriptions"
	x, err := e.do(ctx, client.Request{Peer: PeerAMF, Operation: op, Method: http.MethodPost, URL: collection, Body: req})
	if err != nil {
		return nil, err
	}
	resp, devs := x.resp, x.devs
	if err = resp.Err(PeerAMF, op); err != nil {
		return nil, withDeviations(err, devs)
	}
	// After a redirect, the collection that created the subscription is the target's.
	var created gen.AmfCreatedEventSubscription
	if err = resp.Decode(&created); err != nil {
		// Where to delete it, if the 201 says: a body that does not decode gives no ID.
		var uri string
		if u, _, uriErr := interop.ResourceURI(resp.Header.Get("Location"), "", x.url); uriErr == nil {
			uri = u
		}
		return nil, &UnusableCreatedError{URI: uri, Err: fmt.Errorf("%s %s: decode AmfCreatedEventSubscription: %w", PeerAMF, op, err)}
	}
	res := &AmfCreated{ID: created.SubscriptionId, Body: resp.Body}
	res.Deviations = append(devs, interop.SuccessDeviation(resp.Status, http.StatusCreated)...)
	uri, uriDevs, err := interop.ResourceURI(resp.Header.Get("Location"), created.SubscriptionId, x.url)
	if err != nil {
		return nil, &UnusableCreatedError{Err: fmt.Errorf("%s %s: %w", PeerAMF, op, err)}
	}
	res.URI, res.Deviations = uri, append(res.Deviations, uriDevs...)
	if created.Subscription.Options != nil && created.Subscription.Options.Expiry != nil {
		res.Expiry = *created.Subscription.Options.Expiry
	}
	if created.ReportList != nil {
		res.Reports = *created.ReportList
	}
	if created.SupportedFeatures != nil {
		if res.Features, err = features.Parse(*created.SupportedFeatures); err != nil {
			return nil, &UnusableCreatedError{URI: uri, Err: fmt.Errorf("%s %s: supportedFeatures: %w", PeerAMF, op, err)}
		}
	}
	return res, nil
}

// AmfRenew asks the AMF to extend the subscription to expiry (PATCH {uri} with
// [{"op": "replace", "path": "/options/expiry", "value": expiry}],
// application/json-patch+json; TS 29.518 §5.3.2.2.3). It returns the expiry the
// AMF decided, or the requested one if the response carries none, and the new resource URI
// after a 308.
func (e *EventExposure) AmfRenew(ctx context.Context, uri string, expiry time.Time) (Renewed, error) {
	const op = "AmfEventExposureModify"
	expiry = expiry.UTC().Truncate(time.Second)
	body := []gen.AmfUpdateEventOptionItem{{Op: gen.AmfUpdateEventOptionItemOpReplace, Path: "/options/expiry", Value: expiry}}
	x, err := e.do(ctx, client.Request{
		Peer: PeerAMF, Operation: op, Method: http.MethodPatch, URL: uri,
		ContentType: client.JSONPatch, Body: body,
	})
	if err != nil {
		return Renewed{}, err
	}
	res := Renewed{URI: x.moved, Deviations: x.devs}
	if err := x.resp.Err(PeerAMF, op); err != nil {
		return res, withDeviations(err, res.Deviations)
	}
	res.Deviations = append(res.Deviations, interop.SuccessDeviation(x.resp.Status, http.StatusOK)...)
	var updated gen.AmfUpdatedEventSubscription
	if err := x.resp.Decode(&updated); err != nil {
		return res, fmt.Errorf("%s %s: decode AmfUpdatedEventSubscription: %w", PeerAMF, op, err)
	}
	res.Expiry = expiry
	if updated.Subscription.Options != nil && updated.Subscription.Options.Expiry != nil {
		res.Expiry = *updated.Subscription.Options.Expiry
	}
	return res, nil
}

// AmfUnsubscribe sends Namf_EventExposure Unsubscribe (DELETE {uri}, TS 29.518 §5.3.2.3).
// 204 is the defined answer; the TossiCore AMF answers 200 with {}, a success counted as
// interop.UnexpectedSuccessCode. 404 means the subscription is already gone.
func (e *EventExposure) AmfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error) {
	const op = "AmfEventExposureUnsubscribe"
	x, err := e.do(ctx, client.Request{Peer: PeerAMF, Operation: op, Method: http.MethodDelete, URL: uri})
	if err != nil {
		return nil, err
	}
	resp, devs := x.resp, x.devs
	if resp.Status == http.StatusNotFound {
		return devs, nil
	}
	if err := resp.Err(PeerAMF, op); err != nil {
		return devs, withDeviations(err, devs)
	}
	return append(devs, interop.SuccessDeviation(resp.Status, http.StatusNoContent)...), nil
}

// DeviationError carries the deviations found in a failed response, so they are counted
// even when the request failed.
type DeviationError struct {
	Err        error
	Deviations []interop.Deviation
}

func (e *DeviationError) Error() string { return e.Err.Error() }
func (e *DeviationError) Unwrap() error { return e.Err }

func withDeviations(err error, devs []interop.Deviation) error {
	if len(devs) == 0 {
		return err
	}
	return &DeviationError{Err: err, Deviations: devs}
}
