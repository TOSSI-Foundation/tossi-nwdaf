// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

// Nsmf_EventExposure (TS 29.508 §4.2; TS29508_Nsmf_EventExposure.yaml 1.3.2). Clause and
// feature numbers are from the Rel-19 text (TS 29.508 V19.7.0); the Rel-18 feature
// numbering is not verified.

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// Nsmf_EventExposure features the NWDAF negotiates (TS 29.508 Table 5.8-1).
const (
	SmfFeaturePduSessionStatus  = 3  // PDU_SES_EST; PDU type and IP address in PDU_SES_REL
	SmfFeatureES3XX             = 6  // 307/308 handling, what EventExposure.do implements
	SmfFeatureServiceExperience = 17 // UPF information (upfInfo)
	SmfFeatureDnPerformance     = 18 // UPF information (upfInfo)
)

// SmfEventFeatures returns the features an event needs; the SMF provides the event's
// information if it supports any one of them (TS 29.508 §4.2.2.2 items 6, 13 and 20).
// An event without features needs no negotiation.
func SmfEventFeatures(ev gen.SmfEvent) []int {
	switch ev {
	case gen.SmfEventPDUSESEST, gen.SmfEventPDUSESREL:
		return []int{SmfFeaturePduSessionStatus}
	case gen.SmfEventUPFINFO:
		return []int{SmfFeatureServiceExperience, SmfFeatureDnPerformance}
	}
	return nil
}

// SmfSubscriptionParams describes the subscription the NWDAF requests from one SMF.
type SmfSubscriptionParams struct {
	Events          []gen.SmfEvent
	AnyUE           bool
	ImmediateReport bool
	Expiry          time.Time // zero: no expiry requested
	NotifyURI       string    // the NWDAF's smf-events callback for this subscription
	NotifID         string    // notifId, also the last path segment of NotifyURI
	NfID            string    // the NWDAF's NF instance ID
	// Snssai limits the subscription to the PDU sessions of one S-NSSAI (NsmfEventExposure
	// snssai; the slice load collector). nil: every slice (the data collection requests).
	Snssai *gen.Snssai
}

// SmfSubscriptionRequest builds the NsmfEventExposure the NWDAF sends: {anyUeInd, notifId,
// notifUri, eventSubs[{event}], ImmeRep, notifMethod: ON_EVENT_DETECTION, expiry, nfId},
// plus supportedFeatures holding ES3XX and every feature the requested events need (TS 29.500
// §6.6.2; without them PDU_SES_EST and UPF_INFO would lack the features that enable them).
func SmfSubscriptionRequest(p SmfSubscriptionParams) gen.NsmfEventExposure {
	method := gen.NsmfNotificationMethodONEVENTDETECTION
	req := gen.NsmfEventExposure{NotifId: p.NotifID, NotifUri: p.NotifyURI, NotifMethod: &method}
	numbers := []int{SmfFeatureES3XX}
	for _, ev := range p.Events {
		req.EventSubs = append(req.EventSubs, gen.NsmfEventSubscription{Event: ev})
		numbers = append(numbers, SmfEventFeatures(ev)...)
	}
	if p.AnyUE {
		anyUE := true
		req.AnyUeInd = &anyUE
	}
	if p.ImmediateReport {
		imm := true
		req.ImmeRep = &imm
	}
	if !p.Expiry.IsZero() {
		expiry := p.Expiry.UTC().Truncate(time.Second)
		req.Expiry = &expiry
	}
	if p.NfID != "" {
		id := p.NfID
		req.NfId = &id
	}
	if p.Snssai != nil {
		snssai := *p.Snssai
		req.Snssai = &snssai
	}
	sf := features.Of(numbers...).String()
	req.SupportedFeatures = &sf
	return req
}

// SmfCreated is the result of a successful Nsmf_EventExposure Subscribe.
type SmfCreated struct {
	URI string // resource URI: Location, or subId resolved against the collection
	ID  string // subId as returned
	// Expiry is the expiry the SMF selected (TS 29.508 §4.2.3.2: equal to or less than the
	// requested one); zero if the response carries none.
	Expiry time.Time
	// Features is the negotiated feature set (TS 29.500 §6.6.2): the supportedFeatures of
	// the response; a response without it supports no optional feature.
	Features features.Set
	// Unserved lists the requested events whose features were not negotiated: the SMF
	// will not provide their information.
	Unserved   []gen.SmfEvent
	Body       []byte // the 201 body as received
	Deviations []interop.Deviation
}

// SmfSubscribe sends Nsmf_EventExposure Subscribe (POST {apiRoot}/nsmf-event-exposure/v1/subscriptions,
// TS 29.508 §4.2.3.2). A non-2xx answer is returned as *client.StatusError; the TossiCore
// SMF answers 501 to every operation.
func (e *EventExposure) SmfSubscribe(ctx context.Context, apiRoot string, req gen.NsmfEventExposure) (*SmfCreated, error) {
	const op = "SmfEventExposureSubscribe"
	collection := strings.TrimRight(apiRoot, "/") + "/nsmf-event-exposure/v1/subscriptions"
	x, err := e.do(ctx, client.Request{Peer: PeerSMF, Operation: op, Method: http.MethodPost, URL: collection, Body: req})
	if err != nil {
		return nil, err
	}
	resp, devs := x.resp, x.devs
	if err = resp.Err(PeerSMF, op); err != nil {
		return nil, withDeviations(err, devs)
	}
	var created gen.NsmfEventExposure
	if err = resp.Decode(&created); err != nil {
		// Where to delete it, if the 201 says: a body that does not decode gives no ID.
		var uri string
		if u, _, uriErr := interop.ResourceURI(resp.Header.Get("Location"), "", x.url); uriErr == nil {
			uri = u
		}
		return nil, &UnusableCreatedError{URI: uri, Err: fmt.Errorf("%s %s: decode NsmfEventExposure: %w", PeerSMF, op, err)}
	}
	res := &SmfCreated{Body: resp.Body}
	if created.SubId != nil {
		res.ID = *created.SubId
	}
	res.Deviations = append(devs, interop.SuccessDeviation(resp.Status, http.StatusCreated)...)
	uri, uriDevs, err := interop.ResourceURI(resp.Header.Get("Location"), res.ID, x.url)
	if err != nil {
		return nil, &UnusableCreatedError{Err: fmt.Errorf("%s %s: %w", PeerSMF, op, err)}
	}
	res.URI, res.Deviations = uri, append(res.Deviations, uriDevs...)
	if created.Expiry != nil {
		res.Expiry = *created.Expiry
	}
	if created.SupportedFeatures != nil {
		if res.Features, err = features.Parse(*created.SupportedFeatures); err != nil {
			return nil, &UnusableCreatedError{URI: uri, Err: fmt.Errorf("%s %s: %w", PeerSMF, op, err)}
		}
	}
	for _, es := range req.EventSubs {
		need := SmfEventFeatures(es.Event)
		if len(need) > 0 && !slices.ContainsFunc(need, res.Features.Has) {
			res.Unserved = append(res.Unserved, es.Event)
		}
	}
	return res, nil
}

// SmfRenew replaces the subscription with req carrying a later expiry (PUT {uri},
// TS 29.508 §4.2.3.3). It returns the expiry the SMF selected, or
// the requested one if the response carries none (204 or no expiry), and the new resource URI
// after a 308.
func (e *EventExposure) SmfRenew(ctx context.Context, uri string, req gen.NsmfEventExposure) (Renewed, error) {
	const op = "SmfEventExposureModify"
	x, err := e.do(ctx, client.Request{Peer: PeerSMF, Operation: op, Method: http.MethodPut, URL: uri, Body: req})
	if err != nil {
		return Renewed{}, err
	}
	res := Renewed{URI: x.moved, Deviations: x.devs}
	if err := x.resp.Err(PeerSMF, op); err != nil {
		return res, withDeviations(err, res.Deviations)
	}
	res.Deviations = append(res.Deviations, interop.SuccessDeviation(x.resp.Status, http.StatusOK, http.StatusNoContent)...)
	var updated gen.NsmfEventExposure
	if err := x.resp.Decode(&updated); err != nil {
		return res, fmt.Errorf("%s %s: decode NsmfEventExposure: %w", PeerSMF, op, err)
	}
	switch {
	case updated.Expiry != nil:
		res.Expiry = *updated.Expiry
	case req.Expiry != nil:
		res.Expiry = *req.Expiry
	}
	return res, nil
}

// SmfUnsubscribe sends Nsmf_EventExposure Unsubscribe (DELETE {uri}, TS 29.508 §4.2.4.2):
// 204; 404 means the subscription is already gone.
func (e *EventExposure) SmfUnsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error) {
	const op = "SmfEventExposureUnsubscribe"
	x, err := e.do(ctx, client.Request{Peer: PeerSMF, Operation: op, Method: http.MethodDelete, URL: uri})
	if err != nil {
		return nil, err
	}
	resp, devs := x.resp, x.devs
	if resp.Status == http.StatusNotFound {
		return devs, nil
	}
	if err := resp.Err(PeerSMF, op); err != nil {
		return devs, withDeviations(err, devs)
	}
	return append(devs, interop.SuccessDeviation(resp.Status, http.StatusNoContent)...), nil
}

// SmfFetched is the result of reading an Nsmf_EventExposure subscription.
type SmfFetched struct {
	Subscription gen.NsmfEventExposure
	// URI is the subscription's new resource URI after a 308 Permanent Redirect, else "".
	URI        string
	Deviations []interop.Deviation
}

// SmfGet reads a subscription (GET {uri}, TS29508_Nsmf_EventExposure.yaml
// GetIndividualSubcription): 200 with the NsmfEventExposure. Any other answer, a 404 for a
// subscription the SMF no longer holds among them, is returned as *client.StatusError; the
// TossiCore SMF v4.3.3 answers 501. Restart recovery reads SMF subscriptions this way.
func (e *EventExposure) SmfGet(ctx context.Context, uri string) (SmfFetched, error) {
	const op = "SmfEventExposureGet"
	x, err := e.do(ctx, client.Request{Peer: PeerSMF, Operation: op, Method: http.MethodGet, URL: uri})
	if err != nil {
		return SmfFetched{}, err
	}
	res := SmfFetched{URI: x.moved, Deviations: x.devs}
	if err := x.resp.Err(PeerSMF, op); err != nil {
		return res, withDeviations(err, res.Deviations)
	}
	res.Deviations = append(res.Deviations, interop.SuccessDeviation(x.resp.Status, http.StatusOK)...)
	if err := x.resp.Decode(&res.Subscription); err != nil {
		return res, fmt.Errorf("%s %s: decode NsmfEventExposure: %w", PeerSMF, op, err)
	}
	return res, nil
}
