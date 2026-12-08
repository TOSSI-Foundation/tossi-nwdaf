// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package producer

// Nnwdaf_EventsSubscription (TS 29.520 §4.2.2, §5.1; TS29520_Nnwdaf_EventsSubscription.yaml
// 1.3.3; clause numbers from the Rel-19 text, wire formats from the Rel-18 YAML).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// ReasonEventNotSupported is the invalidParams reason for an analytics event this NWDAF
// does not provide.
const ReasonEventNotSupported = "analytics event not supported by this NWDAF"

// SubscriptionRequest is a decoded NnwdafEventsSubscription request body, with what the
// generated type cannot tell: whether each eventSubscriptions[i].event was present.
type SubscriptionRequest struct {
	Body         gen.NnwdafEventsSubscription
	Raw          []byte // the body as received (the attributes present are checked)
	eventPresent []bool
}

// UnmarshalJSON decodes the body twice: into the generated type, and for the presence of
// each mandatory "event" (absent → MANDATORY_IE_MISSING, present but empty →
// MANDATORY_IE_INCORRECT).
func (r *SubscriptionRequest) UnmarshalJSON(b []byte) error {
	r.Raw = append([]byte(nil), b...)
	if err := json.Unmarshal(b, &r.Body); err != nil {
		return err
	}
	var presence struct {
		EventSubscriptions []struct {
			Event *json.RawMessage `json:"event"`
		} `json:"eventSubscriptions"`
	}
	if err := json.Unmarshal(b, &presence); err != nil {
		return err
	}
	r.eventPresent = make([]bool, len(presence.EventSubscriptions))
	for i, e := range presence.EventSubscriptions {
		r.eventPresent[i] = e.Event != nil // an explicit null counts as absent
	}
	return nil
}

// CreateSubscription handles Nnwdaf_EventsSubscription_Subscribe (POST /subscriptions,
// TS 29.520 §4.2.2.2.2). It returns the error to send; there always is one.
//   - The body is validated (validate).
//   - Events the registry does not support are rejected with 400 UNSPECIFIED_MSG_FAILURE
//     and one invalidParams entry per event: the value is valid, so not MANDATORY_IE_INCORRECT
//     (TS 29.500 Table 5.2.7.2-1 NOTE 2; 29.520 defines no "unsupported event" cause, and the
//     POST responses include no 501). With analytics.None that is every event.
func (p *Producer) CreateSubscription(req *SubscriptionRequest) *gen.ProblemDetails {
	if pd := validate(req); pd != nil {
		return pd
	}
	var unsupported []gen.InvalidParam
	for i, es := range req.Body.EventSubscriptions {
		if !p.registry.SupportsEvent(es.Event) {
			unsupported = append(unsupported, problem.Param(fmt.Sprintf("/eventSubscriptions/%d/event", i), ReasonEventNotSupported))
		}
	}
	if len(unsupported) > 0 {
		logger.ProducerLog.Debugf("Nnwdaf_EventsSubscription_Subscribe rejected: %d unsupported event(s)", len(unsupported))
		// A valid event value this NWDAF does not provide is not a semantically incorrect IE:
		// UNSPECIFIED_MSG_FAILURE (TS 29.500 V18.10.0 Table 5.2.7.2-1 NOTE 2); invalidParams
		// still names each event.
		return problem.New(http.StatusBadRequest, problem.UnspecifiedMsgFailure,
			"the requested analytics events are not supported by this NWDAF", unsupported...)
	}
	return notImplemented("creating an analytics subscription")
}

// Subscribe handles Nnwdaf_EventsSubscription_Subscribe (POST /subscriptions):
// with a subscription manager, a request with at least one event an engine provides is
// planned by the manager (analytics/subscriptions.Build: attributes it does not support are
// rejected, events without an engine reported in failEventReports) and answered 201 with
// Location; a request none of whose events is provided gets the answer of
// CreateSubscription. Without a manager it is CreateSubscription.
func (p *Producer) Subscribe(ctx context.Context, req *SubscriptionRequest) Answer {
	if pd := validate(req); pd != nil {
		return problemAnswer(pd)
	}
	provided := false
	for _, es := range req.Body.EventSubscriptions {
		provided = provided || p.engines.ByEvent(es.Event) != nil
	}
	if p.subs == nil || !provided {
		return problemAnswer(p.CreateSubscription(req))
	}
	id, created, pd := p.subs.CreateRaw(ctx, req.Raw)
	if pd != nil {
		return problemAnswer(pd)
	}
	return Answer{Status: http.StatusCreated, Body: created, Location: strings.TrimRight(p.subsRoot, "/") + "/" + id}
}

// Resubscribe handles PUT /subscriptions/{subscriptionId}: 200 with the updated
// representation, or 404 SUBSCRIPTION_NOT_FOUND. Without a manager it is
// UpdateSubscription.
func (p *Producer) Resubscribe(ctx context.Context, id string, req *SubscriptionRequest) Answer {
	if pd := validate(req); pd != nil {
		return problemAnswer(pd)
	}
	if p.subs == nil {
		return problemAnswer(p.UpdateSubscription(id, req))
	}
	updated, pd := p.subs.UpdateRaw(ctx, id, req.Raw)
	if pd != nil {
		return problemAnswer(pd)
	}
	return Answer{Status: http.StatusOK, Body: updated}
}

// Unsubscribe handles DELETE /subscriptions/{subscriptionId}: 204, or 404
// SUBSCRIPTION_NOT_FOUND. Without a manager it is DeleteSubscription.
func (p *Producer) Unsubscribe(ctx context.Context, id string) Answer {
	if p.subs == nil {
		return problemAnswer(p.DeleteSubscription(id))
	}
	if pd := p.subs.Delete(ctx, id); pd != nil {
		return problemAnswer(pd)
	}
	return Answer{Status: http.StatusNoContent}
}

// UpdateSubscription handles Nnwdaf_EventsSubscription_Subscribe for an existing
// subscription (PUT /subscriptions/{subscriptionId}, TS 29.520 §4.2.2.2.3). The body is
// validated first, as for POST; without a subscription manager no subscription can
// exist, so a valid request gets 404 SUBSCRIPTION_NOT_FOUND.
func (p *Producer) UpdateSubscription(subscriptionID string, req *SubscriptionRequest) *gen.ProblemDetails {
	if pd := validate(req); pd != nil {
		return pd
	}
	return subscriptionNotFound(subscriptionID)
}

// DeleteSubscription handles Nnwdaf_EventsSubscription_Unsubscribe (DELETE
// /subscriptions/{subscriptionId}, TS 29.520 §4.2.2.3): 404 SUBSCRIPTION_NOT_FOUND
// (without a subscription manager no subscription exists).
func (p *Producer) DeleteSubscription(subscriptionID string) *gen.ProblemDetails {
	return subscriptionNotFound(subscriptionID)
}

func subscriptionNotFound(id string) *gen.ProblemDetails {
	return problem.New(http.StatusNotFound, problem.SubscriptionNotFound,
		fmt.Sprintf("no Individual NWDAF Event Subscription %q", id))
}

// validate checks what TS 29.520 requires of an NnwdafEventsSubscription request body
// beyond JSON well-formedness (already checked by sbi.ReadJSON). Every invalidParams
// entry of the cause found first is reported (TS 29.500 Table 5.2.7.2-1, NOTE 1), in
// this order:
//  1. 400 INVALID_MSG_FORMAT: supportedFeatures not hexadecimal; excepRequs together with
//     exptAnaType, which the Rel-18 YAML schema forbids (EventSubscription "not: required:
//     [excepRequs, exptAnaType]"): a schema violation, not an incorrect IE value.
//  2. 400 MANDATORY_IE_MISSING: eventSubscriptions (YAML "required");
//     eventSubscriptions[i].event (YAML "required"); notificationURI, which the consumer
//     "shall" provide (§4.2.2.2.2); repetitionPeriod with notificationMethod PERIODIC
//     (§4.2.2.2.2).
//  3. 400 MANDATORY_IE_INCORRECT: an empty eventSubscriptions (YAML minItems 1); an
//     empty event; a notificationURI that is not an absolute http(s) URI.
//
// This structural check does not reject unknown attributes, nor enumeration values this
// NWDAF does not know (the YAML enumerations are extensible); the subscription plan
// (analytics/subscriptions.Build) then rejects every attribute it does not honour.
func validate(req *SubscriptionRequest) *gen.ProblemDetails {
	b := req.Body
	if b.SupportedFeatures != nil {
		if _, err := features.Parse(*b.SupportedFeatures); err != nil {
			return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "supportedFeatures is not hexadecimal",
				problem.Param("/supportedFeatures", "not hexadecimal"))
		}
	}

	var missing, incorrect, schema []gen.InvalidParam
	switch {
	case b.EventSubscriptions == nil:
		missing = append(missing, problem.Param("/eventSubscriptions", "missing"))
	case len(b.EventSubscriptions) == 0:
		incorrect = append(incorrect, problem.Param("/eventSubscriptions", "at least one event subscription is required"))
	}
	for i, es := range b.EventSubscriptions {
		at := fmt.Sprintf("/eventSubscriptions/%d", i)
		switch {
		case i < len(req.eventPresent) && !req.eventPresent[i]:
			missing = append(missing, problem.Param(at+"/event", "missing"))
		case strings.TrimSpace(string(es.Event)) == "":
			incorrect = append(incorrect, problem.Param(at+"/event", "empty"))
		}
		if es.NotificationMethod != nil && *es.NotificationMethod == gen.NotificationMethodPERIODIC && es.RepetitionPeriod == nil {
			missing = append(missing, problem.Param(at+"/repetitionPeriod", "required with notificationMethod PERIODIC"))
		}
		if es.ExcepRequs != nil && es.ExptAnaType != nil {
			schema = append(schema, problem.Param(at+"/excepRequs", "not allowed together with exptAnaType"),
				problem.Param(at+"/exptAnaType", "not allowed together with excepRequs"))
		}
	}
	switch {
	case b.NotificationURI == nil:
		missing = append(missing, problem.Param("/notificationURI", "missing"))
	case !absoluteHTTPURI(*b.NotificationURI):
		incorrect = append(incorrect, problem.Param("/notificationURI", "not an absolute http or https URI"))
	}

	switch {
	case len(schema) > 0:
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the body violates the TS 29.520 schema", schema...)
	case len(missing) > 0:
		return problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "mandatory IEs are missing", missing...)
	case len(incorrect) > 0:
		return problem.New(http.StatusBadRequest, problem.MandatoryIEIncorrect, "mandatory IEs are incorrect", incorrect...)
	}
	return nil
}

// absoluteHTTPURI reports whether s is an absolute http or https URI with a host: the
// NWDAF sends notifications there (TS 29.501 apiRoot schemes).
func absoluteHTTPURI(s string) bool {
	u, err := url.Parse(s)
	return err == nil && slices.Contains([]string{"http", "https"}, strings.ToLower(u.Scheme)) && u.Host != ""
}
