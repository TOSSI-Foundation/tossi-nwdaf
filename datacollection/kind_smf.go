// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// The SMF kind: Nsmf_EventExposure (TS 29.508 §4.2). Renewal is a PUT of the whole subscription
// with the later expiry; a subscription can be read back (GET), so restart recovery keeps one the
// SMF still holds as this NWDAF would request it. Reports in the create response (ImmeRep, with
// dataCollection.smf.immediateReport) are counted like the AMF's immediate reports, in memory only
// (privacy rule: no raw UE-level payload at rest).

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

type smfKind struct {
	meta eekind.Info
	cfg  SMFConfig
	ee   Producer
	nfID string // the NWDAF's NF instance ID (nfId of the requests)
}

func (k *smfKind) info() eekind.Info { return k.meta }
func (k *smfKind) enabled() bool     { return k.cfg.Enabled }

func (k *smfKind) events() []string {
	out := make([]string, 0, len(k.cfg.Events))
	for _, ev := range k.cfg.Events {
		out = append(out, string(ev))
	}
	return out
}

// request builds the subscription request, with expiry now+requestedExpiry (zero: none).
func (k *smfKind) request(sub store.Subscription, notifyURI string, now time.Time) gen.NsmfEventExposure {
	var expiry time.Time
	if k.cfg.RequestedExpiry > 0 {
		expiry = now.Add(k.cfg.RequestedExpiry)
	}
	return consumer.SmfSubscriptionRequest(consumer.SmfSubscriptionParams{
		Events: k.cfg.Events, AnyUE: k.cfg.AnyUE, ImmediateReport: k.cfg.ImmediateReport, Expiry: expiry,
		NotifyURI: notifyURI, NotifID: sub.CorrID, NfID: k.nfID,
	})
}

func (k *smfKind) subscribe(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) ([]byte, created, error) {
	req := k.request(sub, notifyURI, now)
	body, err := json.Marshal(req)
	if err != nil {
		body = nil
	}
	c, err := k.ee.SmfSubscribe(ctx, sub.ProducerAPIRoot, req)
	if err != nil {
		return body, created{}, err
	}
	if len(c.Unserved) > 0 {
		logger.EeLog.Warnf("SMF %s did not negotiate the features of %v (supportedFeatures %q): it will not report them",
			sub.ProducerNfInstanceID, c.Unserved, c.Features)
	}
	out := created{uri: c.URI, id: c.ID, expiry: c.Expiry, deviations: c.Deviations, servedKnown: true}
	for _, ev := range c.Unserved {
		out.unserved = append(out.unserved, string(ev))
	}
	var answer gen.NsmfEventExposure
	if json.Unmarshal(c.Body, &answer) == nil && answer.EventNotifs != nil && len(*answer.EventNotifs) > 0 {
		out.immediate = &immediate{body: c.Body, reports: smfReports(*answer.EventNotifs)}
	}
	return body, out, nil
}

func (k *smfKind) renew(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) (consumer.Renewed, error) {
	return k.ee.SmfRenew(ctx, sub.ResourceURI, k.request(sub, notifyURI, now))
}

func (k *smfKind) unsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error) {
	return k.ee.SmfUnsubscribe(ctx, uri)
}

// read implements reader (GET; TS29508_Nsmf_EventExposure.yaml GetIndividualSubcription).
func (k *smfKind) read(ctx context.Context, uri string) (fetched, error) {
	got, err := k.ee.SmfGet(ctx, uri)
	return fetched{uri: got.URI, expiry: got.Subscription.Expiry, deviations: got.Deviations, subscription: got.Subscription}, err
}

// mismatch implements reader: notification URI and ID, UE scope and events.
func (k *smfKind) mismatch(f fetched, corrID, notifyURI string) string {
	got, _ := f.subscription.(gen.NsmfEventExposure)
	if got.NotifUri != notifyURI {
		return fmt.Sprintf("notifUri %q, not %q", got.NotifUri, notifyURI)
	}
	if got.NotifId != corrID {
		return fmt.Sprintf("notifId %q, not %q", got.NotifId, corrID)
	}
	if anyUE := got.AnyUeInd != nil && *got.AnyUeInd; anyUE != k.cfg.AnyUE {
		return fmt.Sprintf("anyUeInd %t, not %t", anyUE, k.cfg.AnyUE)
	}
	have := make([]string, 0, len(got.EventSubs))
	for _, es := range got.EventSubs {
		have = append(have, string(es.Event))
	}
	want := k.events()
	slices.Sort(have)
	slices.Sort(want)
	if !slices.Equal(slices.Compact(have), slices.Compact(want)) {
		return fmt.Sprintf("events %v, not %v", have, want)
	}
	return ""
}

// decode reads an NsmfEventExposureNotification (TS29508_Nsmf_EventExposure.yaml).
func (k *smfKind) decode(raw []byte) (notice, error) {
	var n gen.NsmfEventExposureNotification
	if err := interop.Decode(raw, &n); err != nil {
		return notice{}, err
	}
	return smfNotice(n), nil
}

// smfNotice reads an Nsmf_EventExposure Notify (TS 29.508 §4.2.2): eventNotifs is mandatory
// (YAML "required") and checked first; the correlation ID is notifId, absent when empty.
func smfNotice(n gen.NsmfEventExposureNotification) notice {
	if n.EventNotifs == nil {
		return notice{missingIE: "/eventNotifs"}
	}
	out := notice{corrIDPointer: "/notifId"}
	if n.NotifId != "" {
		id := n.NotifId
		out.corrID = &id
	}
	out.reports = smfReports(n.EventNotifs)
	return out
}

// smfReports reads the event reports of a notification or of a create response's eventNotifs.
func smfReports(evs []gen.NsmfEventNotification) []report {
	out := make([]report, 0, len(evs))
	for _, ev := range evs {
		r := report{event: string(ev.Event), at: ev.TimeStamp}
		if ev.Event == gen.SmfEventPDUSESEST {
			// Every PDU_SES_EST, also one lacking a field: the sink cannot deduplicate it and
			// withholds its window rather than miss it silently.
			s := &sessionReport{pduSeID: ev.PduSeId}
			if ev.Supi != nil {
				s.supi = *ev.Supi
			}
			if ev.Dnn != nil {
				s.dnn = *ev.Dnn
			}
			r.session = s
		}
		out = append(out, r)
	}
	return out
}

// unservedOf implements the optional servedReader: the events of a subscription read back that its
// negotiated supportedFeatures do not cover, and whether the features could be read.
func (k *smfKind) unservedOf(f fetched) ([]string, bool) {
	got, ok := f.subscription.(gen.NsmfEventExposure)
	if !ok {
		return nil, false
	}
	var have features.Set
	if got.SupportedFeatures != nil {
		var err error
		if have, err = features.Parse(*got.SupportedFeatures); err != nil {
			return nil, false
		}
	}
	var out []string
	for _, es := range got.EventSubs {
		if need := consumer.SmfEventFeatures(es.Event); len(need) > 0 && !slices.ContainsFunc(need, have.Has) {
			out = append(out, string(es.Event))
		}
	}
	return out, true
}
