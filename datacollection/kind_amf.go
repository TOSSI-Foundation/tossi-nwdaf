// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// The AMF kind: Namf_EventExposure (TS 29.518 §5.3). Renewal is a PATCH of /options/expiry;
// the create response may carry immediate reports; a subscription cannot be read back (the
// service has no GET), so restart recovery replaces it.

import (
	"context"
	"encoding/json"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type amfKind struct {
	meta eekind.Info
	cfg  AMFConfig
	ee   Producer
	nfID string // the NWDAF's NF instance ID (nfId of the requests)
}

func (k *amfKind) info() eekind.Info { return k.meta }
func (k *amfKind) enabled() bool     { return k.cfg.Enabled }

func (k *amfKind) events() []string {
	out := make([]string, 0, len(k.cfg.Events))
	for _, ev := range k.cfg.Events {
		out = append(out, string(ev.Type))
	}
	return out
}

// request builds the subscription request, with expiry now+requestedExpiry (zero: none).
func (k *amfKind) request(sub store.Subscription, notifyURI string, now time.Time) (gen.AmfCreateEventSubscription, time.Time) {
	var expiry time.Time
	if k.cfg.RequestedExpiry > 0 {
		expiry = now.Add(k.cfg.RequestedExpiry)
	}
	return consumer.AmfSubscriptionRequest(consumer.AmfSubscriptionParams{
		Events: k.cfg.Events, AnyUE: k.cfg.AnyUE, Trigger: k.cfg.Trigger, Expiry: expiry,
		NotifyURI: notifyURI, CorrelationID: sub.CorrID, NfID: k.nfID,
	}), expiry
}

func (k *amfKind) subscribe(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) ([]byte, created, error) {
	req, _ := k.request(sub, notifyURI, now)
	body, err := json.Marshal(req)
	if err != nil {
		body = nil
	}
	c, err := k.ee.AmfSubscribe(ctx, sub.ProducerAPIRoot, req)
	if err != nil {
		return body, created{}, err
	}
	out := created{uri: c.URI, id: c.ID, expiry: c.Expiry, deviations: c.Deviations}
	if len(c.Reports) > 0 {
		out.immediate = &immediate{body: c.Body, reports: amfReports(c.Reports)}
	}
	return body, out, nil
}

func (k *amfKind) renew(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) (consumer.Renewed, error) {
	_, expiry := k.request(sub, notifyURI, now)
	return k.ee.AmfRenew(ctx, sub.ResourceURI, expiry)
}

func (k *amfKind) unsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error) {
	return k.ee.AmfUnsubscribe(ctx, uri)
}

// decode reads an AmfEventNotification (TS29518_Namf_EventExposure.yaml).
func (k *amfKind) decode(raw []byte) (notice, error) {
	var n gen.AmfEventNotification
	if err := interop.Decode(raw, &n); err != nil {
		return notice{}, err
	}
	return amfNotice(n), nil
}

// amfNotice reads a Namf_EventExposure Notify (TS 29.518 §5.3.2.4): the correlation ID is
// notifyCorrelationId, the reports reportList (absent: none).
func amfNotice(n gen.AmfEventNotification) notice {
	out := notice{corrID: n.NotifyCorrelationId, corrIDPointer: "/notifyCorrelationId"}
	if n.ReportList != nil {
		out.reports = amfReports(*n.ReportList)
	}
	return out
}

// amfReports returns each report's event type, timestamp and access states, and the S-NSSAI and
// number of UEs of a UES_IN_AREA_REPORT for one S-NSSAI area.
func amfReports(rs []gen.AmfEventReport) []report {
	out := make([]report, 0, len(rs))
	for _, r := range rs {
		rep := report{event: string(r.Type), at: r.TimeStamp, states: amfStates(r)}
		if r.Type == gen.UESINAREAREPORT && r.NumberOfUes != nil && r.AreaList != nil && len(*r.AreaList) == 1 &&
			(*r.AreaList)[0].SNssai != nil {
			slice, n := *(*r.AreaList)[0].SNssai, *r.NumberOfUes
			rep.slice, rep.ues = &slice, &n
		}
		out = append(out, rep)
	}
	return out
}

// amfStates returns the rmState (REGISTRATION_STATE_REPORT) or cmState
// (CONNECTIVITY_STATE_REPORT) of each access in an AMF report, nothing for other events.
func amfStates(r gen.AmfEventReport) []accessState {
	var out []accessState
	switch r.Type {
	case gen.REGISTRATIONSTATEREPORT:
		if r.RmInfoList != nil {
			for _, i := range *r.RmInfoList {
				out = append(out, accessState{string(i.AccessType), string(i.RmState)})
			}
		}
	case gen.CONNECTIVITYSTATEREPORT:
		if r.CmInfoList != nil {
			for _, i := range *r.CmInfoList {
				out = append(out, accessState{string(i.AccessType), string(i.CmState)})
			}
		}
	}
	return out
}
