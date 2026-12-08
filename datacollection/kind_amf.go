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
	"strings"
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

// amfReports returns each report's event type, timestamp and access states, and the S-NSSAI (or
// the TAI) and number of UEs of a UES_IN_AREA_REPORT for one S-NSSAI area (or for a tracking area
// list of one TAI).
func amfReports(rs []gen.AmfEventReport) []report {
	out := make([]report, 0, len(rs))
	for _, r := range rs {
		rep := report{event: string(r.Type), at: r.TimeStamp, states: amfStates(r)}
		if r.Type == gen.UESINAREAREPORT && r.NumberOfUes != nil && r.AreaList != nil && len(*r.AreaList) == 1 {
			area, n := (*r.AreaList)[0], *r.NumberOfUes
			switch p := area.PresenceInfo; {
			case area.SNssai != nil && p == nil:
				slice := *area.SNssai
				rep.slice, rep.ues = &slice, &n
			case area.SNssai == nil && p != nil && p.TrackingAreaList != nil && len(*p.TrackingAreaList) == 1:
				tai := (*p.TrackingAreaList)[0]
				rep.tai, rep.ues = &tai, &n
			}
		}
		if r.Type == gen.LOCATIONREPORT && r.Supi != nil && *r.Supi != "" && r.Location != nil {
			rep.cell = cellOf(*r.Supi, *r.Location)
		}
		out = append(out, rep)
	}
	return out
}

// cellOf returns the TAI and cell (NCGI, or ECGI) of a 3GPP location, nil without one. Only these
// are taken: timestamps, geographic information and the non-3GPP location are left in the body,
// which is dropped (data minimisation: the granularity the analytics needs, and no more).
func cellOf(supi string, loc gen.UserLocation) *cellReport {
	switch {
	case loc.NrLocation != nil && loc.NrLocation.Ncgi.NrCellId != "":
		nr := loc.NrLocation
		return &cellReport{supi: supi, tai: nr.Tai, cell: nr.Ncgi.PlmnId.Mcc + nr.Ncgi.PlmnId.Mnc + "-" + strings.ToLower(nr.Ncgi.NrCellId)}
	case loc.EutraLocation != nil && loc.EutraLocation.Ecgi.EutraCellId != "":
		eu := loc.EutraLocation
		return &cellReport{supi: supi, tai: eu.Tai, cell: eu.Ecgi.PlmnId.Mcc + eu.Ecgi.PlmnId.Mnc + "-e" + strings.ToLower(eu.Ecgi.EutraCellId)}
	}
	return nil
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
