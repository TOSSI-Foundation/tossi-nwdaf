// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// The UPF kind: Nupf_EventExposure (TS 29.564 §5.2), USER_DATA_USAGE_MEASURES per PDU session,
// any UE, PERIODIC (the patched UPF's pkg/nupf). Renewal is a JSON Patch of the expiry; a
// subscription cannot be read back. A notification's items name the UE (ueIpv4Addr is
// mandatory in TS 29.564); each item becomes a report that keeps only the slice, the period and
// the counts, and nothing about the UE outlives the request (privacy rule:
// aggregates only).

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

type upfKind struct {
	meta eekind.Info
	cfg  UPFConfig
	ee   Producer
	nfID string
}

func (k *upfKind) info() eekind.Info { return k.meta }
func (k *upfKind) enabled() bool     { return k.cfg.Enabled }
func (k *upfKind) events() []string  { return []string{string(gen.USERDATAUSAGEMEASURES)} }

func (k *upfKind) request(sub store.Subscription, notifyURI string, now time.Time) gen.CreateEventSubscription {
	var expiry time.Time
	if k.cfg.RequestedExpiry > 0 {
		expiry = now.Add(k.cfg.RequestedExpiry)
	}
	return consumer.UpfSubscriptionRequest(consumer.UpfSubscriptionParams{
		Period: k.cfg.Period, Expiry: expiry, NotifyURI: notifyURI, CorrID: sub.CorrID, NfID: k.nfID,
	})
}

func (k *upfKind) subscribe(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) ([]byte, created, error) {
	req := k.request(sub, notifyURI, now)
	body, err := json.Marshal(req)
	if err != nil {
		body = nil
	}
	c, err := k.ee.UpfSubscribe(ctx, sub.ProducerAPIRoot, req)
	if err != nil {
		return body, created{}, err
	}
	return body, created{uri: c.URI, id: c.ID, expiry: c.Expiry, deviations: c.Deviations}, nil
}

// renew moves the expiry to now+requestedExpiry (the UPF caps it; without a requested expiry
// the UPF grants its maximum, which is asked for again).
func (k *upfKind) renew(ctx context.Context, sub store.Subscription, _ string, now time.Time) (consumer.Renewed, error) {
	ask := k.cfg.RequestedExpiry
	if ask <= 0 {
		ask = 24 * time.Hour
	}
	return k.ee.UpfRenew(ctx, sub.ResourceURI, now.Add(ask))
}

func (k *upfKind) unsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error) {
	return k.ee.UpfUnsubscribe(ctx, uri)
}

// decode reads a Nupf_EventExposure Notify body (NotificationData, TS29564_Nupf_EventExposure.yaml).
func (k *upfKind) decode(raw []byte) (notice, error) {
	var n gen.NupfNotificationData
	if err := interop.Decode(raw, &n); err != nil {
		return notice{}, err
	}
	return upfNotice(n)
}

// upfNotice: notificationItems is mandatory (minItems 1) and checked first; the correlation ID
// is correlationId. TS 29.564 makes it optional, but like the other kinds the NWDAF requires it
// to match the callback path (the UPF fork always sends it); its absence is answered 400.
func upfNotice(n gen.NupfNotificationData) (notice, error) {
	if len(n.NotificationItems) == 0 {
		return notice{missingIE: "/notificationItems"}, nil
	}
	out := notice{corrIDPointer: "/correlationId"}
	if n.CorrelationId != nil && *n.CorrelationId != "" {
		id := *n.CorrelationId
		out.corrID = &id
	}
	for i, it := range n.NotificationItems {
		r := report{event: string(it.EventType), at: it.TimeStamp}
		if it.EventType == gen.USERDATAUSAGEMEASURES {
			u, err := itemUsage(it)
			if err != nil {
				return notice{}, fmt.Errorf("notificationItems/%d: %w", i, err)
			}
			r.usage = u
		}
		out.reports = append(out.reports, r)
	}
	return out, nil
}

// itemUsage keeps the slice, the period, the volume measurement and the peak bit rates
// (throughputStatisticsMeasurement) of a session's report: the UE's address and identities are
// not copied.
func itemUsage(it gen.NotificationItem) (*Usage, error) {
	u := &Usage{At: it.TimeStamp}
	if it.StartTime != nil {
		u.Start = *it.StartTime
	}
	if it.Snssai != nil {
		s := *it.Snssai
		u.Slice = &s
	}
	if it.UserDataUsageMeasurements == nil {
		return u, nil
	}
	for _, m := range *it.UserDataUsageMeasurements {
		if ts := m.ThroughputStatisticsMeasurement; ts != nil && (ts.UlPeakThroughput != nil || ts.DlPeakThroughPut != nil) {
			for _, f := range []struct {
				s   *gen.BitRate
				dst *float64
			}{{ts.UlPeakThroughput, &u.ULPeakBps}, {ts.DlPeakThroughPut, &u.DLPeakBps}} {
				if f.s == nil {
					continue
				}
				b, err := bitRateBps(*f.s)
				if err != nil {
					return nil, err
				}
				*f.dst = max(*f.dst, b)
			}
			u.Peak = true
		}
		v := m.VolumeMeasurement
		if v == nil {
			continue
		}
		for _, f := range []struct {
			s   *gen.TrafficVolume
			dst *uint64
		}{{v.UlVolume, &u.ULBytes}, {v.DlVolume, &u.DLBytes}} {
			if f.s == nil {
				continue
			}
			b, err := trafficVolumeBytes(*f.s)
			if err != nil {
				return nil, err
			}
			*f.dst += b
		}
		for _, f := range []struct {
			n   *gen.Uint64
			dst *uint64
		}{{v.UlNbOfPackets, &u.ULPackets}, {v.DlNbOfPackets, &u.DLPackets}} {
			if f.n != nil && *f.n > 0 {
				*f.dst += uint64(*f.n)
			}
		}
	}
	return u, nil
}

// bitRateBps reads a TS 29.571 BitRate ("^\d+(\.\d+)? (bps|Kbps|Mbps|Gbps|Tbps)$").
func bitRateBps(s gen.BitRate) (float64, error) {
	num, unit, ok := strings.Cut(s, " ")
	scale := map[string]float64{"bps": 1, "Kbps": 1e3, "Mbps": 1e6, "Gbps": 1e9, "Tbps": 1e12}[unit]
	v, err := strconv.ParseFloat(num, 64)
	if !ok || scale == 0 || err != nil || v < 0 || math.IsInf(v, 0) {
		return 0, fmt.Errorf("BitRate %q", s)
	}
	return v * scale, nil
}

// trafficVolumeBytes reads a TS 29.571 TrafficVolume ("^\d+(\.\d+)? (B|kB|MB|GB|TB)$").
func trafficVolumeBytes(s gen.TrafficVolume) (uint64, error) {
	num, unit, ok := strings.Cut(s, " ")
	scale := map[string]float64{"B": 1, "kB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12}[unit]
	v, err := strconv.ParseFloat(num, 64)
	if !ok || scale == 0 || err != nil || v < 0 {
		return 0, fmt.Errorf("TrafficVolume %q", s)
	}
	return uint64(v * scale), nil
}
