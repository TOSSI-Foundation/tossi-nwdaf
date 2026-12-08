// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package consumer holds the NWDAF's clients of other NFs' services, named after the
// TossiCore convention (omec-project/amf/consumer). This file covers Nnrf_NFManagement
// (TS 29.510 §5.2.2): NFRegister, NFUpdate, NFDeregister and NFProfileRetrieval.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// PeerNRF is the NRF's peer label in metrics and errors.
const PeerNRF = peerNRF

const (
	peerNRF = "NRF"
	// suggestedHeartBeatTimer is only a proposal; the NRF decides (TS 29.510 §5.2.2.2).
	suggestedHeartBeatTimer = 60
)

// apiFullVersions are the Rel-18 API versions the NWDAF implements (TS 29.520 V18.15.0
// OpenAPI files; see api/3gpp/rel-18/PROVENANCE.md).
var apiFullVersions = map[string]string{
	string(gen.ServiceNameNnwdafEventssubscription): "1.3.3",
	string(gen.ServiceNameNnwdafAnalyticsinfo):      "1.3.5",
	// TS29520_Nnwdaf_MLModelMonitor.yaml info.version (the pinned Rel-18 file).
	string(gen.ServiceNameNnwdafMlmodelmonitor): "1.0.2",
}

// serviceInstanceSuffix gives each served API a stable serviceInstanceId.
var serviceInstanceSuffix = map[string]string{
	string(gen.ServiceNameNnwdafEventssubscription): "-evts",
	string(gen.ServiceNameNnwdafAnalyticsinfo):      "-ana",
	string(gen.ServiceNameNnwdafMlmodelmonitor):     "-mlmon",
}

// ErrNotFound reports that the NRF does not know the NF instance (HTTP 404).
var ErrNotFound = errors.New("NF instance not found in the NRF")

// BuildNFProfile returns the NWDAF's NF profile: nfType NWDAF, the served
// Nnwdaf services in nfServiceList (nfServices is deprecated, TS 29.510), plmnList (so the
// TossiCore NRF does not fall back to the webconsole), the advertised address as fqdn or
// ipv4Addresses, and nwdafInfo with servingNfTypeList. eventIds / nwdafEvents are omitted
// when no analytics engine is configured (both have minItems 1). Each Nnwdaf service carries
// supportedFeatures.
func BuildNFProfile(c *factory.Configuration) gen.NFProfile {
	name := c.NwdafName
	timer := suggestedHeartBeatTimer
	plmns := make([]gen.PlmnId, 0, len(c.PlmnList))
	for _, p := range c.PlmnList {
		plmns = append(plmns, gen.PlmnId{Mcc: p.Mcc, Mnc: p.Mnc})
	}

	addr := c.ResolvedRegisterAddr
	isIP := net.ParseIP(addr) != nil
	port := c.Sbi.Port
	tcp := gen.NnrfNFManagementTransportProtocolTCP
	endpoint := gen.IpEndPoint{Port: &port, Transport: &tcp}
	if isIP {
		endpoint.Ipv4Address = &addr
	}

	// The analytics provided: nwdafEvents for Nnwdaf_EventsSubscription, eventIds
	// for Nnwdaf_AnalyticsInfo (they differ for slice load, TS 29.520 Rel-18).
	var events []gen.NwdafEvent
	var ids []gen.EventId
	if c.Analytics != nil {
		for _, e := range c.Analytics.Engines {
			ev, id := AnalyticsIDs(e)
			events, ids = append(events, ev), append(ids, id)
		}
	}
	// The features supported, per API (TS 29.500 V18.10.0 clause 6.6.2: "a NF instance should
	// register all the features it supports to the NRF"): the same sets the services negotiate,
	// AbnormalBehaviour (EventsSubscription 5, AnalyticsInfo 6) only with ABNORMAL_BEHAVIOUR
	// configured.
	esFeatures := analytics.FeaturesFor(events...)
	serviceFeatures := map[string]string{
		string(gen.ServiceNameNnwdafEventssubscription): esFeatures.String(),
		string(gen.ServiceNameNnwdafAnalyticsinfo):      analytics.InfoNumbering(esFeatures).String(),
	}

	services := make(map[string]gen.NFService, len(c.ServiceNameList)+1)
	// Nnwdaf_MLModelMonitor is advertised exactly when it is served (factory.MLModelMonitorProvided):
	// TS 29.510 V18.8.0 clause 6.1.6.3.11 names it "nnwdaf-mlmodelmonitor"; the TossiCore NRF v3.1.2
	// accepts it (its ServiceName enum is closed but lists it) and discovers it by service-names.
	// It carries no supportedFeatures (none are negotiated on it).
	names := append([]string(nil), c.ServiceNameList...)
	if factory.MLModelMonitorProvided(c) {
		names = append(names, string(gen.ServiceNameNnwdafMlmodelmonitor))
	}
	for _, svc := range names {
		id := c.ResolvedNfInstanceId + serviceInstanceSuffix[svc]
		s := gen.NFService{
			ServiceInstanceId: id,
			ServiceName:       gen.ServiceName(svc),
			Versions:          []gen.NFServiceVersion{{ApiVersionInUri: "v1", ApiFullVersion: apiFullVersions[svc]}},
			Scheme:            gen.UriScheme(c.Sbi.Scheme),
			NfServiceStatus:   gen.NFServiceStatusREGISTERED,
			IpEndPoints:       &[]gen.IpEndPoint{endpoint},
		}
		if !isIP {
			fqdn := addr
			s.Fqdn = &fqdn
		}
		if f := serviceFeatures[svc]; f != "" {
			s.SupportedFeatures = &f
		}
		services[id] = s
	}

	nfTypes := make([]gen.NFType, 0, len(c.NwdafInfo.ServingNfTypeList))
	for _, t := range c.NwdafInfo.ServingNfTypeList {
		nfTypes = append(nfTypes, gen.NFType(t))
	}

	p := gen.NFProfile{
		NfInstanceId:   c.ResolvedNfInstanceId,
		NfInstanceName: &name,
		NfType:         gen.NFTypeNWDAF,
		NfStatus:       gen.NFStatusREGISTERED,
		HeartBeatTimer: &timer,
		PlmnList:       &plmns,
		NfServiceList:  &services,
		NwdafInfo:      &gen.NwdafInfo{ServingNfTypeList: &nfTypes},
	}
	if len(events) > 0 {
		p.NwdafInfo.NwdafEvents, p.NwdafInfo.EventIds = &events, &ids
	}
	if isIP {
		p.Ipv4Addresses = &[]gen.Ipv4Addr{addr}
	} else {
		fqdn := addr
		p.Fqdn = &fqdn
	}
	return p
}

// NRF calls the Nnrf_NFManagement API of one NRF.
type NRF struct {
	client  *client.Client
	apiURL  string // {nrfUri}/nnrf-nfm/v1
	discURL string // {nrfUri}/nnrf-disc/v1
}

// NewNRF returns an NRF client for nrfURI (e.g. https://nrf:29510).
func NewNRF(nrfURI string, c *client.Client) *NRF {
	base := strings.TrimRight(nrfURI, "/")
	return &NRF{client: c, apiURL: base + "/nnrf-nfm/v1", discURL: base + "/nnrf-disc/v1"}
}

// RegisterResult is the outcome of NFRegister.
type RegisterResult struct {
	Profile *gen.NFProfile // the profile as stored by the NRF (nil if the body was empty)
	// Created is true for 201 (new registration) and false for 200, which the NRF uses
	// when it replaces an existing profile, e.g. after an NWDAF restart with the same ID.
	Created    bool
	Deviations []interop.Deviation
}

func (n *NRF) instanceURL(id string) string {
	return n.apiURL + "/nf-instances/" + url.PathEscape(id)
}

// Register sends NFRegister (PUT /nf-instances/{nfInstanceId}, TS 29.510 §5.2.2.2).
func (n *NRF) Register(ctx context.Context, profile gen.NFProfile) (*RegisterResult, error) {
	const op = "NFRegister"
	resp, err := n.client.Do(ctx, client.Request{
		Peer: peerNRF, Operation: op, Method: http.MethodPut, URL: n.instanceURL(profile.NfInstanceId), Body: profile,
	})
	if err != nil {
		return nil, err
	}
	if err := resp.Err(peerNRF, op); err != nil {
		return nil, err
	}
	res := &RegisterResult{Created: resp.Status == http.StatusCreated}
	res.Deviations = interop.SuccessDeviation(resp.Status, http.StatusCreated, http.StatusOK)
	if res.Created && resp.Header.Get("Location") == "" {
		res.Deviations = append(res.Deviations, interop.MissingLocation)
	}
	if len(resp.Body) > 0 {
		var stored gen.NFProfile
		if err := resp.Decode(&stored); err != nil {
			return nil, fmt.Errorf("%s %s: decode profile: %w", peerNRF, op, err)
		}
		res.Profile = &stored
	}
	return res, nil
}

// Update sends NFUpdate with a JSON Patch (PATCH /nf-instances/{nfInstanceId},
// TS 29.510 §5.2.2.3). It returns the updated profile for 200, nil for 204, and
// ErrNotFound when the NRF no longer knows the instance.
func (n *NRF) Update(ctx context.Context, id string, patch []gen.PatchItem) (*gen.NFProfile, error) {
	const op = "NFUpdate"
	resp, err := n.client.Do(ctx, client.Request{
		Peer: peerNRF, Operation: op, Method: http.MethodPatch, URL: n.instanceURL(id),
		ContentType: client.JSONPatch, Body: patch,
	})
	if err != nil {
		return nil, err
	}
	if resp.Status == http.StatusNotFound {
		return nil, fmt.Errorf("%s %s: %w", peerNRF, op, ErrNotFound)
	}
	if err := resp.Err(peerNRF, op); err != nil {
		return nil, err
	}
	if resp.Status == http.StatusNoContent || len(resp.Body) == 0 {
		return nil, nil
	}
	var updated gen.NFProfile
	if err := resp.Decode(&updated); err != nil {
		return nil, fmt.Errorf("%s %s: decode profile: %w", peerNRF, op, err)
	}
	return &updated, nil
}

// Deregister sends NFDeregister (DELETE /nf-instances/{nfInstanceId}, TS 29.510 §5.2.2.4).
// ErrNotFound is returned when the NRF did not know the instance.
func (n *NRF) Deregister(ctx context.Context, id string) error {
	const op = "NFDeregister"
	resp, err := n.client.Do(ctx, client.Request{Peer: peerNRF, Operation: op, Method: http.MethodDelete, URL: n.instanceURL(id)})
	if err != nil {
		return err
	}
	if resp.Status == http.StatusNotFound {
		return fmt.Errorf("%s %s: %w", peerNRF, op, ErrNotFound)
	}
	return resp.Err(peerNRF, op)
}

// GetProfile sends NFProfileRetrieval for an absolute nfInstanceUri as found in an
// NFStatusNotify (GET /nf-instances/{nfInstanceId}, TS 29.510 §5.2.2.9).
func (n *NRF) GetProfile(ctx context.Context, nfInstanceURI string) (*gen.NFProfile, error) {
	const op = "NFProfileRetrieval"
	if _, err := interop.NfInstanceID(nfInstanceURI); err != nil {
		return nil, err
	}
	resp, err := n.client.Do(ctx, client.Request{Peer: peerNRF, Operation: op, Method: http.MethodGet, URL: nfInstanceURI})
	if err != nil {
		return nil, err
	}
	if resp.Status == http.StatusNotFound {
		return nil, fmt.Errorf("%s %s: %w", peerNRF, op, ErrNotFound)
	}
	if err := resp.Err(peerNRF, op); err != nil {
		return nil, err
	}
	var p gen.NFProfile
	if err := resp.Decode(&p); err != nil {
		return nil, fmt.Errorf("%s %s: decode profile: %w", peerNRF, op, err)
	}
	return &p, nil
}

// AnalyticsIDs maps a configured engine name (factory Analytics.Engines) to its
// Nnwdaf_EventsSubscription event and Nnwdaf_AnalyticsInfo event ID.
func AnalyticsIDs(engine string) (gen.NwdafEvent, gen.EventId) {
	if engine == string(gen.NwdafEventSLICELOADLEVEL) {
		return gen.NwdafEventSLICELOADLEVEL, gen.EventIdLOADLEVELINFORMATION
	}
	return gen.NwdafEvent(engine), gen.EventId(engine)
}
