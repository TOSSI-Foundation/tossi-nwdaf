// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

// Nnrf_NFDiscovery (TS 29.510 §5.3.2.2): the NWDAF discovers the AMF and SMF instances
// that expose the Event Exposure services it consumes.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// EventExposureService is the Event Exposure service the NWDAF consumes from each producer
// NF type, from the producer kinds of internal/eekind.
var EventExposureService = eekind.Services()

// LoadOnlyService gives, for each NF type followed for status and load only
// (dataCollection.nrfLoad.nfTypes), the service whose endpoint is taken as the instance's API
// root. The NWDAF consumes none of these services; the root only maps the NF's pods to its
// instance for resource metrics. Each is a service every TossiCore release of the NF registers.
var LoadOnlyService = map[gen.NFType]gen.ServiceName{
	gen.NFTypeAUSF: gen.ServiceNameNausfAuth,
	gen.NFTypeUDM:  gen.ServiceNameNudmSdm,
	gen.NFTypeUDR:  gen.ServiceNameNudrDr,
	gen.NFTypePCF:  gen.ServiceNameNpcfAmPolicyControl,
	gen.NFTypeNSSF: gen.ServiceNameNnssfNsselection,
}

// DiscoveryResult is the outcome of one NFDiscover request.
type DiscoveryResult struct {
	Profiles []gen.NrfDiscNFProfile
	// ValidityPeriod is how long the result may be cached, in seconds (TossiCore: 100).
	ValidityPeriod int
}

// Discover sends NFDiscover for producers of targetType that offer service (GET
// /nf-instances?target-nf-type&requester-nf-type&requester-nf-instance-id&service-names,
// TS 29.510 §5.3.2.2.2 and Table 6.2.3.2.3.1-1). The NRF may return instances in any
// status; callers keep only REGISTERED ones.
func (n *NRF) Discover(ctx context.Context, targetType gen.NFType, service gen.ServiceName, requesterID string) (*DiscoveryResult, error) {
	return n.DiscoverAs(ctx, targetType, gen.NFTypeNWDAF, service, requesterID)
}

// DiscoverAs is Discover for a requester of another NF type (requester-nf-type), as a
// consumer of the NWDAF discovers it (nwdafctl).
func (n *NRF) DiscoverAs(ctx context.Context, targetType, requesterType gen.NFType, service gen.ServiceName,
	requesterID string,
) (*DiscoveryResult, error) {
	const op = "NFDiscover"
	q := url.Values{}
	q.Set("target-nf-type", string(targetType))
	q.Set("requester-nf-type", string(requesterType))
	if requesterID != "" {
		q.Set("requester-nf-instance-id", requesterID)
	}
	if service != "" {
		q.Set("service-names", string(service))
	}
	resp, err := n.client.Do(ctx, client.Request{
		Peer: peerNRF, Operation: op, Method: http.MethodGet, URL: n.discURL + "/nf-instances?" + q.Encode(),
	})
	if err != nil {
		return nil, err
	}
	if err := resp.Err(peerNRF, op); err != nil {
		return nil, err
	}
	var sr gen.SearchResult
	if err := resp.Decode(&sr); err != nil {
		return nil, fmt.Errorf("%s %s: decode SearchResult: %w", peerNRF, op, err)
	}
	if !hasNfInstances(resp.Body) {
		// nfInstances is required (TS 29.510 SearchResult). An answer without it says nothing
		// about the producers, so it must not count as "none registered".
		return nil, fmt.Errorf("%s %s: HTTP %d without a SearchResult (no nfInstances)", peerNRF, op, resp.Status)
	}
	return &DiscoveryResult{Profiles: sr.NfInstances, ValidityPeriod: sr.ValidityPeriod}, nil
}

// hasNfInstances says whether a SearchResult body has the nfInstances attribute, also as an
// explicit null (an empty result, as the TossiCore NRF may encode it) or with another letter case
// (interop.Decode matches keys case-insensitively).
func hasNfInstances(body []byte) bool {
	var attrs map[string]json.RawMessage
	if json.Unmarshal(body, &attrs) != nil {
		return false
	}
	for k := range attrs {
		if strings.EqualFold(k, "nfInstances") {
			return true
		}
	}
	return false
}

// ServiceAPIRoot returns the apiRoot of service in a discovered profile (TS 29.501 §4.4.1:
// {scheme}://{authority}/{apiPrefix}). It uses the service entry's scheme with its FQDN
// or first IPv4 endpoint and port, and falls back to the profile's FQDN or first IPv4
// address. The port defaults to the scheme's. See ServiceEndpoint for the
// TossiCore form of apiPrefix.
func ServiceAPIRoot(p gen.NrfDiscNFProfile, service gen.ServiceName) (string, error) {
	root, _, err := ServiceEndpoint(p, service)
	return root, err
}

// ServiceEndpoint is ServiceAPIRoot, with the tolerated deviations of the profile's service
// entry (interop.AbsoluteAPIPrefix, interop.APIPrefixAuthorityMismatch) for the caller to
// count.
//
// TS 29.510 defines apiPrefix as path segments, but the TossiCore AMF and SMF register the whole
// apiRoot there ("https://amf:29518"), and the SMF profile has no other port. An apiPrefix
// with a URI scheme is therefore taken as the apiRoot,
// but only an http(s) URI with a host and no userinfo, query or fragment, whose scheme is the
// service's scheme when that is given (another scheme would change the transport security); any
// other apiPrefix with a scheme is an error, never a path. An authority that differs from the
// entry's fqdn or ipEndPoints is used as given and reported as a deviation. A path-style
// apiPrefix is appended to the authority, its slashes normalised; one with '?' or '#' is an
// error.
func ServiceEndpoint(p gen.NrfDiscNFProfile, service gen.ServiceName) (string, []interop.Deviation, error) {
	var svc *gen.NrfDiscNFService
	if p.NfServiceList != nil {
		// A map: take the lowest serviceInstanceId offering the service, so that repeated
		// discoveries pick the same entry.
		for _, id := range slices.Sorted(maps.Keys(*p.NfServiceList)) {
			if s := (*p.NfServiceList)[id]; s.ServiceName == service {
				svc = &s
				break
			}
		}
	}
	// nfServices is deprecated in TS 29.510 Rel-18 in favour of nfServiceList, which is read
	// first, but the TossiCore NRF v3.1.2 still returns nfServices too.
	legacy := p.NfServices //nolint:staticcheck // SA1019: needed for TossiCore interoperability
	if svc == nil && legacy != nil {
		for _, s := range *legacy {
			if s.ServiceName == service {
				svc = &s
				break
			}
		}
	}
	if svc == nil {
		return "", nil, fmt.Errorf("NF instance %s offers no %s service", p.NfInstanceId, service)
	}
	prefix := ""
	if svc.ApiPrefix != nil {
		prefix = *svc.ApiPrefix
	}
	if u, absolute, err := parseAPIPrefix(prefix); err != nil {
		return "", nil, fmt.Errorf("NF instance %s, %s: %w", p.NfInstanceId, service, err)
	} else if absolute {
		if svc.Scheme != "" && string(svc.Scheme) != u.Scheme {
			return "", nil, fmt.Errorf("NF instance %s, %s: apiPrefix %q has scheme %s, but the service's scheme is %s",
				p.NfInstanceId, service, prefix, u.Scheme, svc.Scheme)
		}
		devs := []interop.Deviation{interop.AbsoluteAPIPrefix}
		if !authorityListed(u, svc) {
			devs = append(devs, interop.APIPrefixAuthorityMismatch)
		}
		return u.Scheme + "://" + u.Host + strings.TrimRight(u.EscapedPath(), "/"), devs, nil
	}
	scheme := string(svc.Scheme)
	if scheme == "" {
		scheme = "http"
	}
	host, port := "", 0
	if svc.Fqdn != nil && *svc.Fqdn != "" {
		host = *svc.Fqdn
	}
	if svc.IpEndPoints != nil {
		for _, ep := range *svc.IpEndPoints {
			if host == "" && ep.Ipv4Address != nil && *ep.Ipv4Address != "" {
				host = *ep.Ipv4Address
			}
			if port == 0 && ep.Port != nil {
				port = *ep.Port
			}
		}
	}
	if host == "" && p.Fqdn != nil && *p.Fqdn != "" {
		host = *p.Fqdn
	}
	if host == "" && p.Ipv4Addresses != nil && len(*p.Ipv4Addresses) > 0 {
		host = (*p.Ipv4Addresses)[0]
	}
	if host == "" {
		return "", nil, fmt.Errorf("NF instance %s: no address for %s", p.NfInstanceId, service)
	}
	authority := host
	if port != 0 {
		authority = net.JoinHostPort(host, strconv.Itoa(port))
	}
	root := scheme + "://" + authority
	var segments []string
	for _, s := range strings.Split(prefix, "/") {
		if s != "" {
			segments = append(segments, s)
		}
	}
	if len(segments) > 0 {
		root += "/" + strings.Join(segments, "/")
	}
	return root, nil, nil
}

// parseAPIPrefix tells an apiPrefix that is a whole apiRoot (absolute, the TossiCore form) from a
// path-style one (TS 29.510), and refuses either form when it cannot be used: an absolute one
// that is not an http(s) URI with a host and nothing but a path after it, a path-style one with
// a query or fragment.
func parseAPIPrefix(prefix string) (*url.URL, bool, error) {
	if prefix == "" {
		return nil, false, nil
	}
	u, err := url.Parse(prefix)
	if err != nil {
		return nil, false, fmt.Errorf("apiPrefix %q: %w", prefix, err)
	}
	if u.Scheme == "" {
		if strings.ContainsAny(prefix, "?#") {
			return nil, false, fmt.Errorf("apiPrefix %q: a query or fragment is not allowed", prefix)
		}
		return nil, false, nil
	}
	switch {
	case u.Scheme != "http" && u.Scheme != "https":
		err = fmt.Errorf("scheme %q is not http or https", u.Scheme)
	case u.Opaque != "":
		err = errors.New("not a hierarchical URI")
	case u.Hostname() == "":
		err = errors.New("no host")
	case u.User != nil:
		err = errors.New("userinfo is not allowed")
	case strings.ContainsAny(prefix, "?#"):
		err = errors.New("a query or fragment is not allowed")
	}
	if err != nil {
		return nil, true, fmt.Errorf("apiPrefix %q is an absolute URI but not a usable apiRoot: %w", prefix, err)
	}
	return u, true, nil
}

// authorityListed says whether the authority of an absolute apiPrefix agrees with the service
// entry's fqdn and ipEndPoints, where the entry gives them: its host is the fqdn or one of the
// IPv4 endpoints, and its port (or the scheme's) one of the endpoint ports.
func authorityListed(u *url.URL, svc *gen.NrfDiscNFService) bool {
	var hosts []string
	var ports []int
	if svc.Fqdn != nil && *svc.Fqdn != "" {
		hosts = append(hosts, *svc.Fqdn)
	}
	if svc.IpEndPoints != nil {
		for _, ep := range *svc.IpEndPoints {
			if ep.Ipv4Address != nil && *ep.Ipv4Address != "" {
				hosts = append(hosts, *ep.Ipv4Address)
			}
			if ep.Port != nil {
				ports = append(ports, *ep.Port)
			}
		}
	}
	if len(hosts) > 0 && !slices.ContainsFunc(hosts, func(h string) bool { return strings.EqualFold(h, u.Hostname()) }) {
		return false
	}
	port := 80
	if u.Scheme == "https" {
		port = 443
	}
	if p, err := strconv.Atoi(u.Port()); err == nil {
		port = p // url.Parse accepts digits only; an empty port keeps the scheme's
	}
	return len(ports) == 0 || slices.Contains(ports, port)
}

// DiscoveryProfile converts an NF profile (from NFProfileRetrieval) to the discovery
// form, so that one function derives API roots from both sources.
func DiscoveryProfile(p *gen.NFProfile) (gen.NrfDiscNFProfile, error) {
	var d gen.NrfDiscNFProfile
	b, err := json.Marshal(p)
	if err != nil {
		return d, err
	}
	err = json.Unmarshal(b, &d)
	return d, err
}
