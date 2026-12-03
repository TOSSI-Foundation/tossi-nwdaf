// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package interop holds the rules the NWDAF applies to SBI responses and notifications
// so that it works with 3GPP-conformant peers and with the TossiCore network functions,
// which deviate from 3GPP in the following ways:
//
//   - the NRF returns NF profiles with Go field names ("NfInstanceId") and explicit
//     nulls, because the OpenAPI library's models.NFProfile has no JSON tags
//     (nrf/producer/nf_management.go:505-509);
//   - NRF status notifications never carry nfProfile, although TS 29.510 requires it for
//     NF_REGISTERED and NF_PROFILE_CHANGED (nrf/producer/nf_management.go:860-863);
//   - NRF subscription IDs are UUIDs with hyphens, which the TS 29.510 pattern forbids
//     (nrf/context/management_data.go:332-340);
//   - the NRF answers NFStatusSubscribe, and the AMF answers Namf_EventExposure create,
//     with 201 but no Location header; the AMF subscriptionId is a bare integer, not a URI
//     (nrf/producer/nf_management.go:249, amf/producer/event_exposure.go:28, :61);
//   - the AMF answers DELETE with 200 and "{}" instead of 204
//     (amf/eventexposure/api_individual_subscription_document.go:43-44);
//   - the SMF answers every Nsmf_EventExposure operation with 501
//     (smf/eventexposure/routers.go:94-96).
//
// The functions are pure, so the NRF client and the event exposure consumers share one
// tested implementation.
package interop

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// Decode reads an inbound JSON body leniently. Unknown attributes are ignored, as
// TS 29.500 §6.6.2 requires; keys match case-insensitively (encoding/json behaviour), so
// TossiCore's Go-field-name profiles decode; explicit nulls leave attributes absent.
// Inbound data from peers is never rejected on schema grounds.
func Decode(body []byte, v any) error {
	return json.Unmarshal(body, v)
}

// Deviation names a departure from 3GPP that the NWDAF tolerated. Callers count them
// (metric nwdaf_sbi_peer_deviation_total) rather than failing.
type Deviation string

// Recorder counts tolerated deviations by peer NF type and kind (implemented by the
// metrics package as nwdaf_sbi_peer_deviation_total{peer,kind}).
type Recorder interface {
	ObservePeerDeviation(peer, kind string)
}

// Record counts the deviations found in one message received from peer: each kind once,
// however often it was reported for that message. Every message counts again, so a
// deviation the peer repeats in each response grows the counter with each response. A
// nil Recorder records nothing.
func Record(r Recorder, peer string, devs []Deviation) {
	if r == nil {
		return
	}
	seen := make(map[Deviation]bool, len(devs))
	for _, d := range devs {
		if !seen[d] {
			seen[d] = true
			r.ObservePeerDeviation(peer, string(d))
		}
	}
}

const (
	// MissingLocation: a 201 Created response without a Location header.
	MissingLocation Deviation = "missing-location"
	// RelativeResourceID: the created resource's identifier in the body is not an
	// absolute URI and had to be resolved against the collection URI.
	RelativeResourceID Deviation = "relative-resource-id"
	// UnexpectedSuccessCode: a 2xx status other than the ones the API defines.
	UnexpectedSuccessCode Deviation = "unexpected-success-code"
	// MissingNfProfile: an NF_REGISTERED notification without nfProfile or
	// completeNfProfile, or an NF_PROFILE_CHANGED one without any of nfProfile,
	// profileChanges or completeNfProfile.
	MissingNfProfile Deviation = "missing-nf-profile"
	// ProblemMediaType: an error response whose ProblemDetails body is sent as
	// application/json instead of application/problem+json (TS 29.500 §5.2.7.2); the
	// TossiCore AMF and SMF do this.
	ProblemMediaType Deviation = "problem-media-type"
	// AbsoluteAPIPrefix: an NF service's apiPrefix holds the whole apiRoot
	// ("https://amf:29518"), not the path segments of TS 29.510; the TossiCore AMF and SMF do
	// this.
	AbsoluteAPIPrefix Deviation = "absolute-api-prefix"
	// APIPrefixAuthorityMismatch: the host or port of an absolute apiPrefix is not the
	// service's fqdn or one of its ipEndPoints. The apiPrefix is used as given.
	APIPrefixAuthorityMismatch Deviation = "api-prefix-authority-mismatch"
)

// ResourceURI returns the URI of a resource created by POST. It prefers the Location
// header (TS 29.501 §4.4; every 201 in the APIs the NWDAF consumes defines it) and
// otherwise falls back to the identifier returned in the body, resolved against the
// collection URI. A relative Location is resolved against the collection URI too.
func ResourceURI(location, bodyID, collectionURI string) (string, []Deviation, error) {
	base, err := url.Parse(collectionURI)
	if err != nil || base.Scheme == "" || base.Host == "" {
		return "", nil, fmt.Errorf("collection URI %q is not absolute", collectionURI)
	}
	if location != "" {
		loc, err := url.Parse(location)
		if err != nil {
			return "", nil, fmt.Errorf("location header %q: %w", location, err)
		}
		return base.ResolveReference(loc).String(), nil, nil
	}

	devs := []Deviation{MissingLocation}
	if bodyID == "" {
		return "", devs, errors.New("201 response has neither a Location header nor a resource identifier")
	}
	if u, err := url.Parse(bodyID); err == nil && u.Scheme != "" && u.Host != "" {
		return bodyID, devs, nil
	}
	devs = append(devs, RelativeResourceID)
	return strings.TrimRight(collectionURI, "/") + "/" + url.PathEscape(bodyID), devs, nil
}

// Outcome classifies an HTTP status for the retry logic.
type Outcome int

const (
	Success     Outcome = iota // any 2xx (TS 29.500 Table 5.2.7.1-1, NOTE 2)
	Redirect                   // 3xx: follow per TS 29.500 §6.10.9 (not used by TossiCore)
	Retryable                  // 429, 500, 502, 503, 504: try again with back-off
	Unsupported                // 501, 405: the peer does not implement the operation
	Rejected                   // other 4xx/5xx: not retried with back-off (datacollection: after retry.unsupportedRetry)
)

func (o Outcome) String() string {
	return [...]string{"success", "redirect", "retryable", "unsupported", "rejected"}[o]
}

// Classify maps a status code to an Outcome.
func Classify(status int) Outcome {
	switch {
	case status >= 200 && status < 300:
		return Success
	case status >= 300 && status < 400:
		return Redirect
	case status == http.StatusNotImplemented, status == http.StatusMethodNotAllowed:
		return Unsupported
	case status == http.StatusTooManyRequests, status == http.StatusInternalServerError,
		status == http.StatusBadGateway, status == http.StatusServiceUnavailable,
		status == http.StatusGatewayTimeout:
		return Retryable
	default:
		return Rejected
	}
}

// SuccessDeviation reports UnexpectedSuccessCode when a 2xx status is not one the API
// defines for the operation. The response is still treated as success: TS 29.500
// Table 5.2.7.1-1 NOTE 2 tells the client to read an unlisted 2xx as 204 (no body) or
// 200 (body).
func SuccessDeviation(status int, defined ...int) []Deviation {
	if Classify(status) != Success || slices.Contains(defined, status) {
		return nil
	}
	return []Deviation{UnexpectedSuccessCode}
}

// NRF NFStatusNotify notification events (TS 29.510 NotificationEventType).
const (
	EventNFRegistered     = "NF_REGISTERED"
	EventNFDeregistered   = "NF_DEREGISTERED"
	EventNFProfileChanged = "NF_PROFILE_CHANGED"
)

// ProfileFetchNeeded reports whether an NFStatusNotify must be followed by an
// NFProfileRetrieval (GET {nfInstanceUri}) before the NWDAF can act on it, and the
// deviation if the notification broke the TS 29.510 NotificationData rule (Rel-18 YAML;
// Table 6.1.6.2.17-1 NOTE 1 in the Rel-19 text): NF_REGISTERED carries nfProfile or
// completeNfProfile; NF_PROFILE_CHANGED carries exactly one of nfProfile, profileChanges
// or completeNfProfile. hasProfile means nfProfile or completeNfProfile is present.
// profileChanges alone is conformant, but the changes apply to a profile the NWDAF does
// not keep, so the profile is still fetched. It takes plain values so it works with any
// model package.
func ProfileFetchNeeded(event string, hasProfile, hasProfileChanges bool) (bool, []Deviation) {
	switch {
	case event != EventNFRegistered && event != EventNFProfileChanged:
		return false, nil
	case hasProfile:
		return false, nil
	case event == EventNFProfileChanged && hasProfileChanges:
		return true, nil
	default:
		return true, []Deviation{MissingNfProfile}
	}
}

// NfInstanceID extracts the NF instance ID from an NRF nfInstanceUri, which has the form
// {apiRoot}/nnrf-nfm/v1/nf-instances/{nfInstanceID} (TS 29.510).
func NfInstanceID(nfInstanceUri string) (string, error) {
	u, err := url.Parse(nfInstanceUri)
	if err != nil {
		return "", fmt.Errorf("nfInstanceUri %q: %w", nfInstanceUri, err)
	}
	parent, id, ok := strings.Cut(strings.TrimSuffix(u.Path, "/"), "/nf-instances/")
	if !ok || id == "" || strings.Contains(id, "/") || !strings.HasSuffix(parent, "/nnrf-nfm/v1") {
		return "", fmt.Errorf("nfInstanceUri %q is not of the form .../nnrf-nfm/v1/nf-instances/{id}", nfInstanceUri)
	}
	return id, nil
}
