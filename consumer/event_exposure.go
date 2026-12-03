// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

// Requests the NWDAF sends to the AMF and SMF Event Exposure services (Namf_EventExposure
// TS 29.518 §5.3, Nsmf_EventExposure TS 29.508 §4.2).

import (
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// Peer labels of the Event Exposure producers in metrics and errors.
const (
	PeerAMF = "AMF"
	PeerSMF = "SMF"
	PeerUPF = "UPF"
)

// EventExposure sends Event Exposure requests to AMF, SMF and UPF instances.
type EventExposure struct {
	client *client.Client
}

// NewEventExposure returns a client for the AMF and SMF Event Exposure services.
func NewEventExposure(c *client.Client) *EventExposure { return &EventExposure{client: c} }

// exchange is the outcome of one request.
type exchange struct {
	resp *client.Response
	// url is the URL that gave resp: the request's, or the redirect target.
	url string
	// moved is the redirect target of a 308 Permanent Redirect, else "".
	moved string
	devs  []interop.Deviation
}

// do sends req and returns the response with the deviations it showed.
//   - A 307 or 308 with a Location is followed once with the same method and body:
//     handling them is mandatory for Namf_EventExposure consumers (TS 29.518 Table 6.2.8-1,
//     ES3XX) and defined by TS 29.500 §6.10.9 for any SBI. A relative Location is resolved
//     against the request URL (RFC 9110 §10.2.2). The SBI client itself never follows
//     redirects.
//   - An error body sent as application/json is decoded as ProblemDetails, as the TossiCore
//     AMF and SMF send them, and reported as interop.ProblemMediaType.
func (e *EventExposure) do(ctx context.Context, req client.Request) (exchange, error) {
	resp, err := e.client.Do(ctx, req)
	if err != nil {
		return exchange{}, err
	}
	x := exchange{url: req.URL}
	if (resp.Status == http.StatusTemporaryRedirect || resp.Status == http.StatusPermanentRedirect) && resp.Header.Get("Location") != "" {
		base, err := url.Parse(req.URL)
		if err != nil {
			return exchange{}, err
		}
		loc, err := url.Parse(resp.Header.Get("Location"))
		if err != nil {
			return exchange{}, fmt.Errorf("%s %s: Location %q: %w", req.Peer, req.Operation, resp.Header.Get("Location"), err)
		}
		permanent := resp.Status == http.StatusPermanentRedirect
		req.URL = base.ResolveReference(loc).String()
		if resp, err = e.client.Do(ctx, req); err != nil {
			return exchange{}, err
		}
		x.url = req.URL
		if permanent {
			x.moved = req.URL
		}
	}
	var devs []interop.Deviation
	if resp.Status >= 400 && resp.Problem == nil && len(resp.Body) > 0 {
		if mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err == nil && mt == "application/json" {
			var pd gen.ProblemDetails
			if json.Unmarshal(resp.Body, &pd) == nil && (pd.Cause != nil || pd.Status != nil) {
				resp.Problem = &pd
				devs = append(devs, interop.ProblemMediaType)
			}
		}
	}
	x.resp, x.devs = resp, devs
	return x, nil
}

// UnusableCreatedError is a 2xx to a subscription request whose body could not be used. The
// producer holds the subscription all the same: URI, when it is known, is where to delete it.
type UnusableCreatedError struct {
	URI string
	Err error
}

func (e *UnusableCreatedError) Error() string { return e.Err.Error() }
func (e *UnusableCreatedError) Unwrap() error { return e.Err }

// Renewed is the outcome of a renewal.
type Renewed struct {
	Expiry time.Time
	// URI is the subscription's new resource URI after a 308 Permanent Redirect, else "":
	// later requests go there (TS 29.500 §6.5.3.3 steps 5 and 6).
	URI        string
	Deviations []interop.Deviation
}
