// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package client is the NWDAF's outbound SBI HTTP client.
//
//   - https:// peers: TLS 1.2 or newer, h2 negotiated by ALPN with HTTP/1.1 fallback.
//     Certificates are verified against the system trust store (in the TossiCore chart it
//     contains the shared 5g-control-plane CA, mounted through SSL_CERT_FILE) plus an
//     optional extra CA file (sbiClient.caFile).
//   - http:// peers: h2c with prior knowledge when enabled (the TossiCore servers accept it,
//     util/http2_util), otherwise HTTP/1.1.
//
// Responses are returned whatever their status; callers classify them with
// internal/sbi/interop. Redirects are not followed automatically.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// Media types used on requests (TS 29.500 §6.1).
const (
	JSON      = "application/json"
	JSONPatch = "application/json-patch+json"
)

// maxResponseBytes bounds how much of a response body is read.
const maxResponseBytes = 4 << 20

// Recorder receives one observation per request; status is 0 when no response arrived.
type Recorder interface {
	ObserveOutbound(peer, operation, method string, status int)
}

// Options configures New.
type Options struct {
	Timeout  time.Duration
	H2C      bool   // prior-knowledge h2c for http:// peers
	CAFile   string // extra trusted CA certificates (PEM), in addition to the system store
	Recorder Recorder
}

// Client sends SBI requests.
type Client struct {
	http *http.Client
	rec  Recorder
}

// New builds a client. It fails if CAFile is set but cannot be read or holds no certificate.
func New(opts Options) (*Client, error) {
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if opts.CAFile != "" {
		pem, err := os.ReadFile(opts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("sbiClient.caFile: %w", err)
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("sbiClient.caFile %s: no PEM certificate found", opts.CAFile)
		}
	}

	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	tlsProtocols := new(http.Protocols)
	tlsProtocols.SetHTTP1(true)
	tlsProtocols.SetHTTP2(true)
	secure := &http.Transport{
		DialContext:         dialer.DialContext,
		TLSClientConfig:     &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		Protocols:           tlsProtocols,
		TLSHandshakeTimeout: 5 * time.Second,
		IdleConnTimeout:     90 * time.Second,
		MaxIdleConnsPerHost: 16,
	}

	plainProtocols := new(http.Protocols)
	if opts.H2C {
		plainProtocols.SetUnencryptedHTTP2(true)
	} else {
		plainProtocols.SetHTTP1(true)
	}
	plain := &http.Transport{
		DialContext:         dialer.DialContext,
		Protocols:           plainProtocols,
		IdleConnTimeout:     90 * time.Second,
		MaxIdleConnsPerHost: 16,
	}

	return &Client{
		http: &http.Client{
			Timeout:   opts.Timeout,
			Transport: bySchemeTransport{secure: secure, plain: plain},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		rec: opts.Recorder,
	}, nil
}

// bySchemeTransport sends https:// requests over TLS (h2 or HTTP/1.1) and http:// ones
// over h2c or HTTP/1.1. One transport cannot do both, because enabling HTTP/1.1 turns
// off h2c for http:// in net/http.
type bySchemeTransport struct {
	secure, plain *http.Transport
}

func (t bySchemeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	switch r.URL.Scheme {
	case "https":
		return t.secure.RoundTrip(r)
	case "http":
		return t.plain.RoundTrip(r)
	default:
		return nil, fmt.Errorf("unsupported URI scheme %q", r.URL.Scheme)
	}
}

// Request describes one SBI call. Peer and Operation label metrics and errors
// (e.g. "NRF", "NFRegister").
type Request struct {
	Peer        string
	Operation   string
	Method      string
	URL         string
	ContentType string // default application/json when Body is set
	Body        any    // encoded as JSON; nil for no body
}

// Response is a received SBI response.
type Response struct {
	Status  int
	Header  http.Header
	Body    []byte
	Proto   string
	Problem *gen.ProblemDetails // decoded when the body is application/problem+json
}

// Outcome classifies the status (interop.Classify).
func (r *Response) Outcome() interop.Outcome { return interop.Classify(r.Status) }

// Decode reads the body leniently into v (interop.Decode). An empty body leaves v unchanged.
func (r *Response) Decode(v any) error {
	if len(bytes.TrimSpace(r.Body)) == 0 {
		return nil
	}
	return interop.Decode(r.Body, v)
}

// StatusError reports a response that was not a success.
type StatusError struct {
	Peer, Operation string
	Status          int
	Problem         *gen.ProblemDetails
}

func (e *StatusError) Error() string {
	msg := fmt.Sprintf("%s %s: HTTP %d", e.Peer, e.Operation, e.Status)
	if e.Problem != nil && e.Problem.Cause != nil {
		msg += " " + *e.Problem.Cause
	}
	if e.Problem != nil && e.Problem.Detail != nil {
		msg += ": " + *e.Problem.Detail
	}
	return msg
}

// Err returns a *StatusError unless the status is 2xx.
func (r *Response) Err(peer, operation string) error {
	if r.Outcome() == interop.Success {
		return nil
	}
	return &StatusError{Peer: peer, Operation: operation, Status: r.Status, Problem: r.Problem}
}

// Do sends the request. The error is non-nil only when no HTTP response was received
// (or the body could not be encoded); HTTP error statuses are returned in Response.
func (c *Client) Do(ctx context.Context, req Request) (*Response, error) {
	var body io.Reader
	contentType := req.ContentType
	if req.Body != nil {
		b, err := json.Marshal(req.Body)
		if err != nil {
			return nil, fmt.Errorf("%s %s: encode request: %w", req.Peer, req.Operation, err)
		}
		body = bytes.NewReader(b)
		if contentType == "" {
			contentType = JSON
		}
	}
	httpReq, err := http.NewRequestWithContext(ctx, req.Method, req.URL, body)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", req.Peer, req.Operation, err)
	}
	if contentType != "" {
		httpReq.Header.Set("Content-Type", contentType)
	}
	httpReq.Header.Set("Accept", JSON+", application/problem+json")

	resp, err := c.http.Do(httpReq)
	if err != nil {
		c.observe(req, 0)
		return nil, fmt.Errorf("%s %s: %w", req.Peer, req.Operation, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	c.observe(req, resp.StatusCode)
	if err != nil {
		return nil, fmt.Errorf("%s %s: read response: %w", req.Peer, req.Operation, err)
	}

	out := &Response{Status: resp.StatusCode, Header: resp.Header, Body: data, Proto: resp.Proto}
	if mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err == nil && mt == "application/problem+json" {
		var pd gen.ProblemDetails
		if interop.Decode(data, &pd) == nil {
			out.Problem = &pd
		}
	}
	return out, nil
}

func (c *Client) observe(req Request, status int) {
	if c.rec != nil {
		c.rec.ObserveOutbound(req.Peer, req.Operation, req.Method, status)
	}
}
