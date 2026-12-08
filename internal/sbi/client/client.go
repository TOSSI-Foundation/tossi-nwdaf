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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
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
	Timeout time.Duration
	H2C     bool   // prior-knowledge h2c for http:// peers
	CAFile  string // extra trusted CA certificates (PEM), in addition to the system store
	// CertFile and KeyFile (PEM, both or neither) are the client certificate for mutual TLS with
	// the MTLF (an MTLF started with --tls-client-ca). It is presented only on https connections
	// to CertHosts, over a transport of their own, never to another peer. The pair is checked
	// here and read again when either file changes, so a renewed certificate (a rotated Secret)
	// is used by the next connections without a restart.
	CertFile, KeyFile string
	// CertHosts are the authorities ("host:port") that receive the client certificate; required
	// with CertFile. An https URI without a port is port 443.
	CertHosts []string
	Recorder  Recorder
}

// certExpiryWarning: a client certificate that expires within this time is logged.
const certExpiryWarning = 14 * 24 * time.Hour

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

	tlsConf := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	var mtlsConf *tls.Config
	var certHosts map[string]bool
	if opts.CertFile != "" || opts.KeyFile != "" {
		if opts.CertFile == "" || opts.KeyFile == "" {
			return nil, fmt.Errorf("sbiClient.certFile and sbiClient.keyFile go together")
		}
		if len(opts.CertHosts) == 0 {
			return nil, fmt.Errorf("sbiClient client certificate: no host to present it to (the MTLF's https apiRoot)")
		}
		certHosts = map[string]bool{}
		for _, h := range opts.CertHosts {
			a, err := CanonicalAuthority(h)
			if err != nil {
				return nil, fmt.Errorf("sbiClient client certificate host: %w", err)
			}
			certHosts[a] = true
		}
		kp := &keyPair{certFile: opts.CertFile, keyFile: opts.KeyFile}
		if err := kp.load(); err != nil {
			return nil, err
		}
		mtlsConf = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12, GetClientCertificate: kp.get}
	}

	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	tlsProtocols := new(http.Protocols)
	tlsProtocols.SetHTTP1(true)
	tlsProtocols.SetHTTP2(true)
	secure := &http.Transport{
		DialContext:         dialer.DialContext,
		TLSClientConfig:     tlsConf,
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

	t := bySchemeTransport{secure: secure, plain: plain}
	if mtlsConf != nil {
		// Its own transport, so its connections (which carry the client certificate) are never
		// reused for another peer.
		t.mtls = secure.Clone()
		t.mtls.TLSClientConfig = mtlsConf
		t.certHosts = certHosts
	}
	return &Client{
		http: &http.Client{
			Timeout:   opts.Timeout,
			Transport: t,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		rec: opts.Recorder,
	}, nil
}

// authority is the canonical "host:port" of an https URL (lower-case host, port 443 when
// absent).
func authority(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port)
}

// CanonicalAuthority checks a "host:port" authority and returns it with a lower-case host.
func CanonicalAuthority(s string) (string, error) {
	host, port, err := net.SplitHostPort(s)
	if err != nil {
		return "", fmt.Errorf("%q is not host:port: %w", s, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 || host == "" {
		return "", fmt.Errorf("%q is not host:port", s)
	}
	return net.JoinHostPort(strings.ToLower(host), port), nil
}

// HTTPSAuthority is the canonical authority of an https URI (the MTLF's apiRoot); an error for
// any other URI.
func HTTPSAuthority(rawURL string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	if u.Scheme != "https" || u.Hostname() == "" {
		return "", fmt.Errorf("%q is not an https URI", rawURL)
	}
	return authority(u), nil
}

// checkLeaf validates a client certificate: an error when it cannot be used for client
// authentication at all (no parsable leaf, or an extended key usage without clientAuth); a
// warning when it is outside its validity period or expires within certExpiryWarning (the MTLF
// refuses it then; a renewal of the files is picked up without a restart).
func checkLeaf(c *tls.Certificate, now time.Time) (warning string, err error) {
	if len(c.Certificate) == 0 {
		return "", errors.New("no certificate")
	}
	leaf, err := x509.ParseCertificate(c.Certificate[0])
	if err != nil {
		return "", err
	}
	if len(leaf.ExtKeyUsage) > 0 && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageClientAuth) &&
		!slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return "", fmt.Errorf("certificate %q is not valid for client authentication (extended key usage without clientAuth)", leaf.Subject.CommonName)
	}
	switch {
	case now.After(leaf.NotAfter):
		return fmt.Sprintf("client certificate %q EXPIRED at %s: the MTLF refuses it", leaf.Subject.CommonName, leaf.NotAfter.UTC().Format(time.RFC3339)), nil
	case now.Before(leaf.NotBefore):
		return fmt.Sprintf("client certificate %q is NOT VALID before %s: the MTLF refuses it until then", leaf.Subject.CommonName, leaf.NotBefore.UTC().Format(time.RFC3339)), nil
	case leaf.NotAfter.Sub(now) < certExpiryWarning:
		return fmt.Sprintf("client certificate %q expires at %s", leaf.Subject.CommonName, leaf.NotAfter.UTC().Format(time.RFC3339)), nil
	}
	return "", nil
}

// keyPair is the client certificate. Before each TLS handshake the two files are read again; when
// their contents changed (a renewal; compared by SHA-256, so also a renewal that keeps the
// modification time and size) the pair is parsed from the bytes read. A renewal that does not
// load (e.g. the key not written yet) keeps the last good pair; it is logged once per content.
// Mount the Secret as a directory: kubelet never updates a subPath mount.
type keyPair struct {
	certFile, keyFile string
	mu                sync.Mutex
	cert              *tls.Certificate
	stamp             [sha256.Size]byte // of the files of cert
	failed            [sha256.Size]byte // of the last renewal that did not load
	readErr           string            // the last read error logged (logged once each)
}

// read returns the two files and the SHA-256 of their contents.
func (k *keyPair) read() (certPEM, keyPEM []byte, stamp [sha256.Size]byte, err error) {
	if certPEM, err = os.ReadFile(k.certFile); err != nil {
		return nil, nil, stamp, err
	}
	if keyPEM, err = os.ReadFile(k.keyFile); err != nil {
		return nil, nil, stamp, err
	}
	h := sha256.New()
	for _, b := range [][]byte{certPEM, keyPEM} {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(b)))
		h.Write(n[:])
		h.Write(b)
	}
	copy(stamp[:], h.Sum(nil))
	return certPEM, keyPEM, stamp, nil
}

// load reads and parses the pair; it fails if the files cannot be read or do not match.
func (k *keyPair) load() error {
	certPEM, keyPEM, stamp, err := k.read()
	if err != nil {
		return fmt.Errorf("sbiClient client certificate: %w", err)
	}
	return k.parse(certPEM, keyPEM, stamp)
}

func (k *keyPair) parse(certPEM, keyPEM []byte, stamp [sha256.Size]byte) error {
	c, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("sbiClient client certificate %s: %w", k.certFile, err)
	}
	warning, err := checkLeaf(&c, time.Now())
	if err != nil {
		return fmt.Errorf("sbiClient client certificate %s: %w", k.certFile, err)
	}
	if warning != "" {
		logger.SbiLog.Warnf("sbiClient %s: %s", k.certFile, warning)
	}
	k.mu.Lock()
	k.cert, k.stamp = &c, stamp
	k.mu.Unlock()
	return nil
}

func (k *keyPair) get(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	certPEM, keyPEM, stamp, err := k.read()
	k.mu.Lock()
	if err != nil && err.Error() != k.readErr {
		k.readErr = err.Error()
		logger.SbiLog.Warnf("sbiClient client certificate unreadable (%v): the previous client certificate stays in use", err)
	} else if err == nil {
		k.readErr = ""
	}
	changed := err == nil && stamp != k.stamp
	report := changed && stamp != k.failed
	k.mu.Unlock()
	if changed {
		if perr := k.parse(certPEM, keyPEM, stamp); perr != nil {
			k.mu.Lock()
			k.failed = stamp
			k.mu.Unlock()
			if report {
				logger.SbiLog.Warnf("%v: the previous client certificate stays in use", perr)
			}
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.cert, nil
}

// bySchemeTransport sends https:// requests over TLS (h2 or HTTP/1.1) and http:// ones
// over h2c or HTTP/1.1. One transport cannot do both, because enabling HTTP/1.1 turns
// off h2c for http:// in net/http.
type bySchemeTransport struct {
	secure, plain *http.Transport
	// mtls presents the client certificate; it serves https requests to certHosts only.
	mtls      *http.Transport
	certHosts map[string]bool
}

func (t bySchemeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	switch r.URL.Scheme {
	case "https":
		if t.mtls != nil && t.certHosts[authority(r.URL)] {
			return t.mtls.RoundTrip(r)
		}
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
