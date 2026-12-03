// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package kubemetrics reads NF resource usage from the Kubernetes resource metrics API
// (metrics.k8s.io/v1beta1 PodMetrics, served by metrics-server) and turns it into
// observation.Measurement records.
//
// What the source is, and is not:
//   - the CPU and memory each pod used over a short window that ends at the API's
//     timestamp (about 10–20 s with rke2-metrics-server); the API keeps no history, so the
//     only series is the one this package samples and keeps, bounded, in memory;
//   - an OAM substitute for the NF resource usage of TS 28.552 §5.7, an input of NF_LOAD
//     (TS 23.288 Table 6.5.2-1); Basis observation.BasisMapped3GPP;
//   - not the NF load of the NRF profile (TS 29.510 NFProfile.load), which only the NFs
//     can report.
//
// It reads the Kubernetes API only, never an NF's or the UPF's /metrics endpoint.
// Access is one namespaced Role (get, list on pods.metrics.k8s.io).
package kubemetrics

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// In-cluster defaults: the files kubelet mounts for the pod's ServiceAccount, and the
// environment variables of the "kubernetes" Service.
const (
	DefaultTokenFile     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	DefaultCAFile        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	DefaultNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	// maxBodyBytes bounds one PodMetricsList: about 1 KiB per pod, so this is ample for a
	// namespace of NFs and keeps a misbehaving server from exhausting memory.
	maxBodyBytes = 4 << 20
)

// Errors returned by List, tested with errors.Is.
var (
	// ErrForbidden: 401 or 403. The Role or the ServiceAccount token is missing.
	ErrForbidden = errors.New("metrics API access denied")
	// ErrUnavailable: 404 or 503. The metrics API is not installed or its APIService is
	// not available.
	ErrUnavailable = errors.New("metrics API unavailable")
	// ErrInvalidResponse: the body is not a PodMetricsList.
	ErrInvalidResponse = errors.New("invalid metrics API response")
)

// PodMetricsList is the part of metrics.k8s.io/v1beta1 PodMetricsList that is used.
type PodMetricsList struct {
	Kind       string       `json:"kind"`
	APIVersion string       `json:"apiVersion"`
	Items      []PodMetrics `json:"items"`
}

// PodMetrics is one pod's usage.
type PodMetrics struct {
	Metadata struct {
		Name      string            `json:"name"`
		Namespace string            `json:"namespace"`
		Labels    map[string]string `json:"labels"`
	} `json:"metadata"`
	Timestamp  time.Time          `json:"timestamp"`
	Window     string             `json:"window"`
	Containers []ContainerMetrics `json:"containers"`
}

// ContainerMetrics is one container's usage, as Kubernetes quantities.
type ContainerMetrics struct {
	Name  string            `json:"name"`
	Usage map[string]string `json:"usage"`
}

// Client lists the PodMetrics of one namespace.
type Client struct {
	base      *url.URL
	namespace string
	tokenFile string
	http      *http.Client
}

// ClientOptions configures a Client. Server and Namespace are required; HTTP defaults to a
// client trusting CAFile (or the system pool when CAFile is empty).
type ClientOptions struct {
	Server    string // https://host:port of the API server
	Namespace string
	// TokenFile holds the bearer token. It is read on every request, because kubelet
	// rotates projected ServiceAccount tokens. Empty: no Authorization header (tests).
	TokenFile string
	CAFile    string
	Timeout   time.Duration // per request; also bounded by the caller's context
	HTTP      *http.Client  // overrides CAFile and Timeout (tests)
}

// NewClient checks the options and builds a Client.
func NewClient(o ClientOptions) (*Client, error) {
	u, err := url.Parse(o.Server)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, fmt.Errorf("metrics API server %q: not an http(s) URL", o.Server)
	}
	if o.Namespace == "" {
		return nil, errors.New("metrics API namespace is empty")
	}
	hc := o.HTTP
	if hc == nil {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if o.CAFile != "" {
			pem, err := os.ReadFile(o.CAFile)
			if err != nil {
				return nil, fmt.Errorf("metrics API CA: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("metrics API CA %s: no certificate", o.CAFile)
			}
			tlsCfg.RootCAs = pool
		}
		hc = &http.Client{
			Timeout:   o.Timeout,
			Transport: &http.Transport{TLSClientConfig: tlsCfg, Proxy: nil, ForceAttemptHTTP2: true},
		}
	}
	return &Client{base: u, namespace: o.Namespace, tokenFile: o.TokenFile, http: hc}, nil
}

// InClusterServer returns https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT.
func InClusterServer() (string, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return "", errors.New("KUBERNETES_SERVICE_HOST/PORT not set: not running in a pod")
	}
	return "https://" + net.JoinHostPort(host, port), nil
}

// InClusterNamespace returns the pod's namespace from the ServiceAccount mount.
func InClusterNamespace(file string) (string, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("pod namespace: %w", err)
	}
	ns := strings.TrimSpace(string(b))
	if ns == "" {
		return "", fmt.Errorf("pod namespace: %s is empty", file)
	}
	return ns, nil
}

// drain reads what is left of an error body, so that the connection can be reused; a read
// error only means the connection is not.
func drain(r io.Reader) {
	if _, err := io.Copy(io.Discard, r); err != nil {
		return
	}
}

// Namespace returns the namespace read.
func (c *Client) Namespace() string { return c.namespace }

// List returns the namespace's PodMetrics.
func (c *Client) List(ctx context.Context) (PodMetricsList, error) {
	var out PodMetricsList
	u := c.base.JoinPath("apis", "metrics.k8s.io", "v1beta1", "namespaces", c.namespace, "pods")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return out, err
	}
	req.Header.Set("Accept", "application/json")
	if c.tokenFile != "" {
		tok, rerr := os.ReadFile(c.tokenFile)
		if rerr != nil {
			return out, fmt.Errorf("%w: token: %v", ErrForbidden, rerr)
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tok)))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	body := io.LimitReader(resp.Body, maxBodyBytes+1)
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		drain(body)
		return out, fmt.Errorf("%w: HTTP %d", ErrForbidden, resp.StatusCode)
	case http.StatusNotFound, http.StatusServiceUnavailable:
		drain(body)
		return out, fmt.Errorf("%w: HTTP %d", ErrUnavailable, resp.StatusCode)
	default:
		drain(body)
		return out, fmt.Errorf("metrics API: HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return out, err
	}
	if len(data) > maxBodyBytes {
		return out, fmt.Errorf("%w: body larger than %d bytes", ErrInvalidResponse, maxBodyBytes)
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return out, fmt.Errorf("%w: %v", ErrInvalidResponse, err)
	}
	if out.Kind != "PodMetricsList" || !strings.HasPrefix(out.APIVersion, "metrics.k8s.io/") {
		return out, fmt.Errorf("%w: kind %q apiVersion %q", ErrInvalidResponse, out.Kind, out.APIVersion)
	}
	return out, nil
}
