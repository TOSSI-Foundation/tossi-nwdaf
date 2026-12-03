// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/gin-gonic/gin"
)

func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestPlainHTTPProtocols: with sbi.scheme http the listener serves HTTP/1.1 and h2c
// with prior knowledge (util/http2_util), as the TossiCore NFs do.
func TestPlainHTTPProtocols(t *testing.T) {
	rt := startRuntime(t, "http", nil, pingRoute)
	url := "http://" + rt.SBIAddr().String() + "/" + testAPI + "/v1/ping"

	cases := []struct {
		name  string
		proto *http.Protocols
		want  string
	}{
		{"HTTP/1.1 (what TossiCore NRF and AMF callback clients send)", protocols(true, false, false), proto11},
		{"h2c with prior knowledge", protocols(false, false, true), proto2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := get(t, client(tc.proto, nil), url)
			if err != nil {
				t.Fatal(err)
			}
			if body := readAll(t, resp); resp.StatusCode != http.StatusOK || resp.Proto != tc.want || body != tc.want {
				t.Fatalf("status %d, response proto %s, server saw %q; want %s", resp.StatusCode, resp.Proto, body, tc.want)
			}
		})
	}
}

// TestH2CUpgradeHeaderIsNotHonoured documents that the RFC 7540 "Upgrade: h2c" mechanism
// (removed in RFC 9113) is not supported: the request is answered over HTTP/1.1.
func TestH2CUpgradeHeaderIsNotHonoured(t *testing.T) {
	rt := startRuntime(t, "http", nil, pingRoute)
	conn, err := dial(t, rt.SBIAddr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	req := "GET /" + testAPI + "/v1/ping HTTP/1.1\r\nHost: nwdaf\r\nConnection: Upgrade, HTTP2-Settings\r\n" +
		"Upgrade: h2c\r\nHTTP2-Settings: AAMAAABkAAQAAP__\r\n\r\n"
	if _, err = io.WriteString(conn, req); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body := readAll(t, resp)
	if resp.StatusCode == http.StatusSwitchingProtocols {
		t.Fatalf("server switched protocols; this test documents that it does not")
	}
	t.Logf("Upgrade: h2c answered with %d over %s (body %q)", resp.StatusCode, resp.Proto, body)
	if resp.Proto != proto11 {
		t.Errorf("response proto %s, want HTTP/1.1", resp.Proto)
	}
}

// TestTLSProtocols: with sbi.scheme https the listener negotiates h2 via ALPN, still
// accepts HTTP/1.1 over TLS, and rejects untrusted, mismatched, outdated and plaintext
// clients.
func TestTLSProtocols(t *testing.T) {
	pki := newTestPKI(t)
	rt := startRuntime(t, "https", &pki, pingRoute)
	addr := rt.SBIAddr().String()
	url := "https://" + addr + "/" + testAPI + "/v1/ping"
	trusted := func() *tls.Config { return &tls.Config{RootCAs: pki.pool, ServerName: advertised} }

	t.Run("HTTP/2 via ALPN", func(t *testing.T) {
		resp, err := get(t, client(protocols(false, true, false), trusted()), url)
		if err != nil {
			t.Fatal(err)
		}
		body := readAll(t, resp)
		if resp.Proto != proto2 || body != proto2 || resp.TLS == nil || resp.TLS.NegotiatedProtocol != "h2" {
			t.Fatalf("proto %s, server saw %q, ALPN %v", resp.Proto, body, resp.TLS)
		}
		if resp.TLS.Version < tls.VersionTLS12 {
			t.Errorf("TLS version %x below 1.2", resp.TLS.Version)
		}
	})

	t.Run("HTTP/1.1 over TLS", func(t *testing.T) {
		resp, err := get(t, client(protocols(true, false, false), trusted()), url)
		if err != nil {
			t.Fatal(err)
		}
		if body := readAll(t, resp); resp.Proto != proto11 || body != proto11 {
			t.Fatalf("proto %s, server saw %q", resp.Proto, body)
		}
	})

	t.Run("client without the CA is rejected", func(t *testing.T) {
		err := getFails(t, client(protocols(true, true, false), &tls.Config{ServerName: advertised}), url)
		var verr *tls.CertificateVerificationError
		if !errors.As(err, &verr) {
			t.Fatalf("expected a certificate verification error, got %v", err)
		}
	})

	t.Run("name not in the certificate is rejected", func(t *testing.T) {
		cfg := trusted()
		cfg.ServerName = "amf.aether-5gc.svc.cluster.local"
		err := getFails(t, client(protocols(true, true, false), cfg), url)
		var verr *tls.CertificateVerificationError
		if !errors.As(err, &verr) {
			t.Fatalf("expected a hostname verification error, got %v", err)
		}
	})

	t.Run("TLS 1.1 is refused", func(t *testing.T) {
		cfg := trusted()
		cfg.MinVersion = tls.VersionTLS10
		cfg.MaxVersion = tls.VersionTLS11
		if err := getFails(t, client(protocols(true, false, false), cfg), url); err == nil {
			t.Fatal("TLS 1.1 handshake succeeded")
		}
	})

	t.Run("plaintext HTTP/1.1 to the TLS port", func(t *testing.T) {
		resp, err := get(t, client(protocols(true, false, false), nil), "http://"+addr+"/"+testAPI+"/v1/ping")
		if err != nil {
			t.Fatal(err)
		}
		if body := readAll(t, resp); resp.StatusCode != http.StatusBadRequest || !strings.Contains(body, "HTTPS") {
			t.Fatalf("got %d %q, want 400 from the TLS listener", resp.StatusCode, body)
		}
	})

	t.Run("h2c to the TLS port fails", func(t *testing.T) {
		if err := getFails(t, client(protocols(false, false, true), nil), "http://"+addr+"/"+testAPI+"/v1/ping"); err == nil {
			t.Fatal("h2c request to the TLS listener succeeded")
		}
	})
}

// TestErrorResponsesOverTheNetwork checks a few error paths end to end over h2 and HTTP/1.1.
func TestErrorResponsesOverTheNetwork(t *testing.T) {
	pki := newTestPKI(t)
	// A small body limit, so the oversized body below stays within what net/http drains
	// and the 413 reaches HTTP/1.1 clients (see TestLargeBodyOverHTTP1).
	rt := startRuntime(t, "https", &pki, pingRoute, func(c *factory.Configuration) { c.Sbi.MaxRequestBodyBytes = 1024 })
	base := "https://" + rt.SBIAddr().String()
	tlsCfg := &tls.Config{RootCAs: pki.pool, ServerName: advertised}

	for _, proto := range []struct {
		name string
		p    *http.Protocols
	}{{"h2", protocols(false, true, false)}, {proto11, protocols(true, false, false)}} {
		c := client(proto.p, tlsCfg)
		for _, tc := range []struct {
			method, path string
			body         io.Reader
			status       int
		}{
			{http.MethodGet, "/nfoo/v1/x", nil, 400},
			{http.MethodGet, "/" + testAPI + "/v1/none", nil, 404},
			{http.MethodDelete, "/" + testAPI + "/v1/ping", nil, 405},
			{"BREW", "/" + testAPI + "/v1/ping", nil, 501},
			{http.MethodPost, "/" + testAPI + "/v1/ping", strings.NewReader(strings.Repeat("x", 4096)), 413},
		} {
			t.Run(fmt.Sprintf("%s %s %s", proto.name, tc.method, tc.path), func(t *testing.T) {
				req, err := http.NewRequestWithContext(t.Context(), tc.method, base+tc.path, tc.body)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := c.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				readAll(t, resp)
				if resp.StatusCode != tc.status || resp.Header.Get("Content-Type") != problem.ContentType {
					t.Fatalf("got %d %q, want %d %s", resp.StatusCode, resp.Header.Get("Content-Type"), tc.status, problem.ContentType)
				}
			})
		}
	}
}

// TestLargeBodyOverHTTP1 covers a body far over the limit on HTTP/1.1. The server
// answers 413 from Content-Length without reading the body. A client that announces
// "Expect: 100-continue" receives the 413 before uploading. A client that uploads
// anyway may see the connection reset before it reads the response: net/http drains at
// most 256 KiB of an unread body before closing the connection. That is a known HTTP/1.1
// limitation, not specific to the NWDAF; over h2 only the stream is reset.
func TestLargeBodyOverHTTP1(t *testing.T) {
	rt := startRuntime(t, "http", nil, pingRoute)
	transport := &http.Transport{Protocols: protocols(true, false, false), ExpectContinueTimeout: 5 * time.Second}
	c := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+rt.SBIAddr().String()+"/"+testAPI+"/v1/ping",
		strings.NewReader(strings.Repeat("x", 8<<20)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Expect", "100-continue")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	readAll(t, resp)
	if resp.StatusCode != http.StatusRequestEntityTooLarge || resp.Header.Get("Content-Type") != problem.ContentType {
		t.Fatalf("got %d %q, want 413 %s", resp.StatusCode, resp.Header.Get("Content-Type"), problem.ContentType)
	}
}

func TestHealthAndMetricsEndpoints(t *testing.T) {
	rt := startRuntime(t, "http", nil, pingRoute)
	metricsURL := "http://" + rt.MetricsAddr().String()
	c := client(protocols(true, false, false), nil)

	resp, err := get(t, c, "http://"+rt.SBIAddr().String()+"/"+testAPI+"/v1/ping")
	if err != nil {
		t.Fatal(err)
	}
	readAll(t, resp)

	waitReady(t, rt)
	for path, want := range map[string]string{
		"/healthz": "ok: alive\n",
		"/readyz":  "ok: sbi, nrf, store\n", // store: the store readiness check (in-memory store here)
	} {
		r, getErr := get(t, c, metricsURL+path)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if body := readAll(t, r); r.StatusCode != http.StatusOK || body != want {
			t.Errorf("%s = %d %q, want 200 %q", path, r.StatusCode, body, want)
		}
	}

	resp, err = get(t, c, metricsURL+"/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body := readAll(t, resp)
	for _, want := range []string{
		`nwdaf_build_info{version="integration-test"} 1`,
		`nwdaf_sbi_inbound_requests_total{api="nnwdaf-eventssubscription",method="GET",route="/nnwdaf-eventssubscription/v1/ping",status="200"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
}

// TestGracefulShutdown: an in-flight request completes, readiness reports 503 while the
// SBI server drains, new connections are refused, and Shutdown returns without error.
func TestGracefulShutdown(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	rt := startRuntime(t, "http", nil, func(g *gin.RouterGroup) {
		g.GET("/slow", func(c *gin.Context) {
			close(started)
			<-release
			c.String(http.StatusOK, "done")
		})
	})
	sbiAddr, metricsURL := rt.SBIAddr().String(), "http://"+rt.MetricsAddr().String()

	type result struct {
		status int
		body   string
		err    error
	}
	inflight := make(chan result, 1)
	go func() {
		resp, err := get(t, client(protocols(true, false, false), nil), "http://"+sbiAddr+"/"+testAPI+"/v1/slow")
		if err != nil {
			inflight <- result{err: err}
			return
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		inflight <- result{resp.StatusCode, string(b), err}
	}()
	<-started

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := contextWithTimeout(5 * time.Second)
		defer cancel()
		shutdownDone <- rt.Shutdown(ctx)
	}()

	waitFor(t, "readiness to report shutting down", func() bool {
		resp, err := get(t, client(protocols(true, false, false), nil), metricsURL+"/readyz")
		if err != nil {
			return false
		}
		return resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(readAll(t, resp), "shutting down")
	})
	waitFor(t, "the SBI listener to close", func() bool {
		conn, err := dial(t, sbiAddr, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			return false
		}
		return true
	})

	close(release)
	r := <-inflight
	if r.err != nil || r.status != http.StatusOK || r.body != "done" {
		t.Fatalf("in-flight request: %+v, want 200 done", r)
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}

// TestShutdownGraceExceeded: a request still running when the grace period ends is cut
// off and Shutdown reports the deadline.
func TestShutdownGraceExceeded(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	rt := startRuntime(t, "http", nil, func(g *gin.RouterGroup) {
		g.GET("/hang", func(c *gin.Context) {
			close(started)
			select {
			case <-release:
			case <-c.Request.Context().Done():
			}
		})
	})
	clientErr := make(chan error, 1)
	go func() {
		resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.SBIAddr().String()+"/"+testAPI+"/v1/hang")
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		clientErr <- err
	}()
	<-started

	ctx, cancel := contextWithTimeout(300 * time.Millisecond)
	defer cancel()
	begin := time.Now()
	err := rt.Shutdown(ctx)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(begin); elapsed > 3*time.Second {
		t.Errorf("Shutdown took %s", elapsed)
	}
	if err := <-clientErr; err == nil {
		t.Error("the cut-off request completed normally")
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
