// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

// Package integration holds tests that use real network listeners on the loopback
// interface, real TLS and, in one case, the compiled nwdaf binary. The tests built with the
// integration tag alone need no external service (no NRF, MongoDB or TossiCore) and run with:
//
//	make integration-test   (go test -tags integration ./test/integration/...)
//
// The tests that also need the mongo, realnrf or compose tag use a local mongod, the real
// TossiCore NRF image or the compose stack; see their file comments, make realnrf-test and make
// compose-test.
package integration

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/service"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
	"github.com/gin-gonic/gin"
)

const (
	// loopback is the address tests advertise when the NRF must reach their callbacks.
	loopback   = "127.0.0.1"
	advertised = "nwdaf.aether-5gc.svc.cluster.local"
	testAPI    = "nnwdaf-eventssubscription"
	proto11    = "HTTP/1.1"
	proto2     = "HTTP/2.0"
)

// testPKI is a throwaway CA and a leaf certificate for the NWDAF, laid out like the
// TossiCore chart's (shared CA, leaf with the Service DNS names as SANs).
type testPKI struct {
	pool          *x509.CertPool
	certFile, key string
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-5g-control-plane-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "nwdaf"},
		DNSNames:     []string{"nwdaf", "nwdaf.aether-5gc", "nwdaf.aether-5gc.svc", advertised},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	p := testPKI{pool: x509.NewCertPool(), certFile: filepath.Join(dir, "tls.crt"), key: filepath.Join(dir, "tls.key")}
	p.pool.AddCert(caCert)
	writePEM(t, p.certFile, "CERTIFICATE", leafDER)
	writePEM(t, p.key, "EC PRIVATE KEY", keyDER)
	return p
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

// configYAML is a valid configuration on fixed placeholder ports; tests replace the
// ports with 0 after parsing so the kernel picks free ones.
func configYAML(scheme string, pki *testPKI) string {
	tlsLine := ""
	if pki != nil {
		tlsLine = fmt.Sprintf("    tls: {pem: %s, key: %s}\n", pki.certFile, pki.key)
	}
	return fmt.Sprintf(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: http://127.0.0.1:29510
  sbi:
    scheme: %s
    bindingIPv4: 127.0.0.1
%s  nrf: {registrationRetry: 100ms}
  shutdownGracePeriod: 5s
  mongodb: {enabled: false}
`, scheme, tlsLine)
}

// startRuntime starts the NWDAF on free loopback ports, registered with an in-process
// fake NRF. routes, if not nil, adds test-only handlers to the Nnwdaf group.
func startRuntime(t *testing.T, scheme string, pki *testPKI, routes func(*gin.RouterGroup),
	mutate ...func(*factory.Configuration),
) *service.Runtime {
	t.Helper()
	t.Setenv("NF_ID", "")
	cfg, err := factory.Parse([]byte(configYAML(scheme, pki)), "integration.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Configuration.Sbi.Port = 0
	cfg.Configuration.MetricsPort = 0
	// By default every runtime registers with its own TossiCore-like fake NRF; tests that
	// need a particular NRF override NrfUri through mutate.
	cfg.Configuration.NrfUri = fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore}).URL()
	for _, m := range mutate {
		m(cfg.Configuration)
	}

	rt, err := service.NewRuntime(cfg.Configuration, "integration-test")
	if err != nil {
		t.Fatal(err)
	}
	if routes != nil {
		routes(sbi.Group(rt.Engine(), testAPI, "v1"))
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := contextWithTimeout(5 * time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Logf("cleanup shutdown: %v", err)
		}
	})
	return rt
}

// pingRoute answers with the HTTP protocol the request arrived on.
func pingRoute(g *gin.RouterGroup) {
	g.GET("/ping", func(c *gin.Context) { c.String(http.StatusOK, c.Request.Proto) })
}

func protocols(http1, http2, h2c bool) *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(http1)
	p.SetHTTP2(http2)
	p.SetUnencryptedHTTP2(h2c)
	return p
}

// client builds an HTTP client limited to the given protocols. The TLS config is cloned
// because http.Transport adds its ALPN protocols to the config it is given; sharing one
// config would make an "HTTP/1.1 only" client offer h2 as well.
func client(p *http.Protocols, tlsCfg *tls.Config) *http.Client {
	if tlsCfg != nil {
		tlsCfg = tlsCfg.Clone()
	}
	return &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{Protocols: p, TLSClientConfig: tlsCfg, DisableKeepAlives: true},
	}
}

// get sends a GET bound to the test's context.
func get(t *testing.T, c *http.Client, url string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c.Do(req)
}

// getFails sends a GET that the test expects to fail and returns its error.
func getFails(t *testing.T, c *http.Client, url string) error {
	t.Helper()
	resp, err := get(t, c, url)
	if resp != nil {
		resp.Body.Close()
	}
	return err
}

func dial(t *testing.T, addr string, timeout time.Duration) (net.Conn, error) {
	t.Helper()
	d := net.Dialer{Timeout: timeout}
	return d.DialContext(t.Context(), "tcp", addr)
}
