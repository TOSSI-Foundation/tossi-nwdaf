// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newCA(t *testing.T) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{cert: c, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue writes <name>.crt and <name>.key under dir (a leaf for a server at 127.0.0.1, or a client).
func (ca testCA) issue(t *testing.T, dir, name string, serial int64, server bool) (string, string) {
	t.Helper()
	eku := x509.ExtKeyUsageClientAuth
	if server {
		eku = x509.ExtKeyUsageServerAuth
	}
	return ca.issueWith(t, dir, name, serial, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), eku)
}

// issueWith issues a leaf with the given validity and extended key usage (serverAuth: for a
// server at 127.0.0.1).
func (ca testCA) issueWith(t *testing.T, dir, name string, serial int64, notBefore, notAfter time.Time, eku x509.ExtKeyUsage) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
		NotBefore: notBefore, NotAfter: notAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{eku},
	}
	if eku == x509.ExtKeyUsageServerAuth {
		tpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cf, kf := filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key")
	write(t, cf, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	write(t, kf, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder}))
	return cf, kf
}

func stat(t *testing.T, path string) os.FileInfo {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi
}

func write(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// mtlsServer requires a client certificate signed by ca and answers with its common name.
func mtlsServer(t *testing.T, ca testCA, dir string) *httptest.Server {
	t.Helper()
	return tlsServer(t, ca, dir, tls.RequireAndVerifyClientCert)
}

// tlsServer answers with the common name of the client certificate, or "none" when the client
// presented none; auth is its client authentication mode.
func tlsServer(t *testing.T, ca testCA, dir string, auth tls.ClientAuthType) *httptest.Server {
	t.Helper()
	cf, kf := ca.issue(t, dir, "server", 100, true)
	pair, err := tls.LoadX509KeyPair(cf, kf)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		cn := noClientCert
		if len(r.TLS.PeerCertificates) > 0 {
			cn = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		if _, err := w.Write([]byte(cn)); err != nil {
			t.Errorf("write: %v", err)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: auth, ClientCAs: pool}
	srv.Config.SetKeepAlivesEnabled(false) // every request a new connection: the certificate in use is visible
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func ask(t *testing.T, c *Client, url string) (string, error) {
	t.Helper()
	resp, err := c.Do(context.Background(), Request{Peer: "MTLF", Operation: "test", Method: http.MethodGet, URL: url})
	if err != nil {
		return "", err
	}
	return string(resp.Body), nil
}

// TestClientCertificate: with certFile/keyFile the client presents its certificate to a peer
// that requires one; without, the handshake fails; a renewed pair (the files replaced) is used
// by the next connection without a new client, also one with the old modification times and
// sizes; a half-written renewal keeps the last good pair.
func TestClientCertificate(t *testing.T) {
	dir := t.TempDir()
	ca := newCA(t)
	caFile := filepath.Join(dir, "ca.crt")
	write(t, caFile, ca.pem)
	srv := mtlsServer(t, ca, dir)

	bare, err := New(Options{Timeout: 5 * time.Second, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	if _, askErr := ask(t, bare, srv.URL); askErr == nil {
		t.Error("no client certificate: the peer accepted the request")
	}

	cf, kf := ca.issue(t, dir, "nwdaf-a", 2, false)
	c, err := New(Options{Timeout: 5 * time.Second, CAFile: caFile, CertFile: cf, KeyFile: kf, CertHosts: []string{hostOf(srv)}})
	if err != nil {
		t.Fatal(err)
	}
	if cn, err := ask(t, c, srv.URL); err != nil || cn != "nwdaf-a" {
		t.Fatalf("with a client certificate: %q %v", cn, err)
	}

	// Renewal in place: same paths, new certificate (a later modification time).
	time.Sleep(10 * time.Millisecond)
	nc, nk := ca.issue(t, dir, "nwdaf-b", 3, false)
	if err := os.Rename(nc, cf); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(nk, kf); err != nil {
		t.Fatal(err)
	}
	if cn, err := ask(t, c, srv.URL); err != nil || cn != "nwdaf-b" {
		t.Errorf("after the renewal: %q %v, want nwdaf-b", cn, err)
	}

	// A renewal that keeps the modification times and sizes (cp -p, rsync -t): the contents
	// changed, so it is used too.
	st, kst := stat(t, cf), stat(t, kf)
	var sc, sk string
	for i := int64(0); i < 50; i++ { // ECDSA signatures vary in length: find a same-size pair
		sc, sk = ca.issue(t, dir, "nwdaf-c", 10+i, false)
		if stat(t, sc).Size() == st.Size() && stat(t, sk).Size() == kst.Size() {
			break
		}
		sc = ""
	}
	if sc == "" {
		t.Fatal("no same-size renewal issued")
	}
	for _, mv := range [][3]any{{sc, cf, st.ModTime()}, {sk, kf, kst.ModTime()}} {
		if rerr := os.Rename(mv[0].(string), mv[1].(string)); rerr != nil {
			t.Fatal(rerr)
		}
		if cerr := os.Chtimes(mv[1].(string), mv[2].(time.Time), mv[2].(time.Time)); cerr != nil {
			t.Fatal(cerr)
		}
	}
	if cn, aerr := ask(t, c, srv.URL); aerr != nil || cn != "nwdaf-c" {
		t.Errorf("renewal with the same times and sizes: %q %v, want nwdaf-c", cn, aerr)
	}

	// A renewal caught half-written (a certificate without its key): the last good pair stays.
	write(t, cf, []byte("not a certificate"))
	for range 2 { // and stays on the next handshake (logged once)
		if cn, aerr := ask(t, c, srv.URL); aerr != nil || cn != "nwdaf-c" {
			t.Errorf("half-written renewal: %q %v, want the last good pair", cn, aerr)
		}
	}
}

// TestClientCertificateRefused: a client certificate configuration that cannot work is a
// startup error (the NWDAF does not start with mutual TLS half configured).
func TestClientCertificateRefused(t *testing.T) {
	dir := t.TempDir()
	ca := newCA(t)
	cf, kf := ca.issue(t, dir, "a", 2, false)
	_, kf2 := ca.issue(t, dir, "b", 3, false)
	sf, sk := ca.issueWith(t, dir, "server-only", 4, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), x509.ExtKeyUsageServerAuth)
	junk := filepath.Join(dir, "junk.crt")
	write(t, junk, []byte("-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydGlmaWNhdGU=\n-----END CERTIFICATE-----\n"))
	hosts := []string{"mtlf.example:8443"}
	for name, o := range map[string]Options{
		"certificate without key":       {CertFile: cf, CertHosts: hosts},
		"key without certificate":       {KeyFile: kf2, CertHosts: hosts},
		"key of another cert":           {CertFile: cf, KeyFile: kf2, CertHosts: hosts},
		"missing file":                  {CertFile: filepath.Join(dir, "none.crt"), KeyFile: kf2, CertHosts: hosts},
		"not a certificate":             {CertFile: junk, KeyFile: kf, CertHosts: hosts},
		"serverAuth only":               {CertFile: sf, KeyFile: sk, CertHosts: hosts},
		"no host to present it to":      {CertFile: cf, KeyFile: kf},
		"host without port":             {CertFile: cf, KeyFile: kf, CertHosts: []string{"mtlf.example"}},
		"host with a port out of range": {CertFile: cf, KeyFile: kf, CertHosts: []string{"mtlf.example:70000"}},
	} {
		if _, err := New(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New(Options{CertFile: cf, KeyFile: kf, CertHosts: hosts}); err != nil {
		t.Errorf("valid configuration refused: %v", err)
	}
}

// noClientCert is what tlsServer answers when the client presented no certificate.
const noClientCert = "none"

func hostOf(srv *httptest.Server) string { return srv.Listener.Addr().String() }

// TestClientCertificateOnlyToConfiguredHosts: the certificate goes to the configured authority
// only. Another https peer that asks for a client certificate (optional client authentication)
// gets none, also after a request to the configured one (separate connections), and plain
// http works as before.
func TestClientCertificateOnlyToConfiguredHosts(t *testing.T) {
	dir := t.TempDir()
	ca := newCA(t)
	caFile := filepath.Join(dir, "ca.crt")
	write(t, caFile, ca.pem)
	mtlf := tlsServer(t, ca, dir, tls.RequireAndVerifyClientCert)
	other := tlsServer(t, ca, dir, tls.RequestClientCert)
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		if _, err := w.Write([]byte("plain")); err != nil {
			t.Errorf("write: %v", err)
		}
	}))
	t.Cleanup(plain.Close)
	cf, kf := ca.issue(t, dir, "nwdaf-anlf", 2, false)
	c, err := New(Options{Timeout: 5 * time.Second, CAFile: caFile, CertFile: cf, KeyFile: kf, CertHosts: []string{hostOf(mtlf)}})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if cn, err := ask(t, c, mtlf.URL); err != nil || cn != "nwdaf-anlf" {
			t.Errorf("configured MTLF: %q %v, want the client certificate", cn, err)
		}
		if cn, err := ask(t, c, other.URL); err != nil || cn != noClientCert {
			t.Errorf("another peer that asks for a certificate: %q %v, want none presented", cn, err)
		}
	}
	if b, err := ask(t, c, plain.URL); err != nil || b != "plain" {
		t.Errorf("plain http: %q %v", b, err)
	}
}

// TestClientCertificateDisabled: without certFile nothing is presented to anyone, and http and
// https work as before.
func TestClientCertificateDisabled(t *testing.T) {
	dir := t.TempDir()
	ca := newCA(t)
	caFile := filepath.Join(dir, "ca.crt")
	write(t, caFile, ca.pem)
	other := tlsServer(t, ca, dir, tls.RequestClientCert)
	c, err := New(Options{Timeout: 5 * time.Second, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	if cn, err := ask(t, c, other.URL); err != nil || cn != noClientCert {
		t.Errorf("https without a client certificate: %q %v", cn, err)
	}
}

// TestClientCertificateValidity: an expired or not yet valid certificate is a warning, not a
// startup error (a renewed Secret is picked up without a restart), and the MTLF refuses it; a
// certificate close to its end is a warning too.
func TestClientCertificateValidity(t *testing.T) {
	dir := t.TempDir()
	ca := newCA(t)
	caFile := filepath.Join(dir, "ca.crt")
	write(t, caFile, ca.pem)
	now := time.Now()
	for _, tc := range []struct {
		name       string
		from, to   time.Time
		warn       string // substring; "" for none
		mtlfAccept bool
	}{
		{"valid", now.Add(-time.Hour), now.Add(60 * 24 * time.Hour), "", true},
		{"expires soon", now.Add(-time.Hour), now.Add(48 * time.Hour), "expires at", true},
		{"expired", now.Add(-48 * time.Hour), now.Add(-time.Hour), "EXPIRED", false},
		{"not yet valid", now.Add(time.Hour), now.Add(48 * time.Hour), "NOT VALID before", false},
	} {
		cf, kf := ca.issueWith(t, dir, tc.name, 20, tc.from, tc.to, x509.ExtKeyUsageClientAuth)
		pair, err := tls.LoadX509KeyPair(cf, kf)
		if err != nil {
			t.Fatal(err)
		}
		warning, err := checkLeaf(&pair, now)
		if err != nil || (tc.warn == "") != (warning == "") || !strings.Contains(warning, tc.warn) {
			t.Errorf("%s: warning %q, error %v; want %q", tc.name, warning, err, tc.warn)
		}
		mtlf := mtlsServer(t, ca, dir)
		c, err := New(Options{Timeout: 5 * time.Second, CAFile: caFile, CertFile: cf, KeyFile: kf, CertHosts: []string{hostOf(mtlf)}})
		if err != nil {
			t.Errorf("%s: startup refused: %v", tc.name, err)
			continue
		}
		if _, err := ask(t, c, mtlf.URL); (err == nil) != tc.mtlfAccept {
			t.Errorf("%s: MTLF accepted=%v, want %v (%v)", tc.name, err == nil, tc.mtlfAccept, err)
		}
	}
}

// TestAuthorities: the canonical forms the certificate hosts are compared in.
func TestAuthorities(t *testing.T) {
	for in, want := range map[string]string{
		"https://NWDAF-MTLF:8443/x": "nwdaf-mtlf:8443",
		"https://nwdaf-mtlf":        "nwdaf-mtlf:443",
		"https://[::1]:9443":        "[::1]:9443",
	} {
		if got, err := HTTPSAuthority(in); err != nil || got != want {
			t.Errorf("HTTPSAuthority(%q) = %q %v, want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"http://nwdaf-mtlf:8080", "nwdaf-mtlf:8443", "https://"} {
		if _, err := HTTPSAuthority(bad); err == nil {
			t.Errorf("HTTPSAuthority(%q) accepted", bad)
		}
	}
	if got, err := CanonicalAuthority("MTLF.Example:8443"); err != nil || got != "mtlf.example:8443" {
		t.Errorf("CanonicalAuthority: %q %v", got, err)
	}
}
