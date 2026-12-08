// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSbiClientCertificate: sbiClient.certFile and keyFile are optional, go together, must
// exist, and are for mutual TLS with the MTLF only: they need an https
// analytics.prediction.mtlf.apiRoot (its authority receives the certificate); clientCertHosts are
// host:port and need the certificate. Unset, no client certificate is configured (the default).
func TestSbiClientCertificate(t *testing.T) {
	if c := mustParse(t, minimal).Configuration.SbiClient; c.CertFile != "" || c.KeyFile != "" || len(c.ClientCertHosts) != 0 {
		t.Errorf("default client certificate %q %q %v, want none", c.CertFile, c.KeyFile, c.ClientCertHosts)
	}
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	for _, f := range []string{cert, key} {
		if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mtlf := func(root string) string {
		return "  analytics:\n    engines: [NF_LOAD]\n    history: {enabled: true}\n    prediction:\n      enabled: true\n" +
			"      mtlf: {apiRoot: \"" + root + "\"}\n"
	}
	with := func(sbiClient, extra string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  sbiClient: "+sbiClient+"\n"+extra, 1)
	}
	pair := "certFile: " + cert + ", keyFile: " + key
	c := mustParse(t, with("{"+pair+", clientCertHosts: [nwdaf-mtlf.aether-5gc.svc.cluster.local:8443]}", mtlf("https://nwdaf-mtlf:8443"))).Configuration.SbiClient
	if c.CertFile != cert || c.KeyFile != key || len(c.ClientCertHosts) != 1 {
		t.Errorf("client certificate %q %q %v", c.CertFile, c.KeyFile, c.ClientCertHosts)
	}
	for _, c := range []struct{ name, sbiClient, extra, wantErr string }{
		{"certificate only", "{certFile: " + cert + "}", mtlf("https://nwdaf-mtlf:8443"), "go together"},
		{"key only", "{keyFile: " + key + "}", mtlf("https://nwdaf-mtlf:8443"), "go together"},
		{"missing file", "{certFile: " + filepath.Join(dir, "none") + ", keyFile: " + key + "}", mtlf("https://nwdaf-mtlf:8443"), "sbiClient.certFile"},
		{"no MTLF", "{" + pair + "}", "", "presented only to the MTLF"},
		{"plain-http MTLF", "{" + pair + "}", mtlf("http://nwdaf-mtlf:8080"), "must be an https URI"},
		{"hosts without certificate", "{clientCertHosts: [nwdaf-mtlf:8443]}", mtlf("https://nwdaf-mtlf:8443"), "clientCertHosts needs"},
		{"host without port", "{" + pair + ", clientCertHosts: [nwdaf-mtlf]}", mtlf("https://nwdaf-mtlf:8443"), "must be host:port"},
	} {
		if _, err := parse(t, with(c.sbiClient, c.extra)); err == nil || !strings.Contains(err.Error(), c.wantErr) {
			t.Errorf("%s: error %v, want %q", c.name, err, c.wantErr)
		}
	}
}
