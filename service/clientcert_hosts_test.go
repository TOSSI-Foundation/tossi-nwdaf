// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package service

import (
	"slices"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
)

// TestClientCertHosts: the SBI client certificate goes to the MTLF's https apiRoot (port 443 when
// absent) and to sbiClient.clientCertHosts only; without a certificate, to nobody.
func TestClientCertHosts(t *testing.T) {
	cfg := func(cert, root string, extra ...string) *factory.Configuration {
		c := &factory.Configuration{SbiClient: &factory.SbiClient{CertFile: cert, KeyFile: cert, ClientCertHosts: extra}}
		c.Analytics = &factory.Analytics{Prediction: &factory.Prediction{Mtlf: &factory.Mtlf{ApiRoot: root}}}
		return c
	}
	for _, tc := range []struct {
		name string
		c    *factory.Configuration
		want []string
	}{
		{"no certificate", cfg("", "https://nwdaf-mtlf:8443"), nil},
		{"MTLF apiRoot", cfg("c.pem", "https://NWDAF-MTLF:8443/"), []string{"nwdaf-mtlf:8443"}},
		{"default port", cfg("c.pem", "https://nwdaf-mtlf"), []string{"nwdaf-mtlf:443"}},
		{
			"with the FQDN", cfg("c.pem", "https://nwdaf-mtlf:8443", "nwdaf-mtlf.aether-5gc.svc.cluster.local:8443"),
			[]string{"nwdaf-mtlf:8443", "nwdaf-mtlf.aether-5gc.svc.cluster.local:8443"},
		},
		{"plain-http MTLF (refused by the configuration check)", cfg("c.pem", "http://nwdaf-mtlf:8080"), nil},
	} {
		if got := clientCertHosts(tc.c); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
