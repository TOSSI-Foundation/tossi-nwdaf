// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//
//go:build integration && realnrf

package integration

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/service"
)

// TestRealNRFMLModelMonitorAdvertised: an NWDAF that serves Nnwdaf_MLModelMonitor (predictions
// from an MTLF; here an MTLF that is not running) registers it with the real TossiCore NRF v3.1.2:
// the NRF accepts the profile, stores the service with version v1 / 1.0.2, and discovery by
// service-names=nnwdaf-mlmodelmonitor returns this NWDAF; deregistration removes it.
func TestRealNRFMLModelMonitorAdvertised(t *testing.T) {
	n := useRealNRF(t)
	t.Setenv("NF_ID", "")
	yaml := configYAML("http", nil) + `  analytics:
    engines: [NF_LOAD]
    history: {enabled: true}
    prediction: {enabled: true, mtlf: {apiRoot: "http://127.0.0.1:1"}}
`
	cfg, err := factory.Parse([]byte(yaml), "realnrf-mlmonitor.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.Configuration
	c.Sbi.Port, c.MetricsPort = 0, 0
	c.NrfUri = n.url
	c.ResolvedRegisterAddr = loopback
	rt, err := service.NewRuntime(c, "realnrf-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	id := c.ResolvedNfInstanceId
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		ctx, cancel := contextWithTimeout(10 * time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Logf("shutdown: %v", err)
		}
	}
	t.Cleanup(stop)
	waitLong(t, "registration with the real NRF", 30*time.Second, func() bool {
		status, _ := n.do(t, http.MethodGet, "/nnrf-nfm/v1/nf-instances/"+id, nil)
		return status == http.StatusOK
	})
	type svc struct {
		ServiceName string `json:"serviceName"`
		Versions    []struct {
			APIVersionInURI string `json:"apiVersionInUri"`
			APIFullVersion  string `json:"apiFullVersion"`
		} `json:"versions"`
	}
	var stored struct {
		NfServices    []svc          `json:"nfServices"`
		NfServiceList map[string]svc `json:"nfServiceList"`
	}
	_, body := n.do(t, http.MethodGet, "/nnrf-nfm/v1/nf-instances/"+id, nil)
	if err := json.Unmarshal([]byte(body), &stored); err != nil {
		t.Fatalf("stored profile: %v", err)
	}
	all := append([]svc(nil), stored.NfServices...)
	for _, s := range stored.NfServiceList {
		all = append(all, s)
	}
	found := false
	for _, s := range all {
		if s.ServiceName == "nnwdaf-mlmodelmonitor" {
			found = len(s.Versions) == 1 && s.Versions[0].APIVersionInURI == "v1" && s.Versions[0].APIFullVersion == "1.0.2"
		}
	}
	if !found {
		t.Fatalf("the NRF stored no nnwdaf-mlmodelmonitor v1/1.0.2: %s", body)
	}
	status, disc := n.do(t, http.MethodGet,
		"/nnrf-disc/v1/nf-instances?target-nf-type=NWDAF&requester-nf-type=NWDAF&service-names=nnwdaf-mlmodelmonitor", nil)
	var res struct {
		NfInstances []struct {
			NfInstanceID string `json:"nfInstanceId"`
		} `json:"nfInstances"`
	}
	if err := json.Unmarshal([]byte(disc), &res); status != http.StatusOK || err != nil || len(res.NfInstances) != 1 ||
		res.NfInstances[0].NfInstanceID != id {
		t.Fatalf("discovery by service-names: HTTP %d %s", status, disc)
	}
	t.Logf("stored with nnwdaf-mlmodelmonitor v1/1.0.2 and discovered by service name")
	stop()
	waitLong(t, "deregistration", 30*time.Second, func() bool {
		status, _ := n.do(t, http.MethodGet, "/nnrf-nfm/v1/nf-instances/"+id, nil)
		return status == http.StatusNotFound
	})
}
