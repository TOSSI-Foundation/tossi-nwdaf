// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// fakeMetricsAPI serves metrics.k8s.io PodMetrics for namespace aether-5gc over TLS, dated
// now, and answers status when it is not 200.
type fakeMetricsAPI struct {
	srv    *httptest.Server
	status atomic.Int32
	token  string
	reads  atomic.Int32
}

func newFakeMetricsAPI(t *testing.T, token string) *fakeMetricsAPI {
	t.Helper()
	f := &fakeMetricsAPI{token: token}
	f.status.Store(http.StatusOK)
	f.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.reads.Add(1)
		if r.URL.Path != "/apis/metrics.k8s.io/v1beta1/namespaces/aether-5gc/pods" || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if s := int(f.status.Load()); s != http.StatusOK {
			w.WriteHeader(s)
			return
		}
		ts := time.Now().UTC().Add(-2 * time.Second).Format(time.RFC3339)
		item := func(name, app, cpu, mem string) map[string]any {
			return map[string]any{
				"metadata":   map[string]any{"name": name, "namespace": "aether-5gc", "labels": map[string]string{"app": app, "release": "tossi-core"}},
				"timestamp":  ts,
				"window":     "15s",
				"containers": []any{map[string]any{"name": app, "usage": map[string]string{"cpu": cpu, "memory": mem}}},
			}
		}
		if err := json.NewEncoder(w).Encode(map[string]any{
			"kind": "PodMetricsList", "apiVersion": "metrics.k8s.io/v1beta1",
			"items": []any{item("amf-1", "amf", "31506418n", "26592Ki"), item("smf-1", "smf", "36683535n", "30740Ki")},
		}); err != nil {
			return
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeMetricsAPI) configure(t *testing.T) func(*factory.Configuration) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	tok := filepath.Join(dir, "token")
	if err := os.WriteFile(tok, []byte(f.token), 0o600); err != nil {
		t.Fatal(err)
	}
	return func(c *factory.Configuration) {
		rm := c.DataCollection.ResourceMetrics
		enabled := true
		rm.Enabled = &enabled
		rm.ApiServer, rm.Namespace, rm.CaFile, rm.TokenFile = f.srv.URL, "aether-5gc", ca, tok
		// Below the loader's 10 s floor (set after validation), to keep the test short.
		rm.Interval, rm.Timeout = 200*time.Millisecond, 150*time.Millisecond
		c.DataCollection.StartDelay = 0
	}
}

func metricsBody(t *testing.T, addr string) string {
	t.Helper()
	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+addr+"/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestResourceMetricsSampling: with resourceMetrics enabled the NWDAF reads the metrics API
// over TLS with the ServiceAccount token, keeps provenance-tagged measurements, and counts its
// reads, while staying ready and alive.
func TestResourceMetricsSampling(t *testing.T) {
	api := newFakeMetricsAPI(t, "sa-token")
	rt := startRuntime(t, "http", nil, nil, api.configure(t))
	if rt.ResourceMetrics == nil {
		t.Fatal("resource metrics not started")
	}

	deadline := time.Now().Add(15 * time.Second)
	var amf []observation.Measurement
	for time.Now().Before(deadline) {
		if amf = rt.ResourceMetrics.Series("amf", observation.NFCPUUsage); len(amf) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(amf) == 0 {
		t.Fatalf("no AMF CPU sample after 15 s (%d API reads)", api.reads.Load())
	}
	m := amf[0]
	if m.Value < 0.0315 || m.Value > 0.0316 || m.Unit != observation.UnitCores || m.Scope.NFType != amfType ||
		m.Prov.Collector != "kubernetes/metrics.k8s.io" || m.Prov.Basis != observation.BasisMapped3GPP ||
		m.Prov.Interval != 15*time.Second || m.Prov.Collected.IsZero() {
		t.Errorf("AMF sample %+v", m)
	}
	// The fake NRF knows no AMF: the NF type is mapped, the instance is not.
	if m.Scope.NFInstanceID != "" || !m.Prov.Quality.Has(observation.QualityInstanceUnresolved) {
		t.Errorf("AMF instance %q quality %v, want unresolved", m.Scope.NFInstanceID, m.Prov.Quality)
	}

	body := metricsBody(t, rt.MetricsAddr().String())
	for _, want := range []string{
		`nwdaf_resource_metrics_polls_total{result="ok"}`,
		`nwdaf_resource_metrics_samples_total{result="stored",workload="amf"}`,
		`nwdaf_resource_metrics_samples_total{result="missing",workload="nrf"}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
	if code, _ := readyz(t, rt); code != http.StatusOK {
		t.Errorf("/readyz = %d", code)
	}

	// Access withdrawn (the Role removed): reads are refused and counted, the data already
	// sampled stays, and the NWDAF stays ready: resource metrics never gate readiness.
	api.status.Store(http.StatusForbidden)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(metricsBody(t, rt.MetricsAddr().String()), `nwdaf_resource_metrics_polls_total{result="forbidden"}`) {
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(metricsBody(t, rt.MetricsAddr().String()), `nwdaf_resource_metrics_polls_total{result="forbidden"}`) {
		t.Error("forbidden reads not counted")
	}
	if _, err := rt.ResourceMetrics.Status(); err == nil {
		t.Error("Status() reports no error while the API refuses")
	}
	if len(rt.ResourceMetrics.Series("amf", observation.NFCPUUsage)) == 0 {
		t.Error("sampled data dropped after a refused read")
	}
	if code, _ := readyz(t, rt); code != http.StatusOK {
		t.Errorf("/readyz = %d while the metrics API refuses", code)
	}
}

// Disabled (the default), nothing reads the metrics API.
func TestResourceMetricsDisabledByDefault(t *testing.T) {
	rt := startRuntime(t, "http", nil, nil)
	if rt.ResourceMetrics != nil {
		t.Fatal("resource metrics started without being enabled")
	}
	if strings.Contains(metricsBody(t, rt.MetricsAddr().String()), `nwdaf_resource_metrics_polls_total{`) {
		t.Error("polls counted while disabled")
	}
}
