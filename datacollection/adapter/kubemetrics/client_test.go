// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package kubemetrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testNamespace = "aether-5gc"
	appAMF        = "amf"
	nfAMF         = "AMF"
	testServer    = "https://h:6443"
)

// fixture is a PodMetricsList of an TossiCore deployment (five of its pods): the AMF, SMF and
// NRF, the five-container UPF pod, and the Kafka pod, which has no app label.
func fixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "podmetrics-aether-5gc.json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type apiServer struct {
	mu      sync.Mutex
	status  int
	body    []byte
	paths   []string
	auths   []string
	accepts []string
}

func (a *apiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.paths = append(a.paths, r.Method+" "+r.URL.Path)
	a.auths = append(a.auths, r.Header.Get("Authorization"))
	a.accepts = append(a.accepts, r.Header.Get("Accept"))
	status, body := a.status, a.body
	a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		return
	}
}

func newTestClient(t *testing.T, srv *httptest.Server, token string) *Client {
	t.Helper()
	o := ClientOptions{Server: srv.URL, Namespace: testNamespace, HTTP: srv.Client()}
	if token != "" {
		o.TokenFile = filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(o.TokenFile, []byte(token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c, err := NewClient(o)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClientListDecodesTheLabShape(t *testing.T) {
	api := &apiServer{status: http.StatusOK, body: fixture(t)}
	srv := httptest.NewTLSServer(api)
	defer srv.Close()
	c := newTestClient(t, srv, "tok-1")

	list, err := c.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := api.paths, []string{"GET /apis/metrics.k8s.io/v1beta1/namespaces/aether-5gc/pods"}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("requests %v, want %v", got, want)
	}
	if api.auths[0] != "Bearer tok-1" || api.accepts[0] != "application/json" {
		t.Errorf("headers Authorization %q Accept %q", api.auths[0], api.accepts[0])
	}
	if len(list.Items) != 5 {
		t.Fatalf("%d items, want 5", len(list.Items))
	}
	amf := list.Items[0]
	if amf.Metadata.Labels["app"] != appAMF || amf.Window != "18.54s" ||
		!amf.Timestamp.Equal(time.Date(2026, 10, 24, 8, 18, 11, 0, time.UTC)) ||
		amf.Containers[0].Usage["cpu"] != "31506418n" || amf.Containers[0].Usage["memory"] != "26592Ki" {
		t.Errorf("AMF item decoded as %+v", amf)
	}
	for _, it := range list.Items {
		if it.Metadata.Name == "upf-0" && len(it.Containers) != 5 {
			t.Errorf("upf-0 has %d containers, want 5", len(it.Containers))
		}
	}
}

func TestClientRereadsTheTokenOnEveryRequest(t *testing.T) {
	api := &apiServer{status: http.StatusOK, body: fixture(t)}
	srv := httptest.NewTLSServer(api)
	defer srv.Close()
	c := newTestClient(t, srv, "old")
	if _, err := c.List(context.Background()); err != nil {
		t.Fatal(err)
	}
	// kubelet rotates the projected token in place.
	if err := os.WriteFile(c.tokenFile, []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.List(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.auths[0] != "Bearer old" || api.auths[1] != "Bearer new" {
		t.Errorf("Authorization headers %q", api.auths)
	}
}

func TestClientErrors(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"401", http.StatusUnauthorized, `{}`, ErrForbidden},
		{"403 (no Role)", http.StatusForbidden, `{"kind":"Status"}`, ErrForbidden},
		{"404 (API not installed)", http.StatusNotFound, `{}`, ErrUnavailable},
		{"503 (APIService unavailable)", http.StatusServiceUnavailable, `{}`, ErrUnavailable},
		{"other kind", http.StatusOK, `{"kind":"PodList","apiVersion":"v1","items":[]}`, ErrInvalidResponse},
		{"not JSON", http.StatusOK, `<html>`, ErrInvalidResponse},
		{"wrong field type", http.StatusOK, `{"kind":"PodMetricsList","apiVersion":"metrics.k8s.io/v1beta1","items":{}}`, ErrInvalidResponse},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(&apiServer{status: c.status, body: []byte(c.body)})
			defer srv.Close()
			if _, err := newTestClient(t, srv, "").List(context.Background()); !errors.Is(err, c.want) {
				t.Errorf("error %v, want %v", err, c.want)
			}
		})
	}

	t.Run("500", func(t *testing.T) {
		srv := httptest.NewTLSServer(&apiServer{status: http.StatusInternalServerError})
		defer srv.Close()
		err := func() error { _, err := newTestClient(t, srv, "").List(context.Background()); return err }()
		if err == nil || errors.Is(err, ErrForbidden) || errors.Is(err, ErrUnavailable) || errors.Is(err, ErrInvalidResponse) {
			t.Errorf("error %v, want a plain HTTP 500 error", err)
		}
	})

	t.Run("oversized body", func(t *testing.T) {
		big := make([]byte, maxBodyBytes+10)
		for i := range big {
			big[i] = ' '
		}
		srv := httptest.NewTLSServer(&apiServer{status: http.StatusOK, body: big})
		defer srv.Close()
		if _, err := newTestClient(t, srv, "").List(context.Background()); !errors.Is(err, ErrInvalidResponse) {
			t.Errorf("error %v, want ErrInvalidResponse", err)
		}
	})

	t.Run("missing token file", func(t *testing.T) {
		srv := httptest.NewTLSServer(&apiServer{status: http.StatusOK, body: fixture(t)})
		defer srv.Close()
		c, err := NewClient(ClientOptions{Server: srv.URL, Namespace: "ns", TokenFile: filepath.Join(t.TempDir(), "absent"), HTTP: srv.Client()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.List(context.Background()); !errors.Is(err, ErrForbidden) {
			t.Errorf("error %v, want ErrForbidden", err)
		}
	})

	t.Run("context deadline", func(t *testing.T) {
		block := make(chan struct{})
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-block:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(block)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if _, err := newTestClient(t, srv, "").List(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestNewClientValidates(t *testing.T) {
	for _, o := range []ClientOptions{
		{Server: "", Namespace: "ns"},
		{Server: "ftp://h", Namespace: "ns"},
		{Server: testServer, Namespace: ""},
		{Server: testServer, Namespace: "ns", CAFile: filepath.Join(t.TempDir(), "absent")},
	} {
		if _, err := NewClient(o); err == nil {
			t.Errorf("NewClient(%+v) succeeded, want an error", o)
		}
	}
	bad := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(bad, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClient(ClientOptions{Server: testServer, Namespace: "ns", CAFile: bad}); err == nil {
		t.Error("NewClient accepted a CA file without a certificate")
	}
}

func TestInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	if got, err := InClusterServer(); err != nil || got != "https://10.43.0.1:443" {
		t.Errorf("InClusterServer() = %q, %v", got, err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if _, err := InClusterServer(); err == nil {
		t.Error("InClusterServer() succeeded outside a pod")
	}
	f := filepath.Join(t.TempDir(), "namespace")
	if err := os.WriteFile(f, []byte("aether-5gc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := InClusterNamespace(f); err != nil || got != testNamespace {
		t.Errorf("InClusterNamespace() = %q, %v", got, err)
	}
	if err := os.WriteFile(f, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InClusterNamespace(f); err == nil {
		t.Error("InClusterNamespace accepted an empty file")
	}
}
