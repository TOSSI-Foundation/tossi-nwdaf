// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
)

// TestRuntimeServesNnwdaf: the running NWDAF mounts the Nnwdaf services of
// serviceNameList (over HTTP/1.1 and h2c alike) and rejects invalid requests with
// ProblemDetails; a service left out of serviceNameList is an unknown API; the inbound request
// metric counts the routes.
func TestRuntimeServesNnwdaf(t *testing.T) {
	sub := `{"eventSubscriptions":[{"event":"NF_LOAD"}],"notificationURI":"http://consumer.example.org/n"}`
	do := func(t *testing.T, c *http.Client, method, url, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(b)
	}

	t.Run("both services", func(t *testing.T) {
		rt := startRuntime(t, "http", nil, nil)
		base := "http://" + rt.SBIAddr().String()
		for name, c := range map[string]*http.Client{
			"HTTP/1.1": client(protocols(true, false, false), nil),
			"h2c":      client(protocols(false, false, true), nil),
		} {
			if status, body := do(t, c, http.MethodPost, base+"/nnwdaf-eventssubscription/v1/subscriptions", sub); status != 400 ||
				!strings.Contains(body, `"MANDATORY_IE_INCORRECT"`) {
				t.Errorf("%s POST: %d %s", name, status, body)
			}
			if status, body := do(t, c, http.MethodGet, base+"/nnwdaf-analyticsinfo/v1/analytics?event-id=NF_LOAD", ""); status != 400 ||
				!strings.Contains(body, `"MANDATORY_QUERY_PARAM_INCORRECT"`) {
				t.Errorf("%s GET: %d %s", name, status, body)
			}
			if status, body := do(t, c, http.MethodDelete, base+"/nnwdaf-eventssubscription/v1/subscriptions/s1", ""); status != 404 ||
				!strings.Contains(body, `"SUBSCRIPTION_NOT_FOUND"`) {
				t.Errorf("%s DELETE: %d %s", name, status, body)
			}
		}
		resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.MetricsAddr().String()+"/metrics")
		if err != nil {
			t.Fatal(err)
		}
		metrics := readAll(t, resp)
		for _, want := range []string{
			`nwdaf_sbi_inbound_requests_total{api="nnwdaf-eventssubscription",method="POST",route="/nnwdaf-eventssubscription/v1/subscriptions",status="400"} 2`,
			`nwdaf_sbi_inbound_requests_total{api="nnwdaf-analyticsinfo",method="GET",route="/nnwdaf-analyticsinfo/v1/analytics",status="400"} 2`,
			`nwdaf_sbi_inbound_requests_total{api="nnwdaf-eventssubscription",method="DELETE",route="/nnwdaf-eventssubscription/v1/subscriptions/:subscriptionId",status="404"} 2`,
		} {
			if !strings.Contains(metrics, want+"\n") {
				t.Errorf("/metrics lacks %q", want)
			}
		}
	})

	t.Run("serviceNameList limits the services", func(t *testing.T) {
		rt := startRuntime(t, "http", nil, nil, func(c *factory.Configuration) {
			c.ServiceNameList = []string{"nnwdaf-analyticsinfo"}
		})
		base := "http://" + rt.SBIAddr().String()
		c := client(protocols(true, false, false), nil)
		if status, body := do(t, c, http.MethodPost, base+"/nnwdaf-eventssubscription/v1/subscriptions", sub); status != 400 ||
			!strings.Contains(body, `"INVALID_API"`) {
			t.Errorf("unlisted service: %d %s", status, body)
		}
		if status, _ := do(t, c, http.MethodGet, base+"/nnwdaf-analyticsinfo/v1/analytics?event-id=NF_LOAD", ""); status != 400 {
			t.Errorf("listed service: %d", status)
		}
	})
}
