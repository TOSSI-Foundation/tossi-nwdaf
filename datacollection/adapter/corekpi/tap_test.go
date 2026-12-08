// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// TestTapReceivesTheSMFEventCounter: the SMF's PDU_SES_EST event counter passes the filter for the
// tap only (no history value), with only the id and dnn labels kept; a failed scrape reaches the
// tap as not ok.
func TestTapReceivesTheSMFEventCounter(t *testing.T) {
	body := smfScrape(10, 1, 4) + "# TYPE " + FamilySMFEstablishedEvents + " counter\n" +
		FamilySMFEstablishedEvents + `{id="smf-a",dnn="internet",extra="x"} 7` + "\n"
	down := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprint(w, body)
	}))
	defer srv.Close()
	clk := &fakeClock{t: time.Date(2026, 11, 16, 10, 0, 5, 0, time.UTC)}
	tgt := Target{Name: tgtSMF, NFType: NFSMF, URL: srv.URL}
	type call struct {
		ok      bool
		samples []CounterSample
	}
	var calls []call
	c, err := New(Options{
		Targets: []Target{tgt}, Clock: clk, Recorder: &rec{scrapes: map[string]int{}, denied: map[string]int{}},
		Tap: func(_ Target, _ time.Time, f map[string]*dto.MetricFamily, ok bool) {
			calls = append(calls, call{ok, CounterSamples(f, FamilySMFEstablishedEvents, "id", "dnn")})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.ScrapeOnce(context.Background(), tgt)
	down = true
	clk.t = clk.t.Add(15 * time.Second)
	c.ScrapeOnce(context.Background(), tgt)
	if len(calls) != 2 || !calls[0].ok || calls[1].ok || len(calls[0].samples) != 1 {
		t.Fatalf("%+v", calls)
	}
	s := calls[0].samples[0]
	if s.Value != 7 || len(s.Labels) != 2 || s.Labels["id"] != "smf-a" || s.Labels["dnn"] != "internet" {
		t.Errorf("%+v", s)
	}
	for _, p := range c.TakePoints(clk.t.Add(time.Hour)) {
		for k := range p.Values {
			if strings.Contains(k, "est_event") {
				t.Errorf("a history value from the tap-only family: %s", k)
			}
		}
	}
}
