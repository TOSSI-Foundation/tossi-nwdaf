// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// fakeSliceSMF answers Nsmf_EventExposure like the TossiCore SMF with the Event Exposure
// changes does for the slice collector: 201 with PduSessionStatus negotiated, then the
// immediate report (est PDU_SES_EST) as notifications over h2c. It is a logic-level
// stand-in, not the SMF code.
type fakeSliceSMF struct {
	t      *testing.T
	est    int
	mu     sync.Mutex
	log    []string
	snssai []string
}

func (f *fakeSliceSMF) handler(root func() string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.log = append(f.log, r.Method)
		f.mu.Unlock()
		switch r.Method {
		case http.MethodPost:
			var req gen.NsmfEventExposure
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.mu.Lock()
			f.snssai = append(f.snssai, fmt.Sprintf("%d-%s", req.Snssai.Sst, deref(req.Snssai.Sd)))
			n := len(f.snssai)
			f.mu.Unlock()
			id := fmt.Sprint(n)
			sf := features.Of(consumer.SmfFeaturePduSessionStatus, consumer.SmfFeatureES3XX).String()
			req.SubId, req.SupportedFeatures = &id, &sf
			w.Header().Set("Location", root()+"/nsmf-event-exposure/v1/subscriptions/"+id)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			if err := json.NewEncoder(w).Encode(req); err != nil {
				f.t.Errorf("201 body: %v", err)
			}
			go f.report(req)
		case http.MethodPut:
			w.Header().Set("Content-Type", "application/json")
			if _, err := io.Copy(w, r.Body); err != nil {
				f.t.Errorf("PUT body: %v", err)
			}
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		}
	})
}

// report sends the immediate report: one notification per established session.
func (f *fakeSliceSMF) report(req gen.NsmfEventExposure) {
	c := client(protocols(false, false, true), nil)
	for i := 0; i < f.est; i++ {
		supi := "imsi-001019999999911" // synthetic; must not leave the collector
		body, err := json.Marshal(gen.NsmfEventExposureNotification{NotifId: req.NotifId, EventNotifs: []gen.NsmfEventNotification{{
			Event: gen.SmfEventPDUSESEST, TimeStamp: time.Now().UTC(), Supi: &supi, PduSeId: &[]int{i + 1}[0],
		}}})
		if err != nil {
			f.t.Error(err)
			return
		}
		post, err := http.NewRequestWithContext(f.t.Context(), http.MethodPost, req.NotifUri, strings.NewReader(string(body)))
		if err != nil {
			f.t.Error(err)
			return
		}
		post.Header.Set("Content-Type", "application/json")
		resp, err := c.Do(post)
		if err != nil {
			f.t.Errorf("notification: %v", err)
			return
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			f.t.Errorf("notification answered %d", resp.StatusCode)
		}
	}
}

func (f *fakeSliceSMF) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.log...)
}

// TestRuntimeSliceLoad: the runtime with SLICE_LOAD_LEVEL subscribes at a (static) SMF with
// the slice filter, counts the immediate report on its own callback, answers
// LOAD_LEVEL_INFORMATION, exposes no SUPI on /metrics, and deletes the subscription at
// shutdown.
func TestRuntimeSliceLoad(t *testing.T) {
	smf := &fakeSliceSMF{t: t, est: 3}
	var root string
	srv := h2cServer(t, smf.handler(func() string { return root }))
	root = srv.URL

	rt := startRuntime(t, "http", nil, nil, func(c *factory.Configuration) {
		off := false
		c.ResolvedRegisterAddr = loopback
		c.DataCollection.StartDelay = 100 * time.Millisecond
		c.DataCollection.Smf = &factory.SmfCollection{Enabled: &off}
		c.DataCollection.Amf = &factory.AmfCollection{Enabled: &off}
		c.DataCollection.StaticProducers = []factory.StaticProducer{
			{NfType: "SMF", NfInstanceId: "51000000-0000-4000-8000-0000000000b9", ApiRoot: srv.URL},
		}
		c.Analytics.Engines = []string{factory.EngineSliceLoad}
		c.Analytics.SliceLoad.Slices = []factory.SliceCapacity{{Sst: 1, Sd: "010203", Capacity: 12}}
		c.Analytics.SliceLoad.SampleInterval = time.Second
	})
	waitReady(t, rt)
	base := "http://" + rt.SBIAddr().String()
	var d gen.AnalyticsData
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, body := do(t, http.MethodGet, base+"/nnwdaf-analyticsinfo/v1/analytics?event-id=LOAD_LEVEL_INFORMATION", "")
		if status == http.StatusOK && json.Unmarshal([]byte(body), &d) == nil && d.SliceLoadLevelInfos != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no slice load analytics: %d %s", status, body)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if s := (*d.SliceLoadLevelInfos)[0]; s.LoadLevelInformation != 25 || s.Snssais[0].Sst != 1 || deref(s.Snssais[0].Sd) != "010203" {
		t.Errorf("slice %+v, want 3 of 12 sessions = 25", s)
	}
	if got := smf.snssai; len(got) != 1 || got[0] != "1-010203" {
		t.Errorf("SMF subscriptions %v", got)
	}

	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.MetricsAddr().String()+"/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metrics := readAll(t, resp)
	for _, want := range []string{
		"nwdaf_slice_load_subscriptions 1\n",
		`nwdaf_slice_load_events_total{event="PDU_SES_EST",result="counted"} 3` + "\n",
		`nwdaf_analytics_requests_total{event="LOAD_LEVEL_INFORMATION",result="ok"}`,
	} {
		if !strings.Contains(metrics, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	if strings.Contains(metrics, "001019999999911") {
		t.Error("the SUPI appears on /metrics")
	}

	ctx, cancel := contextWithTimeout(10 * time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(smf.requests(), " "); got != "POST DELETE" {
		t.Errorf("SMF requests %q, want POST DELETE", got)
	}
}

func do(t *testing.T, method, target, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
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

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
