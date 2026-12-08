// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestRuntimeNsiLoad: the runtime with SLICE_LOAD_LEVEL and NSI_LOAD_LEVEL runs one slice
// collector (one SMF subscription for the slice), and answers NSI_LOAD_LEVEL with the
// LOAD_LEVEL_INFORMATION level of the same samples and numOfPduSess when its subset is asked for;
// a refused attribute is answered 400. No SUPI on /metrics.
func TestRuntimeNsiLoad(t *testing.T) {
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
			{NfType: string(gen.NFTypeSMF), NfInstanceId: "51000000-0000-4000-8000-0000000000c1", ApiRoot: srv.URL},
		}
		c.Analytics.Engines = []string{factory.EngineSliceLoad, factory.EngineNsiLoad}
		c.Analytics.SliceLoad.Slices = []factory.SliceCapacity{{Sst: 1, Sd: "010203", Capacity: 12}}
		c.Analytics.SliceLoad.SampleInterval = time.Second
	})
	waitReady(t, rt)
	base := "http://" + rt.SBIAddr().String() + "/nnwdaf-analyticsinfo/v1/analytics?"
	nsi := base + url.Values{
		"event-id":     {"NSI_LOAD_LEVEL"},
		"event-filter": {`{"nsiIdInfos": [{"snssai": {"sst": 1, "sd": "010203"}}], "listOfAnaSubsets": ["NUM_OF_PDU_SESS_ESTBL"]}`},
	}.Encode()
	var d gen.AnalyticsData
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, body := do(t, http.MethodGet, nsi, "")
		if status == http.StatusOK && json.Unmarshal([]byte(body), &d) == nil && d.NsiLoadLevelInfos != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no NSI_LOAD_LEVEL analytics: %d %s", status, body)
		}
		time.Sleep(200 * time.Millisecond)
	}
	info := (*d.NsiLoadLevelInfos)[0]
	if info.LoadLevelInformation != 25 || deref(info.Snssai.Sd) != "010203" || info.NumOfPduSess == nil ||
		info.NumOfPduSess.Number != 3 || info.NumOfPduSess.Variance != 0 {
		t.Errorf("NSI %+v (numOfPduSess %+v), want level 25 of 3 sessions in 12, mean 3, variance 0", info, info.NumOfPduSess)
	}
	var sl gen.AnalyticsData
	slices := base + "event-id=LOAD_LEVEL_INFORMATION&event-filter=%7B%22anySlice%22%3Atrue%7D"
	if status, body := do(t, http.MethodGet, slices, ""); status != http.StatusOK ||
		json.Unmarshal([]byte(body), &sl) != nil || (*sl.SliceLoadLevelInfos)[0].LoadLevelInformation != info.LoadLevelInformation {
		t.Errorf("LOAD_LEVEL_INFORMATION %d %s, want the NSI level %d", status, body, info.LoadLevelInformation)
	}
	refused := base + url.Values{"event-id": {"NSI_LOAD_LEVEL"}, "event-filter": {`{"snssais": [{"sst": 1, "sd": "010203"}]}`}}.Encode()
	if status, body := do(t, http.MethodGet, refused, ""); status != http.StatusBadRequest || !strings.Contains(body, "event-filter/snssais") {
		t.Errorf("snssais: %d %s, want 400 naming event-filter/snssais", status, body)
	}
	if got := smf.snssai; len(got) != 1 || got[0] != "1-010203" {
		t.Errorf("SMF subscriptions %v, want one for the slice (one collector for both engines)", got)
	}
	resp, err := get(t, client(protocols(true, false, false), nil), "http://"+rt.MetricsAddr().String()+"/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metrics := readAll(t, resp)
	for _, want := range []string{
		`nwdaf_analytics_requests_total{event="NSI_LOAD_LEVEL",result="ok"}`,
		`nwdaf_analytics_requests_total{event="NSI_LOAD_LEVEL",result="rejected"} 1`,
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
}
