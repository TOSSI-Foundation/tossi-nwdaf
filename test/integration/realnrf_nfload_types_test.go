// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && realnrf

package integration

import (
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestRealNRFNFLoadAllTypes: NF_LOAD for the NF types followed for status and load only
// (dataCollection.nrfLoad.nfTypes), on the real TossiCore NRF image. One synthetic profile per
// type is registered the way the TossiCore NF registers (its Service name as host of its
// primary service), then heart-beats once with load and loadTimeStamp as a load-reporting NF
// does. The NWDAF discovers them without a service filter; GET /analytics answers each
// instance with its load and REGISTERED share, through an nfTypes filter.
func TestRealNRFNFLoadAllTypes(t *testing.T) {
	n := useCleanRealNRF(t)
	nfs := []struct {
		id, nfType, service, host string
		port, load                int
	}{
		{"a5000000-0000-4000-8000-0000000000a5", "AUSF", "nausf-auth", "ausf", 29509, 11},
		{"d0000000-0000-4000-8000-0000000000d5", "UDM", "nudm-sdm", "udm", 29503, 22},
		{"d7000000-0000-4000-8000-0000000000d5", "UDR", "nudr-dr", "udr", 29504, 33},
		{"c0000000-0000-4000-8000-0000000000c5", "PCF", "npcf-am-policy-control", "pcf", 29507, 44},
		{"55000000-0000-4000-8000-0000000000c5", "NSSF", "nnssf-nsselection", "nssf", 29531, 55},
	}
	var types []string
	var filter []gen.NFType
	for _, nf := range nfs {
		n.register(t, producer(nf.id, nf.nfType, nf.service, nf.host, nf.port))
		t.Cleanup(func() { n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+nf.id, nil) })
		ts := time.Now().UTC().Format(time.RFC3339Nano)
		if status, body := n.patchNF(t, nf.id, heartbeat(int64(nf.load), ts)); status != http.StatusOK && status != http.StatusNoContent {
			t.Fatalf("%s heart-beat: %d %.200s", nf.nfType, status, body)
		}
		types = append(types, nf.nfType)
		filter = append(filter, gen.NFType(nf.nfType))
	}

	off := false
	rt := startOnRealNRF(t, n, time.Second, false, func(c *factory.Configuration) {
		c.DataCollection.Amf.Enabled, c.DataCollection.Smf.Enabled = &off, &off
		c.DataCollection.NrfLoad.NfTypes = types
		c.Analytics.Engines = []string{factory.EngineNFLoad}
	})
	b, err := json.Marshal(map[string]any{"nfTypes": filter})
	if err != nil {
		t.Fatal(err)
	}
	query := "http://" + rt.SBIAddr().String() + "/nnwdaf-analyticsinfo/v1/analytics?event-id=NF_LOAD&event-filter=" + url.QueryEscape(string(b))
	got := map[string]gen.NfLoadLevelInformation{}
	waitLong(t, "NF_LOAD for every load-only type", 30*time.Second, func() bool {
		status, body := do(t, http.MethodGet, query, "")
		var d gen.AnalyticsData
		if status != http.StatusOK || json.Unmarshal([]byte(body), &d) != nil || d.NfLoadLevelInfos == nil {
			return false
		}
		clear(got)
		for _, e := range *d.NfLoadLevelInfos {
			if e.NfLoadLevelAverage != nil {
				got[*e.NfInstanceId] = e
			}
		}
		return len(got) == len(nfs)
	})
	for _, nf := range nfs {
		e, ok := got[nf.id]
		switch {
		case !ok:
			t.Errorf("%s %s missing", nf.nfType, nf.id)
		case string(*e.NfType) != nf.nfType || *e.NfLoadLevelAverage != nf.load || *e.NfLoadLevelpeak != nf.load:
			t.Errorf("%s entry %+v, want load %d", nf.nfType, e, nf.load)
		case e.NfStatus == nil || e.NfStatus.StatusRegistered == nil || *e.NfStatus.StatusRegistered != 100:
			t.Errorf("%s status %+v, want 100 %% registered", nf.nfType, e.NfStatus)
		case e.NfCpuUsage != nil || e.NfMemoryUsage != nil:
			t.Errorf("%s CPU/memory usage without a budget: %+v", nf.nfType, e)
		}
	}
	if subs := n.subDocs(t); len(subs) != 0 {
		t.Errorf("NRF status subscriptions %v, want none", subs)
	}
}
