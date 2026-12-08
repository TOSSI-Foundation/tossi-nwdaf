// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && realnrf

package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestRealNRFNFLoadAnalytics: the NWDAF runtime with the NF_LOAD engine on the real TossiCore
// NRF image. A test AMF heart-beats its load the way a load-reporting AMF does (load +
// loadTimeStamp); the NWDAF learns it from NRF discovery only. The test checks that
//   - the NRF accepts and returns the nwdafInfo that advertises NF_LOAD;
//   - GET /analytics answers the reported load and the REGISTERED share;
//   - a THRESHOLD subscription is notified once when the load crosses its level;
//   - after NFDeregister the instance's status share turns unregistered (missing from
//     discovery), not "idle".
func TestRealNRFNFLoadAnalytics(t *testing.T) {
	n := useCleanRealNRF(t)
	const amf = "a2000000-0000-4000-8000-0000000000a2"
	n.register(t, producer(amf, "AMF", "namf-evts", "127.0.0.2", 29518))
	t.Cleanup(func() { n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+amf, nil) })

	var load atomic.Int64
	load.Store(37)
	stopBeats := make(chan struct{})
	beatsDone := make(chan struct{})
	go func() {
		defer close(beatsDone)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			ts := time.Now().UTC().Format(time.RFC3339Nano)
			if status, body := n.patchNF(t, amf, heartbeat(load.Load(), ts)); status != http.StatusOK && status != http.StatusNoContent {
				t.Errorf("AMF heart-beat: %d %.200s", status, body)
				return
			}
			select {
			case <-stopBeats:
				return
			case <-tick.C:
			}
		}
	}()
	stop := sync.OnceFunc(func() { close(stopBeats); <-beatsDone })
	t.Cleanup(stop)

	// The consumer accepts h2c: the NWDAF's SBI client uses prior-knowledge h2c for http://
	// peers (TS 29.500 HTTP/2), as the TossiCore NFs do. An HTTP/1.1-only server sees only the
	// connection preface ("PRI *", empty body).
	var mu sync.Mutex
	var notes [][]byte
	consumer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read the notification: %v", err)
		}
		if r.Method != http.MethodPost || r.ProtoMajor != 2 || r.URL.Path != "/notify" {
			t.Errorf("notification request %s %s %s", r.Method, r.Proto, r.URL.Path)
		}
		mu.Lock()
		notes = append(notes, b)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	consumer.Config.Protocols = protocols(true, false, true)
	consumer.Start()
	defer consumer.Close()

	off := false
	rt := startOnRealNRF(t, n, time.Second, false, func(c *factory.Configuration) {
		c.DataCollection.Amf.Enabled, c.DataCollection.Smf.Enabled = &off, &off // the test AMF has no Event Exposure
		c.Analytics.Engines = []string{factory.EngineNFLoad}
		c.Analytics.EvaluationInterval, c.Analytics.ThresholdWindow = 5*time.Second, 10*time.Second
	})
	base := "http://" + rt.SBIAddr().String()

	nwdafID := "72874f82-aeb4-5e55-82b9-4707e6c33e61"
	// Consumers find the NWDAF by discovery, which returns camelCase; NFProfileRetrieval
	// serialises the profile's top-level keys as Go field names ("NwdafInfo"), so it is only
	// logged.
	var info string
	waitLong(t, "nwdafInfo with NF_LOAD in discovery", 15*time.Second, func() bool {
		b, err := json.Marshal(n.discoveredProfile(t, "NWDAF", nwdafID)["nwdafInfo"])
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != info {
			t.Logf("nwdafInfo in NFDiscover: %s", b)
		}
		info = string(b)
		return strings.Contains(info, `"nwdafEvents":["NF_LOAD"]`) && strings.Contains(info, `"eventIds":["NF_LOAD"]`)
	})
	if status, body := n.do(t, http.MethodGet, "/nnrf-nfm/v1/nf-instances/"+nwdafID, nil); status == http.StatusOK {
		var p map[string]any
		if json.Unmarshal([]byte(body), &p) == nil {
			b, err := json.Marshal(p["NwdafInfo"])
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("NwdafInfo in NFProfileRetrieval: %s", b)
		}
	}

	query := base + "/nnwdaf-analyticsinfo/v1/analytics?event-id=NF_LOAD&tgt-ue=" + url.QueryEscape(`{"anyUe":true}`) + "&event-filter=" +
		url.QueryEscape(`{"nfInstanceIds":["`+amf+`"]}`)
	var entry gen.NfLoadLevelInformation
	waitLong(t, "NF_LOAD analytics with the reported load", 20*time.Second, func() bool {
		status, body := do(t, http.MethodGet, query, "")
		var d gen.AnalyticsData
		if status != http.StatusOK || json.Unmarshal([]byte(body), &d) != nil || d.NfLoadLevelInfos == nil {
			return false
		}
		entry = (*d.NfLoadLevelInfos)[0]
		return entry.NfLoadLevelAverage != nil
	})
	if *entry.NfInstanceId != amf || *entry.NfType != gen.NFTypeAMF || *entry.NfLoadLevelAverage != 37 ||
		*entry.NfLoadLevelpeak != 37 || entry.NfStatus == nil || *entry.NfStatus.StatusRegistered != 100 {
		t.Errorf("AMF entry %+v status %+v", entry, entry.NfStatus)
	}
	if entry.NfCpuUsage != nil || entry.NfMemoryUsage != nil {
		t.Errorf("CPU/memory usage without assigned resources: %+v", entry)
	}

	sub := fmt.Sprintf(`{"eventSubscriptions": [{"event": "NF_LOAD", "tgtUe": {"anyUe": true}, "nfInstanceIds": ["%s"], "nfLoadLvlThds": [{"nfLoadLevel": 60}]}],`+
		` "notificationURI": "%s/notify", "notifCorrId": "realnrf-1"}`, amf, consumer.URL)
	status, body := do(t, http.MethodPost, base+"/nnwdaf-eventssubscription/v1/subscriptions", sub)
	if status != http.StatusCreated {
		t.Fatalf("subscribe: %d %s", status, body)
	}
	time.Sleep(6 * time.Second) // one evaluation below the level: nothing is sent
	mu.Lock()
	early := len(notes)
	mu.Unlock()
	if early != 0 {
		t.Errorf("%d notifications while the load is below the level", early)
	}

	load.Store(80)
	waitLong(t, "the threshold notification", 40*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(notes) > 0
	})
	mu.Lock()
	first := notes[0]
	mu.Unlock()
	var got []gen.NnwdafEventsSubscriptionNotification
	if err := json.Unmarshal(first, &got); err != nil || len(got) != 1 || got[0].EventNotifications == nil {
		t.Fatalf("notification %s: %v", first, err)
	}
	en := (*got[0].EventNotifications)[0]
	if en.Event != gen.NwdafEventNFLOAD || en.NfLoadLevelInfos == nil || *(*en.NfLoadLevelInfos)[0].NfLoadLevelAverage < 60 ||
		deref(got[0].NotifCorrId) != "realnrf-1" {
		t.Errorf("notification %s", first)
	}
	t.Logf("threshold notification: %s", first)
	time.Sleep(11 * time.Second) // still above: the crossing is not repeated
	mu.Lock()
	repeated := len(notes)
	mu.Unlock()
	if repeated != 1 {
		t.Errorf("%d notifications for one crossing", repeated)
	}

	stop()
	n.deregister(t, amf)
	waitLong(t, "the deregistered AMF counted as unregistered", 20*time.Second, func() bool {
		status, body := do(t, http.MethodGet, query, "")
		var d gen.AnalyticsData
		if status != http.StatusOK || json.Unmarshal([]byte(body), &d) != nil || d.NfLoadLevelInfos == nil {
			return false
		}
		s := (*d.NfLoadLevelInfos)[0].NfStatus
		return s != nil && s.StatusUnregistered != nil && *s.StatusUnregistered > 0
	})
}
