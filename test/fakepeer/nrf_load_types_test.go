// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package fakepeer

// NF types followed for status and load only (dataCollection.nrfLoad.nfTypes), against the
// fake NRF (logic only; the real NRF is in test/integration/realnrf_nfload_test.go): they
// are discovered without a service filter, their status and load reach the observers, they
// enter the inventory with the API root of their primary service, and they get neither a
// status subscription nor any other NRF request than NFDiscover.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/callback"
	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfstatus"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
	"github.com/gin-gonic/gin"
)

// loadOnly is one producer of a load-only NF type, as TossiCore registers it: its Service name
// as the host of its primary service.
type loadOnly struct {
	id, nfType, service, host string
	port, load                int
}

var loadOnlyProducers = []loadOnly{
	{"a5000000-0000-4000-8000-0000000000a1", "AUSF", "nausf-auth", "ausf", 29509, 11},
	{"d0000000-0000-4000-8000-0000000000d1", "UDM", "nudm-sdm", "udm", 29503, 22},
	{"d7000000-0000-4000-8000-0000000000d7", "UDR", "nudr-dr", "udr", 29504, 33},
	{"c0000000-0000-4000-8000-0000000000c1", "PCF", "npcf-am-policy-control", "pcf", 29507, 44},
	{"55000000-0000-4000-8000-000000000055", "NSSF", "nnssf-nsselection", "nssf", 29531, 55},
}

// An AUSF that offers none of the services the NWDAF knows: discovered, observed, but left out
// of the inventory (no API root to map its pods with).
const ausfWithoutAuth = "a5000000-0000-4000-8000-0000000000a2"

// A UPF as the UPF fork registers it (pkg/nrf): no SBI service, upfInfo, load in the profile.
// Discovered and observed like the others; it has no API root, so it stays out of the inventory.
const upfID = "0f000000-0000-4000-8000-0000000000f1"

func upfProfile(load int, beat string) map[string]any {
	return withLoad(map[string]any{
		"nfInstanceId": upfID, "nfType": "UPF", "nfStatus": "REGISTERED", "fqdn": "upf.aether-5gc.svc.cluster.local",
		"upfInfo": map[string]any{
			"sNssaiUpfInfoList": []any{map[string]any{
				"sNssai": map[string]any{"sst": 1, "sd": "010203"}, "dnnUpfInfoList": []any{map[string]any{"dnn": "internet"}},
			}},
			"interfaceUpfInfoList": []any{map[string]any{"interfaceType": "N3", "ipv4EndpointAddresses": []any{"192.168.252.3"}}},
		},
	}, load, beat)
}

func TestLoadOnlyNfTypes(t *testing.T) {
	for _, mode := range []fakenrf.Mode{fakenrf.ThreeGPP, fakenrf.TossiCore} {
		t.Run(modeName[mode], func(t *testing.T) {
			nrf := fakenrf.New(t, fakenrf.Options{Mode: mode})
			nrf.Store(fakenrf.ProducerProfile(amf1, "AMF", "namf-evts", "10.0.0.1", 29518))
			nrf.Store(fakenrf.ProducerProfile(smf1, "SMF", "nsmf-event-exposure", "10.0.0.2", 29508))
			beat := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339)
			var types []gen.NFType
			for _, p := range loadOnlyProducers {
				nrf.Store(withLoad(fakenrf.ProducerProfile(p.id, p.nfType, p.service, p.host, p.port), p.load, beat))
				types = append(types, gen.NFType(p.nfType))
			}
			nrf.Store(withLoad(fakenrf.ProducerProfile(ausfWithoutAuth, "AUSF", "nausf-sorprotection", "ausf2", 29509), 66, beat))
			nrf.Store(upfProfile(7, beat))
			types = append(types, gen.NFTypeUPF)

			store := nrfload.New(time.Hour, nil, nil)
			var mu sync.Mutex
			discovered := map[string]int{}
			inv := nfctx.NewInventory()
			gin.SetMode(gin.TestMode)
			engine := gin.New()
			var m *nfstatus.Manager
			engine.POST("/"+callback.API+"/"+callback.Version+callback.NFStatusNotifyPath,
				func(c *gin.Context) { callback.NFStatusNotify(m)(c) })
			srv := httptest.NewServer(engine)
			t.Cleanup(srv.Close)
			m = nfstatus.New(nfstatus.Options{
				NRF:                 consumer.NewNRF(nrf.URL(), newClient(t, client.Options{})),
				Inventory:           inv,
				NfTypes:             []gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF},
				LoadNfTypes:         types,
				StatusSubscriptions: true,
				NotifyURI:           srv.URL + "/" + callback.API + "/" + callback.Version + callback.NFStatusNotifyPath,
				NfInstanceID:        nwdafID,
				ReconcileInterval:   time.Minute,
				RetryInterval:       10 * time.Second,
				Clock:               clock.NewManual(time.Unix(0, 0)),
				Deviations:          newDeviations(),
				LoadObserver:        store.Observe,
				DiscoveryObserver: func(nfType string, profiles []gen.NrfDiscNFProfile) {
					store.ObserveDiscovery(nfType, profiles)
					mu.Lock()
					discovered[nfType]++
					mu.Unlock()
				},
			})
			ctx, cancel := context.WithCancel(context.Background())
			go m.Run(ctx)
			t.Cleanup(func() { cancel(); <-m.Done() })

			waitUntil(t, "the load of every load-only producer", func() bool {
				for _, p := range loadOnlyProducers {
					if len(store.Series(p.id)) != 1 {
						return false
					}
				}
				return len(store.Series(ausfWithoutAuth)) == 1 && len(store.Series(upfID)) == 1
			})
			if s := store.Series(upfID)[0]; int(s.Value) != 7 || s.Scope.NFType != "UPF" {
				t.Errorf("UPF load %+v, want 7", s)
			}
			if len(store.StatusSamples(upfID)) == 0 {
				t.Error("UPF: no NF status sample")
			}
			if got := inv.Producers("UPF"); len(got) != 0 {
				t.Errorf("UPF in the inventory without an API root: %+v", got)
			}
			for _, p := range loadOnlyProducers {
				if s := store.Series(p.id)[0]; int(s.Value) != p.load || s.Scope.NFType != p.nfType {
					t.Errorf("%s load %+v, want %d", p.nfType, s, p.load)
				}
				if len(store.StatusSamples(p.id)) == 0 {
					t.Errorf("%s: no NF status sample", p.nfType)
				}
				got := inv.Producers(p.nfType)
				i := slices.IndexFunc(got, func(q nfctx.Producer) bool { return q.NfInstanceID == p.id })
				if i < 0 {
					t.Errorf("%s %s not in the inventory: %+v", p.nfType, p.id, got)
					continue
				}
				if want := "http://" + p.host + ":" + strconv.Itoa(p.port); got[i].APIRoot != want {
					t.Errorf("%s API root %q, want %q", p.nfType, got[i].APIRoot, want)
				}
			}
			// Discovered without a service filter, so observed, but without an API root.
			if len(store.StatusSamples(ausfWithoutAuth)) == 0 {
				t.Error("the AUSF without nausf-auth was not observed: the discovery was filtered")
			}
			for _, q := range inv.Producers("AUSF") {
				if q.NfInstanceID == ausfWithoutAuth {
					t.Error("the AUSF without nausf-auth entered the inventory")
				}
			}

			// Status subscriptions stay with the Event Exposure producers.
			if subs := nrf.StatusSubscriptions(); len(subs) != 2 {
				t.Errorf("status subscriptions %v, want the AMF and SMF ones only", subs)
			}
			for _, r := range nrf.Requests() {
				if r.Method != http.MethodGet && r.Method != http.MethodPost {
					t.Errorf("unexpected NRF request %s %s", r.Method, r.Path)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			for _, p := range loadOnlyProducers {
				if discovered[p.nfType] == 0 {
					t.Errorf("%s never discovered", p.nfType)
				}
			}
			if discovered["UPF"] == 0 {
				t.Error("UPF never discovered")
			}
		})
	}
}
