// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package fakepeer

// NRF-reported NF load, NWDAF side, against the fake NRF (logic only; the real NRF's handling of
// heart-beat load is in test/integration/realnrf_load_test.go): the NF status manager hands
// every REGISTERED producer profile it reads, from NFDiscover and from NFStatusNotify, to the
// load observer, and the NRF-load store keeps the load.

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
)

const amfType = string(gen.NFTypeAMF)

func withLoad(p map[string]any, load int, ts string) map[string]any {
	p["load"] = load
	if ts != "" {
		p["loadTimeStamp"] = ts
	}
	return p
}

func TestLoadObserverGetsProducerProfiles(t *testing.T) {
	for _, mode := range []fakenrf.Mode{fakenrf.ThreeGPP, fakenrf.TossiCore} {
		t.Run(modeName[mode], func(t *testing.T) {
			store := nrfload.New(time.Hour, nil, nil)
			var seen []string
			h := startManagerObserving(t, mode, true, func(p gen.NrfDiscNFProfile) {
				seen = append(seen, p.NfInstanceId)
				store.Observe(p)
			})
			if len(seen) == 0 {
				t.Fatal("the initial discovery reached no observer")
			}

			// A heart-beat with load, then a discovery: the value is stored with the NF's time
			// (recent: the store keeps an hour, by the source's time and the real clock).
			beat := time.Now().UTC().Truncate(time.Second)
			h.nrf.Store(withLoad(fakenrf.ProducerProfile(amf1, amfType, "namf-evts", "10.0.0.1", 29518), 37, beat.Format(time.RFC3339)))
			h.reconcile(t)
			waitUntil(t, "the AMF's load", func() bool { return len(store.Series(amf1)) == 1 })
			m := store.Series(amf1)[0]
			if m.Value != 37 || m.Scope.NFType != amfType || !m.Time.Equal(beat) {
				t.Errorf("AMF load %+v", m)
			}

			// NF_PROFILE_CHANGED from a producer that reports load (3GPP NRF; the TossiCore NRF
			// sends no notification for a heart-beat): read from the notification's profile.
			if err := h.nrf.RegisterProducer(withLoad(fakenrf.ProducerProfile(amf2, amfType, "namf-evts", "10.0.0.3", 29518), 12, beat.Add(time.Second).Format(time.RFC3339))); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "the new AMF's load", func() bool { return len(store.Series(amf2)) == 1 })

			// The NWDAF's own profile is never observed.
			for _, id := range seen {
				if id == nwdafID {
					t.Error("the NWDAF's own profile reached the observer")
				}
			}
		})
	}
}
