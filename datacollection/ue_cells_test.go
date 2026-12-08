// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// The TAI and cell of an AMF LOCATION_REPORT reach the UeCells sink
// (ueprivate, which pseudonymises the SUPI at once) and nothing else; only those two location
// fields are taken from the report.

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// cellA is the NR cell identity of the test reports.
const cellA = "00000001A"

type cellSink struct {
	mu  sync.Mutex
	got []string
}

func (s *cellSink) ObserveCell(supi string, tai gen.Tai, cell string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, supi+" "+tai.Tac+" "+cell)
}

func TestLocationReportToUeCells(t *testing.T) {
	sink := &cellSink{}
	supi := fmt.Sprintf("imsi-00101%010d", rand.Int64N(1e10)) // synthetic, made at run time
	filters := []gen.LocationFilter{gen.LocationFilterCELLID}
	h := start(t, setup{
		amfMode: modeSDCore, amfEnabled: true,
		opts: func(o *Options) {
			o.UeCells = sink
			o.AMF.Events = append(o.AMF.Events, gen.AmfEvent{Type: gen.LOCATIONREPORT, LocationFilterList: &filters})
		},
	})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	corr := h.sub(store.KindAMFEventExposure).CorrID
	raw := `{"notifyCorrelationId":"` + corr + `","reportList":[{"type":"LOCATION_REPORT","state":{"active":true},` +
		`"timeStamp":"2026-11-28T10:00:05Z","anyUe":true,"supi":"` + supi + `","location":{"nrLocation":{` +
		`"tai":{"plmnId":{"mcc":"001","mnc":"01"},"tac":"000001"},` +
		`"ncgi":{"plmnId":{"mcc":"001","mnc":"01"},"nrCellId":"` + cellA + `"},` +
		`"ueLocationTimestamp":"2026-11-28T10:00:04Z","geographicalInformation":"0000000000000000"}}}]}`
	if pd := h.m.AmfNotification(context.Background(), corr, []byte(raw), notification[gen.AmfEventNotification](t, raw)); pd != nil {
		t.Fatalf("notification: %+v", *pd)
	}
	sink.mu.Lock()
	got := append([]string(nil), sink.got...)
	sink.mu.Unlock()
	if len(got) != 1 || got[0] != supi+" 000001 00101-00000001a" {
		t.Errorf("%d observations, or not the SUPI, TAI and cell sent (values not printed)", len(got))
	}
	// A report of an event that was not subscribed does not reach the sink.
	other := strings.Replace(raw, "LOCATION_REPORT", "REGISTRATION_STATE_REPORT", 1)
	if pd := h.m.AmfNotification(context.Background(), corr, []byte(other), notification[gen.AmfEventNotification](t, other)); pd != nil {
		t.Fatalf("notification: %+v", *pd)
	}
	if sink.mu.Lock(); len(sink.got) != 1 {
		t.Errorf("an unsubscribed report reached the sink (%d observations)", len(sink.got))
	}
	sink.mu.Unlock()
}

// TestCellOfTakesTaiAndCellOnly: nothing but the TAI and the cell leaves the report.
func TestCellOfTakesTaiAndCellOnly(t *testing.T) {
	ts := time.Now()
	geo := "0000000000000000"
	loc := gen.UserLocation{NrLocation: &gen.NrLocation{
		Tai:                 gen.Tai{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"},
		Ncgi:                gen.Ncgi{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, NrCellId: cellA},
		UeLocationTimestamp: &ts, GeographicalInformation: &geo,
	}}
	c := cellOf("x", loc)
	if c == nil || c.cell != "00101-00000001a" || c.tai.Tac != "000001" {
		t.Fatalf("cellOf %+v", c)
	}
	if s := fmt.Sprintf("%+v", *c); strings.Contains(s, geo) || strings.Contains(s, ts.Format("15:04")) {
		t.Errorf("more than the TAI and cell taken: %s", s)
	}
	if cellOf("x", gen.UserLocation{N3gaLocation: &gen.N3gaLocation{}}) != nil {
		t.Error("a non-3GPP location taken")
	}
}

// TestLocationReportLeavesNoIdentity: a LOCATION_REPORT goes through the whole intake
// (callback rules, duplicate check, counting, the pseudonymised windows) and the SUPI and the UE's
// cell-level location are found nowhere afterwards: not in any log line at any level, not in any
// stored record, not in any metric label, not in the windows' state. Run-time synthetic SUPI.
func TestLocationReportLeavesNoIdentity(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	sugar := zap.New(core).Sugar()
	saved := []**zap.SugaredLogger{&logger.EeLog, &logger.CallbackLog, &logger.ConsumerLog, &logger.ProducerLog, &logger.AppLog, &logger.DbLog}
	old := make([]*zap.SugaredLogger, len(saved))
	for i, p := range saved {
		old[i], *p = *p, sugar
	}
	t.Cleanup(func() {
		for i, p := range saved {
			*p = old[i]
		}
	})
	windows := ueprivate.New(ueprivate.Options{Classifiers: map[string]ueprivate.Classifier{"PP": ueprivate.PingPong(2)}})
	supi := fmt.Sprintf("imsi-00101%010d", rand.Int64N(1e10))
	filters := []gen.LocationFilter{gen.LocationFilterCELLID}
	h := start(t, setup{
		amfMode: modeSDCore, amfEnabled: true,
		opts: func(o *Options) {
			o.UeCells = cellsInto{windows}
			o.AMF.Events = append(o.AMF.Events, gen.AmfEvent{Type: gen.LOCATIONREPORT, LocationFilterList: &filters})
		},
	})
	h.eventually("AMF ACTIVE", func() bool { return h.state(store.KindAMFEventExposure) == store.StateActive })
	corr := h.sub(store.KindAMFEventExposure).CorrID
	for _, cell := range []string{cellA, "00000002B", cellA} {
		raw := `{"notifyCorrelationId":"` + corr + `","reportList":[{"type":"LOCATION_REPORT","state":{"active":true},` +
			`"timeStamp":"2026-11-28T10:00:05Z","anyUe":true,"supi":"` + supi + `","gpsi":"msisdn-` + supi[5:] + `","location":{"nrLocation":{` +
			`"tai":{"plmnId":{"mcc":"001","mnc":"01"},"tac":"000001"},"ncgi":{"plmnId":{"mcc":"001","mnc":"01"},"nrCellId":"` + cell + `"}}}}]}`
		for range 2 { // the second is a duplicate
			if pd := h.m.AmfNotification(context.Background(), corr, []byte(raw), notification[gen.AmfEventNotification](t, raw)); pd != nil {
				t.Fatalf("notification: %+v", *pd)
			}
		}
	}
	digits := supi[len("imsi-"):]
	var everything strings.Builder
	for _, e := range logs.All() {
		fmt.Fprintf(&everything, "%s %v\n", e.Message, e.ContextMap())
	}
	subs, err := h.st.Subscriptions().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	stored, err := json.Marshal(subs)
	if err != nil {
		t.Fatal(err)
	}
	everything.Write(stored)
	h.rec.mu.Lock()
	fmt.Fprintf(&everything, "%v %v %v %v %v", h.rec.notifs, h.rec.reports, h.rec.states, h.rec.gauge, h.rec.attempts)
	h.rec.mu.Unlock()
	fmt.Fprintf(&everything, "%+v", windows)
	for what, needle := range map[string]string{"the SUPI": digits, "a cell": "00000001a", "another cell": "00000002b"} {
		if strings.Contains(strings.ToLower(everything.String()), needle) {
			t.Errorf("%s found in logs, store, metric labels or window state", what) // never print the value
		}
	}
	if logs.Len() == 0 {
		t.Error("no log line captured: the check would be vacuous")
	}
}

// cellsInto feeds the windows as service.ueCells does (TAI key form of uecount.TAIKey).
type cellsInto struct{ w *ueprivate.Windows }

func (c cellsInto) ObserveCell(supi string, tai gen.Tai, cell string) {
	c.w.ObserveCell(supi, tai.PlmnId.Mcc+"-"+tai.PlmnId.Mnc+"-"+strings.ToLower(tai.Tac), cell)
}
