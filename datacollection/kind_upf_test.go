// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

const (
	upfID   = "0f000000-0000-4000-8000-0000000000f1"
	collUPF = "/nupf-ee/v1/ee-subscriptions"
	evUsage = "USER_DATA_USAGE_MEASURES"
)

// fakeUPF serves Nupf_EventExposure as the UPF fork does: 201 with Location and the granted
// expiry, PATCH 204, DELETE 204; it records the requests.
type fakeUPF struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []recorded
}

func newFakeUPF(t *testing.T) *fakeUPF {
	f := &fakeUPF{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("fake UPF: %v", err)
		}
		f.mu.Lock()
		f.reqs = append(f.reqs, recorded{r.Method, r.URL.Path, r.Header.Get("Content-Type"), body})
		f.mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == collUPF:
			var req gen.CreateEventSubscription
			if err := json.Unmarshal(body, &req); err != nil {
				t.Errorf("fake UPF: body %s: %v", body, err)
			}
			uri := f.srv.URL + collUPF + "/s1"
			w.Header().Set("Location", uri)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			if err := json.NewEncoder(w).Encode(gen.CreatedEventSubscription{Subscription: req.Subscription, SubscriptionId: uri}); err != nil {
				t.Errorf("fake UPF: %v", err)
			}
		case (r.Method == http.MethodPatch || r.Method == http.MethodDelete) && r.URL.Path == collUPF+"/s1":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeUPF) requests(method string) []recorded {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []recorded
	for _, r := range f.reqs {
		if r.Method == method {
			out = append(out, r)
		}
	}
	return out
}

// usageSink records what the data collection passes on.
type usageSink struct {
	mu     sync.Mutex
	usages map[string][]Usage // producer -> reports
	forget []string
}

func (s *usageSink) ObserveUsage(producer string, u Usage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.usages == nil {
		s.usages = map[string][]Usage{}
	}
	s.usages[producer] = append(s.usages[producer], u)
}

func (s *usageSink) Forget(producer string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forget = append(s.forget, producer)
}

func (s *usageSink) of(producer string) []Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Usage(nil), s.usages[producer]...)
}

func startUPF(t *testing.T, sink *usageSink) (*harness, *fakeUPF) {
	upf := newFakeUPF(t)
	h := start(t, setup{
		opts: func(o *Options) {
			o.UPF = UPFConfig{Enabled: true, Period: 30 * time.Second, RequestedExpiry: time.Hour}
			o.UserPlane = sink
		},
		before: func(h *harness) {
			h.inv.Upsert(nfctx.Producer{NfInstanceID: upfID, NfType: consumer.PeerUPF, APIRoot: upf.srv.URL, Source: nfctx.SourceDiscovery}, false)
		},
	})
	h.eventually("UPF_EE ACTIVE", func() bool { return h.state(store.KindUPFEventExposure) == store.StateActive })
	return h, upf
}

// TestUPFSubscription: the request is USER_DATA_USAGE_MEASURES per session, any UE, PERIODIC
// every reportingPeriod, with the requested expiry; renewal is a JSON Patch of the expiry.
func TestUPFSubscription(t *testing.T) {
	h, upf := startUPF(t, &usageSink{})
	posts := upf.requests(http.MethodPost)
	if len(posts) != 1 {
		t.Fatalf("%d POSTs, want 1", len(posts))
	}
	var req gen.CreateEventSubscription
	if err := json.Unmarshal(posts[0].Body, &req); err != nil {
		t.Fatal(err)
	}
	s := req.Subscription
	ev := s.EventList[0]
	if len(s.EventList) != 1 || ev.Type != gen.USERDATAUSAGEMEASURES || ev.GranularityOfMeasurement == nil || *ev.GranularityOfMeasurement != gen.PERSESSION ||
		ev.MeasurementTypes == nil || len(*ev.MeasurementTypes) != 2 || s.AnyUe == nil || !*s.AnyUe || s.NfId != nwdafID ||
		s.EventReportingMode.Trigger != gen.UpfEventTriggerPERIODIC || s.EventReportingMode.RepPeriod == nil || *s.EventReportingMode.RepPeriod != 30 ||
		s.EventReportingMode.Expiry == nil || !s.EventReportingMode.Expiry.Equal(t0.Add(time.Hour)) {
		t.Errorf("subscription %s", posts[0].Body)
	}
	corr := h.sub(store.KindUPFEventExposure).CorrID
	if s.NotifyCorrelationId != corr || s.EventNotifyUri != callbackRoot+"/upf-events/"+corr {
		t.Errorf("notification URI %q / correlation ID %q, want the upf-events callback of %s", s.EventNotifyUri, s.NotifyCorrelationId, corr)
	}
	h.advanceTo(t0.Add(55 * time.Minute)) // past the renewal point (6 minutes before expiry)
	h.eventually("renewal", func() bool { return len(upf.requests(http.MethodPatch)) > 0 })
	patches := upf.requests(http.MethodPatch)
	if len(patches) == 0 || patches[0].ContentType != client.JSONPatch ||
		!strings.Contains(string(patches[0].Body), `"path":"/eventReportingMode/expiry"`) {
		t.Fatalf("renewal %+v, want a JSON Patch of /eventReportingMode/expiry", patches)
	}
}

func upfNotification(corr string, items ...string) []byte {
	return []byte(`{"correlationId":"` + corr + `","notificationItems":[` + strings.Join(items, ",") + `]}`)
}

func upfItem(ip, slice, ul, dl string, ulP, dlP int) string {
	s := `{"eventType":"` + evUsage + `","ueIpv4Addr":"` + ip + `","dnn":"internet",`
	if slice != "" {
		s += `"snssai":` + slice + `,`
	}
	return s + `"timeStamp":"2026-10-19T12:00:30Z","startTime":"2026-10-19T12:00:00Z","userDataUsageMeasurements":[{` +
		`"volumeMeasurement":{"totalVolume":"0 B","ulVolume":"` + ul + `","dlVolume":"` + dl + `","ulNbOfPackets":` + strconv.Itoa(ulP) + `,"dlNbOfPackets":` + strconv.Itoa(dlP) + `},` +
		`"throughputMeasurement":{"ulThroughput":"1.000 Kbps","dlThroughput":"2.000 Kbps"}}]}`
}

// TestUPFUsageReachesTheSink: each session report of an accepted notification reaches the
// sink as its slice, period and counts; a duplicate is not passed on again; nothing of the UE is
// kept (Usage has no field for it).
func TestUPFUsageReachesTheSink(t *testing.T) {
	sink := &usageSink{}
	h, _ := startUPF(t, sink)
	corr := h.sub(store.KindUPFEventExposure).CorrID
	raw := upfNotification(corr,
		upfItem("192.168.100.1", `{"sst":1,"sd":"010203"}`, "1000 B", "1.5 kB", 10, 20),
		upfItem("192.168.100.2", `{"sst":1,"sd":"010203"}`, "0 B", "2 MB", 0, 1500),
		upfItem("192.168.100.3", "", "7 B", "0 B", 1, 0))
	for range 2 {
		pd, err := h.m.Notify(context.Background(), store.KindUPFEventExposure, corr, raw)
		if pd != nil || err != nil {
			t.Fatalf("notification refused: %+v %v", pd, err)
		}
	}
	got := h.sink(sink)
	want := []Usage{
		{Slice: &gen.Snssai{Sst: 1, Sd: ptr("010203")}, ULBytes: 1000, DLBytes: 1500, ULPackets: 10, DLPackets: 20},
		{Slice: &gen.Snssai{Sst: 1, Sd: ptr("010203")}, ULBytes: 0, DLBytes: 2_000_000, ULPackets: 0, DLPackets: 1500},
		{ULBytes: 7, ULPackets: 1},
	}
	if len(got) != len(want) {
		t.Fatalf("%d usage reports, want %d (the duplicate is not passed on): %+v", len(got), len(want), got)
	}
	start, end := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC), time.Date(2026, 10, 19, 12, 0, 30, 0, time.UTC)
	for i, w := range want {
		g := got[i]
		if (g.Slice == nil) != (w.Slice == nil) || (g.Slice != nil && (g.Slice.Sst != w.Slice.Sst || *g.Slice.Sd != *w.Slice.Sd)) ||
			g.ULBytes != w.ULBytes || g.DLBytes != w.DLBytes || g.ULPackets != w.ULPackets || g.DLPackets != w.DLPackets ||
			!g.Start.Equal(start) || !g.At.Equal(end) {
			t.Errorf("report %d: %+v, want %+v over [%s, %s]", i, g, w, start, end)
		}
	}
}

func (h *harness) sink(s *usageSink) []Usage { return s.of(upfID) }

// TestUPFNotificationRefused: a body without items is answered 400 MANDATORY_IE_MISSING; one
// with a volume that is not a TrafficVolume does not decode (the callback answers 400
// INVALID_MSG_FORMAT); neither passes anything on.
func TestUPFNotificationRefused(t *testing.T) {
	sink := &usageSink{}
	h, _ := startUPF(t, sink)
	corr := h.sub(store.KindUPFEventExposure).CorrID
	pd, err := h.m.Notify(context.Background(), store.KindUPFEventExposure, corr, upfNotification(corr))
	if err != nil || pd == nil || pd.Status == nil || *pd.Status != http.StatusBadRequest {
		t.Errorf("no items: answered %+v, %v; want 400", pd, err)
	}
	pd, err = h.m.Notify(context.Background(), store.KindUPFEventExposure, corr,
		upfNotification(corr, upfItem("192.168.100.1", "", "1000 bytes", "0 B", 1, 0)))
	if err == nil || pd != nil {
		t.Errorf("bad volume: answered %+v, %v; want a decode error", pd, err)
	}
	if got := h.sink(sink); len(got) != 0 {
		t.Errorf("refused notifications passed on %+v", got)
	}
}

func TestTrafficVolumeBytes(t *testing.T) {
	for in, want := range map[string]uint64{"0 B": 0, "1234 B": 1234, "1.5 kB": 1500, "2 MB": 2_000_000, "0.25 GB": 250_000_000, "1 TB": 1e12} {
		if got, err := trafficVolumeBytes(in); err != nil || got != want {
			t.Errorf("%q: %d %v, want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "12", "12B", "12 bytes", "-1 B", "x B"} {
		if _, err := trafficVolumeBytes(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// TestUPFPeakRates: throughputStatisticsMeasurement's peak bit rates reach the sink as bit/s;
// a malformed BitRate refuses the notification; reports without it carry no peak.
func TestUPFPeakRates(t *testing.T) {
	item := func(ul, dl string) gen.NotificationItem {
		var it gen.NotificationItem
		raw := `{"eventType":"` + evUsage + `","timeStamp":"2026-10-19T12:00:30Z","userDataUsageMeasurements":[{` +
			`"throughputStatisticsMeasurement":{"ulPeakThroughput":"` + ul + `","dlPeakThroughPut":"` + dl + `"}}]}`
		if err := json.Unmarshal([]byte(raw), &it); err != nil {
			t.Fatal(err)
		}
		return it
	}
	u, err := itemUsage(item("32.000 Kbps", "1.5 Mbps"))
	if err != nil || !u.Peak || u.ULPeakBps != 32_000 || u.DLPeakBps != 1_500_000 {
		t.Errorf("peaks %+v, %v", u, err)
	}
	if _, err = itemUsage(item("32 kbps", "1 bps")); err == nil {
		t.Error("lower-case unit accepted")
	}
	plain, err := itemUsage(gen.NotificationItem{EventType: gen.USERDATAUSAGEMEASURES})
	if err != nil || plain.Peak {
		t.Errorf("no statistics: %+v, %v", plain, err)
	}
}
