// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

// The generic Event Exposure callback (EventNotify, RegisterEventExposure) against the typed AMF
// and SMF callbacks it replaces in the runtime. Both run against a real datacollection.Manager with
// an in-memory store and a fake recorder, so these are logic-level tests of the NWDAF only.

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/gin-gonic/gin"
)

// counts is a datacollection.Recorder (and StateRecorder) that counts every call.
type counts struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *counts) inc(parts ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n[strings.Join(parts, "/")]++
}

func (c *counts) ObservePeerDeviation(peer, kind string) { c.inc("deviation", peer, kind) }
func (c *counts) SetEESubscriptions(kind, state string, n int) {
	c.inc("gauge", kind, state, fmt.Sprint(n))
}
func (c *counts) ObserveEESubscribe(kind, result string)    { c.inc("subscribe", kind, result) }
func (c *counts) ObserveEENotification(kind, result string) { c.inc("notification", kind, result) }
func (c *counts) ObserveEEReport(kind, event string)        { c.inc("report", kind, event) }
func (c *counts) ObserveEEReportState(kind, event, access, state, source string) {
	c.inc("state", kind, event, access, state, source)
}

func (c *counts) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.n)
}

// collector is a manager that has not run yet, with one AMF and one SMF subscription in its store
// (correlation IDs "a1" and "s1"), as recovery would find them.
type collector struct {
	m   *datacollection.Manager
	st  store.Store
	rec *counts
}

func newCollector(t *testing.T) collector {
	t.Helper()
	t0 := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	c := collector{st: memory.New(memory.Options{}), rec: &counts{n: map[string]int{}}}
	c.m = datacollection.New(datacollection.Options{
		Store: c.st, Inventory: nfctx.NewInventory(), NfInstanceID: "72874f82-aeb4-5e55-82b9-4707e6c33e61",
		CallbackRoot: "http://nwdaf.example.org:29520/nnwdaf-callback/v1", Recorder: c.rec,
		AMF: datacollection.AMFConfig{Enabled: true, Events: []gen.AmfEvent{{Type: gen.REGISTRATIONSTATEREPORT}}},
		SMF: datacollection.SMFConfig{Enabled: true, Events: []gen.SmfEvent{gen.SmfEventPDUSESEST}},
	})
	for _, s := range []struct {
		corr string
		kind store.Kind
		nf   string
	}{{"a1", store.KindAMFEventExposure, string(gen.NFTypeAMF)}, {"s1", store.KindSMFEventExposure, string(gen.NFTypeSMF)}} {
		producer := "a1000000-0000-4000-8000-0000000000" + strings.ToLower(s.nf[:2])
		if _, err := c.st.Subscriptions().Create(context.Background(), store.Subscription{
			CorrID: s.corr, Key: store.SubscriptionKey(s.kind, producer, ""), Kind: s.kind, ProducerNfType: s.nf,
			ProducerNfInstanceID: producer, State: store.StateActive, CreatedAt: t0, UpdatedAt: t0,
			SchemaVersion: store.SchemaVersion,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// accepted is the number of notifications accepted (D-ALL-7 P1: processed in memory, not stored).
func (c collector) accepted() int {
	n := 0
	for k, v := range c.rec.snapshot() {
		if strings.HasPrefix(k, "notification/") && strings.HasSuffix(k, "/accepted") {
			n += v
		}
	}
	return n
}

// router is the callback group as the runtime builds it (sbi.Group, with its media-type check).
func router(register func(*gin.RouterGroup)) *gin.Engine {
	gin.SetMode(gin.TestMode)
	e := gin.New()
	register(sbi.Group(e, API, Version))
	return e
}

// The callback paths of the two stored subscriptions.
const (
	amfA1 = "/amf-events/a1"
	smfS1 = "/smf-events/s1"
	// jsonType is the Content-Type of the requests, but one.
	jsonType = "application/json"
)

// TestEventNotifyMatchesTheTypedCallbacks: the same requests, in the same order, to the typed
// AMF/SMF callbacks and to the catalogue-registered generic ones, each with its own manager: the
// same status, headers and body for every request, and the same metrics and stored notifications
// at the end.
func TestEventNotifyMatchesTheTypedCallbacks(t *testing.T) {
	typed, generic := newCollector(t), newCollector(t)
	typedRouter := router(func(g *gin.RouterGroup) {
		g.POST(AMFEventsPath, AMFEventNotify(typed.m))
		g.POST(SMFEventsPath, SMFEventNotify(typed.m))
	})
	genericRouter := router(func(g *gin.RouterGroup) { RegisterEventExposure(g, generic.m) })

	const (
		amfReport = `{"type":"REGISTRATION_STATE_REPORT","state":{"active":true},"timeStamp":"2026-10-19T12:00:05Z",` +
			`"rmInfoList":[{"rmState":"REGISTERED","accessType":"3GPP_ACCESS"}]}`
		smfEvent = `{"event":"PDU_SES_EST","timeStamp":"2026-10-19T12:00:06Z"}`
	)
	cases := []struct{ name, path, contentType, body string }{
		{"AMF stored", amfA1, jsonType, ` {"notifyCorrelationId":"a1","reportList":[` + amfReport + `]} `},
		{"AMF duplicate", amfA1, jsonType, `{"notifyCorrelationId":"a1","reportList":[` + amfReport + `]}`},
		{
			"AMF unexpected event", amfA1, jsonType,
			`{"notifyCorrelationId":"a1","reportList":[{"type":"LOCATION_REPORT","state":{"active":true},"timeStamp":"2026-10-19T12:00:07Z"}]}`,
		},
		{"AMF unknown subscription", "/amf-events/zz", jsonType, `{"notifyCorrelationId":"zz"}`},
		{"AMF correlation ID missing", amfA1, jsonType, `{}`},
		{"AMF correlation ID differs", amfA1, jsonType, `{"notifyCorrelationId":"other"}`},
		{"AMF at an SMF subscription", "/amf-events/s1", jsonType, `{"notifyCorrelationId":"s1"}`},
		{"AMF empty", amfA1, jsonType, "  "},
		{"AMF malformed", amfA1, jsonType, `{"notifyCorrelationId":`},
		{"AMF array", amfA1, jsonType, `[]`},
		{"AMF number", amfA1, jsonType, `5`},
		{"AMF null", amfA1, jsonType, `null`},
		{"AMF wrong attribute type", amfA1, jsonType, `{"notifyCorrelationId":5}`},
		{"AMF wrong nested type", amfA1, jsonType, `{"notifyCorrelationId":"a1","reportList":[{"type":7}]}`},
		{"AMF wrong media type", amfA1, "text/plain", `{"notifyCorrelationId":"a1"}`},
		{"SMF stored", smfS1, jsonType, `{"notifId":"s1","eventNotifs":[` + smfEvent + `]}`},
		{"SMF duplicate", smfS1, jsonType, `{"notifId":"s1","eventNotifs":[` + smfEvent + `]}`},
		{"SMF unexpected event", smfS1, jsonType, `{"notifId":"s1","eventNotifs":[{"event":"QOS_MON","timeStamp":"2026-10-19T12:00:08Z"}]}`},
		{"SMF eventNotifs missing, unknown subscription", "/smf-events/zz", jsonType, `{"notifId":"zz"}`},
		{"SMF notifId missing", smfS1, jsonType, `{"eventNotifs":[]}`},
		{"SMF notifId differs", smfS1, jsonType, `{"notifId":"other","eventNotifs":[]}`},
		{"SMF at an AMF subscription", "/smf-events/a1", jsonType, `{"notifId":"a1","eventNotifs":[]}`},
		{"SMF malformed", smfS1, jsonType, `{"notifId":"s1",`},
		{"SMF wrong attribute type", smfS1, jsonType, `{"notifId":"s1","eventNotifs":{}}`},
		{"SMF wrong nested type", smfS1, jsonType, `{"notifId":"s1","eventNotifs":[{"event":7}]}`},
		{"unknown callback", "/udm-events/a1", jsonType, `{}`},
	}
	for _, tc := range cases {
		var got [2]*httptest.ResponseRecorder
		for i, r := range []*gin.Engine{typedRouter, genericRouter} {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/"+API+"/"+Version+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			got[i] = httptest.NewRecorder()
			r.ServeHTTP(got[i], req)
		}
		ty, ge := got[0], got[1]
		if ty.Code != ge.Code || ty.Header().Get("Content-Type") != ge.Header().Get("Content-Type") || ty.Body.String() != ge.Body.String() {
			t.Errorf("%s:\n typed   %d %q %s\n generic %d %q %s", tc.name, ty.Code, ty.Header().Get("Content-Type"), ty.Body,
				ge.Code, ge.Header().Get("Content-Type"), ge.Body)
		}
	}
	if ty, ge := typed.rec.snapshot(), generic.rec.snapshot(); !maps.Equal(ty, ge) {
		t.Errorf("metrics differ:\n typed   %v\n generic %v", ty, ge)
	}
	if ty, ge := typed.accepted(), generic.accepted(); ty != ge || ge != 4 {
		t.Errorf("accepted notifications: typed %d, generic %d; want 4 each", ty, ge)
	}
}

// TestRegisterEventExposure: one POST route per producer kind of the catalogue, at the paths the
// AMF and SMF callbacks have always had, registered beside the other callback routes; registering
// them a second time panics instead of being ignored.
func TestRegisterEventExposure(t *testing.T) {
	gin.SetMode(gin.TestMode)
	e := gin.New()
	g := sbi.Group(e, API, Version)
	g.POST(NFStatusNotifyPath, func(*gin.Context) {})
	g.POST(SMFSliceEventsPath, func(*gin.Context) {})
	sink := newCollector(t).m
	RegisterEventExposure(g, sink)
	var got []string
	for _, r := range e.Routes() {
		got = append(got, r.Method+" "+r.Path)
	}
	sort.Strings(got)
	root := "/" + API + "/" + Version
	want := []string{
		"POST " + root + AMFEventsPath, "POST " + root + NFStatusNotifyPath, "POST " + root + SMFEventsPath, "POST " + root + SMFSliceEventsPath,
		"POST " + root + UPFEventsPath,
	}
	if !slices.Equal(got, want) {
		t.Errorf("routes %v, want %v", got, want)
	}
	if len(eekind.All) != 3 || EventsPath(eekind.All[0]) != AMFEventsPath || EventsPath(eekind.All[1]) != SMFEventsPath ||
		EventsPath(eekind.All[2]) != UPFEventsPath {
		t.Errorf("EventsPath of the catalogue: %v", eekind.All)
	}
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "already registered") {
			t.Errorf("a second registration: %v, want gin's duplicate-route panic", r)
		}
	}()
	RegisterEventExposure(g, sink)
}
