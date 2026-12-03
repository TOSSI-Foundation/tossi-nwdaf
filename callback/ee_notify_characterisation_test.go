// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

// Characterisation tests for all-NF stage 2 (the producer-kind registry): the HTTP answers of the
// AMF and SMF Event Exposure callbacks today, pinned before the refactor. ProblemDetails bodies
// are compared as decoded JSON; the body handed to the sink byte for byte (it is stored as
// received).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/gin-gonic/gin"
)

// eeSink records what the callbacks hand over and answers with answer.
type eeSink struct {
	answer *gen.ProblemDetails
	calls  []eeCall
}

type eeCall struct {
	kind, corrID string
	raw          []byte
	amf          gen.AmfEventNotification
	smf          gen.NsmfEventExposureNotification
}

func (s *eeSink) AmfNotification(_ context.Context, corrID string, raw []byte, n gen.AmfEventNotification) *gen.ProblemDetails {
	s.calls = append(s.calls, eeCall{kind: "AMF", corrID: corrID, raw: raw, amf: n})
	return s.answer
}

func (s *eeSink) SmfNotification(_ context.Context, corrID string, raw []byte, n gen.NsmfEventExposureNotification) *gen.ProblemDetails {
	s.calls = append(s.calls, eeCall{kind: "SMF", corrID: corrID, raw: raw, smf: n})
	return s.answer
}

// The callback paths of the cases, with correlation ID "c".
const (
	amfPath = "/amf-events/c"
	smfPath = "/smf-events/c"
)

// postEE sends body to the AMF or SMF callback of a router built as the runtime builds it.
func postEE(t *testing.T, s *eeSink, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	cb := r.Group("/" + API + "/" + Version)
	cb.POST(AMFEventsPath, AMFEventNotify(s))
	cb.POST(SMFEventsPath, SMFEventNotify(s))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/"+API+"/"+Version+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func jsonValue(t *testing.T, b []byte) any {
	t.Helper()
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("%v in %s", err, b)
	}
	return v
}

// TestCharacteriseEECallbackAccepts: a body that decodes reaches the sink as sent, less the
// whitespace around it, with the correlation ID of the path; the sink's nil answer is 204 without a body, its problem is
// written as it is.
func TestCharacteriseEECallbackAccepts(t *testing.T) {
	const (
		amfBody = ` { "notifyCorrelationId" : "c1", "reportList" : [ {"type":"REGISTRATION_STATE_REPORT","state":{"active":true},"timeStamp":"2026-10-19T12:00:05Z"} ] } `
		smfBody = `{"notifId":"c2",  "eventNotifs":[{"event":"PDU_SES_EST","timeStamp":"2026-10-19T12:00:05Z"}]}`
	)
	s := &eeSink{}
	if w := postEE(t, s, "/amf-events/c1", amfBody); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
		t.Errorf("AMF: %d %q, want 204 without a body", w.Code, w.Body)
	}
	if w := postEE(t, s, "/smf-events/c2", smfBody); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
		t.Errorf("SMF: %d %q, want 204 without a body", w.Code, w.Body)
	}
	if len(s.calls) != 2 {
		t.Fatalf("sink calls %+v", s.calls)
	}
	a, m := s.calls[0], s.calls[1]
	// The sink gets the JSON value without the whitespace around it (RawBody), and that is
	// what is stored.
	if a.kind != "AMF" || a.corrID != "c1" || string(a.raw) != strings.TrimSpace(amfBody) || a.amf.NotifyCorrelationId == nil ||
		*a.amf.NotifyCorrelationId != "c1" || a.amf.ReportList == nil || len(*a.amf.ReportList) != 1 {
		t.Errorf("AMF call %+v", a)
	}
	if m.kind != "SMF" || m.corrID != "c2" || string(m.raw) != smfBody || m.smf.NotifId != "c2" || len(m.smf.EventNotifs) != 1 ||
		m.smf.EventNotifs[0].Event != gen.SmfEventPDUSESEST {
		t.Errorf("SMF call %+v", m)
	}

	s.answer = problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "no such subscription")
	for _, path := range []string{"/amf-events/x", "/smf-events/x"} {
		w := postEE(t, s, path, `{}`)
		want := `{"status":404,"title":"Not Found","cause":"SUBSCRIPTION_NOT_FOUND","detail":"no such subscription"}`
		if w.Code != http.StatusNotFound || w.Header().Get("Content-Type") != problem.ContentType ||
			!reflect.DeepEqual(jsonValue(t, w.Body.Bytes()), jsonValue(t, []byte(want))) {
			t.Errorf("%s: %d %s %s, want 404 %s", path, w.Code, w.Header().Get("Content-Type"), w.Body, want)
		}
	}
}

// TestCharacteriseEECallbackRejects: bodies that do not decode get 400 INVALID_MSG_FORMAT
// (sbi.ReadJSON) and never reach the sink.
func TestCharacteriseEECallbackRejects(t *testing.T) {
	cases := []struct {
		name, path, body, want string
	}{
		{
			"AMF empty", amfPath, "  ",
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"request body is empty"}`,
		},
		{
			"AMF malformed", amfPath, `{"notifyCorrelationId":`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"malformed JSON at byte 23"}`,
		},
		{
			"AMF wrong top-level type", amfPath, `[]`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"request body has the wrong JSON type (array)"}`,
		},
		{
			"AMF wrong attribute type", amfPath, `{"notifyCorrelationId":5}`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"attribute /notifyCorrelationId has the wrong JSON type (number)",` +
				`"invalidParams":[{"param":"/notifyCorrelationId","reason":"wrong JSON type"}]}`,
		},
		// A pointer into an array names the element's index.
		{
			"AMF wrong nested type", amfPath, `{"notifyCorrelationId":"c","reportList":[{"type":7}]}`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"attribute /reportList/0/type has the wrong JSON type (number)",` +
				`"invalidParams":[{"param":"/reportList/0/type","reason":"wrong JSON type"}]}`,
		},
		{
			"SMF empty", smfPath, "",
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"request body is empty"}`,
		},
		{
			"SMF malformed", smfPath, `{"notifId":"c",`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"malformed JSON at byte 15"}`,
		},
		{
			"SMF wrong attribute type", smfPath, `{"notifId":"c","eventNotifs":{}}`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"attribute /eventNotifs has the wrong JSON type (object)",` +
				`"invalidParams":[{"param":"/eventNotifs","reason":"wrong JSON type"}]}`,
		},
		{
			"SMF wrong nested type", smfPath, `{"notifId":"c","eventNotifs":[{"event":7}]}`,
			`{"status":400,"title":"Bad Request","cause":"INVALID_MSG_FORMAT","detail":"attribute /eventNotifs/0/event has the wrong JSON type (number)",` +
				`"invalidParams":[{"param":"/eventNotifs/0/event","reason":"wrong JSON type"}]}`,
		},
	}
	for _, tc := range cases {
		s := &eeSink{}
		w := postEE(t, s, tc.path, tc.body)
		if w.Code != http.StatusBadRequest || w.Header().Get("Content-Type") != problem.ContentType ||
			!reflect.DeepEqual(jsonValue(t, w.Body.Bytes()), jsonValue(t, []byte(tc.want))) {
			t.Errorf("%s: %d %s %s\n want 400 %s", tc.name, w.Code, w.Header().Get("Content-Type"), w.Body, tc.want)
		}
		if len(s.calls) != 0 {
			t.Errorf("%s: reached the sink: %+v", tc.name, s.calls)
		}
	}
}
