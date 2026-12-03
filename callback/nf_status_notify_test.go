// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/gin-gonic/gin"
)

type sink struct{ got []gen.NotificationData }

func (s *sink) Notify(n gen.NotificationData) bool { s.got = append(s.got, n); return false }

func post(t *testing.T, s *sink, body string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/"+API+"/"+Version+NFStatusNotifyPath, NFStatusNotify(s))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/"+API+"/"+Version+NFStatusNotifyPath, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

const uri = "http://nrf:29510/nnrf-nfm/v1/nf-instances/8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b"

func TestNFStatusNotifyAccepts(t *testing.T) {
	for name, body := range map[string]string{
		// What the TossiCore NRF v3.1.2 sends: no nfProfile, and completeNfProfile as an explicit null.
		"TossiCore, no profile": `{"event":"NF_REGISTERED","nfInstanceUri":"` + uri + `","completeNfProfile":null}`,
		"3GPP, with profile": `{"event":"NF_PROFILE_CHANGED","nfInstanceUri":"` + uri +
			`","nfProfile":{"nfInstanceId":"8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b","nfType":"AMF","nfStatus":"REGISTERED"}}`,
		"deregistered": `{"event":"NF_DEREGISTERED","nfInstanceUri":"` + uri + `"}`,
	} {
		s := &sink{}
		// The sink reports a full queue: the NRF must still get 204.
		if w := post(t, s, body); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Errorf("%s: %d %q, want 204 without body", name, w.Code, w.Body)
		}
		if len(s.got) != 1 || s.got[0].NfInstanceUri != uri {
			t.Errorf("%s: sink got %+v", name, s.got)
		}
	}
}

func TestNFStatusNotifyRejects(t *testing.T) {
	for name, tc := range map[string]struct{ body, cause, param string }{
		"malformed":       {`{"event":`, "INVALID_MSG_FORMAT", ""},
		"no event":        {`{"nfInstanceUri":"` + uri + `"}`, "MANDATORY_IE_MISSING", "/event"},
		"no URI":          {`{"event":"NF_REGISTERED"}`, "MANDATORY_IE_MISSING", "/nfInstanceUri"},
		"not an NRF URI":  {`{"event":"NF_REGISTERED","nfInstanceUri":"http://amf/x"}`, "MANDATORY_IE_INCORRECT", "/nfInstanceUri"},
		"wrong JSON type": {`{"event":7,"nfInstanceUri":"` + uri + `"}`, "INVALID_MSG_FORMAT", ""},
	} {
		s := &sink{}
		w := post(t, s, tc.body)
		var pd gen.ProblemDetails
		if err := json.Unmarshal(w.Body.Bytes(), &pd); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if w.Code != http.StatusBadRequest || pd.Cause == nil || *pd.Cause != tc.cause {
			t.Errorf("%s: %d %s, want 400 %s", name, w.Code, w.Body, tc.cause)
		}
		if tc.param != "" && (pd.InvalidParams == nil || (*pd.InvalidParams)[0].Param != tc.param) {
			t.Errorf("%s: invalidParams %+v, want %s", name, pd.InvalidParams, tc.param)
		}
		if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
			t.Errorf("%s: Content-Type %q", name, ct)
		}
		if len(s.got) != 0 {
			t.Errorf("%s: an invalid notification reached the sink", name)
		}
	}
}

// TestNFStatusNotifyIgnoresOtherEvents: NotificationEventType is extensible; an event the
// NWDAF did not subscribe to is answered 204 and not handled.
func TestNFStatusNotifyIgnoresOtherEvents(t *testing.T) {
	for _, event := range []string{"SHARED_DATA_CHANGED", "NF_EXPLODED"} {
		s := &sink{}
		if w := post(t, s, `{"event":"`+event+`","nfInstanceUri":"`+uri+`"}`); w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Errorf("%s: %d %q, want 204 without body", event, w.Code, w.Body)
		}
		if len(s.got) != 0 {
			t.Errorf("%s reached the sink", event)
		}
	}
}
