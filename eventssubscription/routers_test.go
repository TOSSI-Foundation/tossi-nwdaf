// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package eventssubscription

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/gin-gonic/gin"
)

func engine() *gin.Engine {
	gin.SetMode(gin.TestMode)
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{{Name: API, Versions: []string{Version}}}})
	AddRoutes(sbi.Group(e, API, Version), producer.New(analytics.None{}))
	return e
}

// TestRoutes: exactly the subscribe (POST), update (PUT) and unsubscribe (DELETE)
// operations are mounted.
func TestRoutes(t *testing.T) {
	var got []string
	for _, r := range engine().Routes() {
		got = append(got, r.Method+" "+r.Path)
	}
	slices.Sort(got)
	want := []string{
		"DELETE /nnwdaf-eventssubscription/v1/subscriptions/:subscriptionId",
		"POST /nnwdaf-eventssubscription/v1/subscriptions",
		"PUT /nnwdaf-eventssubscription/v1/subscriptions/:subscriptionId",
	}
	if !slices.Equal(got, want) {
		t.Errorf("routes %v, want %v", got, want)
	}
}

// TestUnsupportedQueryParams: POST, PUT and DELETE take no query parameter (TS 29.500
// §5.2.9 b); each one present is listed, before the body is read.
func TestUnsupportedQueryParams(t *testing.T) {
	e := engine()
	for _, tc := range []struct{ method, target string }{
		{http.MethodPost, "/" + API + "/v1/subscriptions?b=1&a=2"},
		{http.MethodPut, "/" + API + "/v1/subscriptions/s1?b=1&a=2"},
		{http.MethodDelete, "/" + API + "/v1/subscriptions/s1?b=1&a=2"},
	} {
		req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader("not JSON"))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		e.ServeHTTP(w, req)
		body := w.Body.String()
		if w.Code != http.StatusBadRequest || !strings.Contains(body, `"INVALID_QUERY_PARAM"`) ||
			!strings.Contains(body, `"param":"a"`) || !strings.Contains(body, `"param":"b"`) {
			t.Errorf("%s %s: %d %s", tc.method, tc.target, w.Code, body)
		}
	}
}
