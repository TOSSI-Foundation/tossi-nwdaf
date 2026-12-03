// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sbi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/gin-gonic/gin"
)

// Unit tests: requests go through the engine in memory (httptest.ResponseRecorder); no
// network listener is involved.

const (
	testAPI   = "nnwdaf-eventssubscription"
	itemsPath = "/" + testAPI + "/v1/items"
	jsonType  = "application/json"
	testLimit = 64
)

type recorded struct {
	api, route, method string
	status             int
}

type fakeRecorder struct {
	mu   sync.Mutex
	seen []recorded
}

func (f *fakeRecorder) ObserveInbound(api, route, method string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = append(f.seen, recorded{api, route, method, status})
}

type item struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

func testEngine(rec Recorder) *gin.Engine {
	gin.SetMode(gin.TestMode)
	e := NewEngine(Options{
		APIs:                []API{{Name: testAPI, Versions: []string{"v1"}}},
		MaxRequestBodyBytes: testLimit,
		Recorder:            rec,
	})
	g := Group(e, testAPI, "v1")
	g.GET("/items", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	g.POST("/items", func(c *gin.Context) {
		var it item
		if pd := ReadJSON(c, &it); pd != nil {
			problem.Abort(c, pd)
			return
		}
		c.JSON(http.StatusCreated, it)
	})
	g.GET("/panic", func(*gin.Context) { panic("boom") })
	return e
}

func serve(e http.Handler, method, target, contentType string, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, target, body)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	w := httptest.NewRecorder()
	e.ServeHTTP(w, req)
	return w
}

// readProblem checks the generic ProblemDetails invariants and returns the body.
func readProblem(t *testing.T, w *httptest.ResponseRecorder) gen.ProblemDetails {
	t.Helper()
	if ct := w.Header().Get("Content-Type"); ct != problem.ContentType {
		t.Fatalf("Content-Type = %q, want %q", ct, problem.ContentType)
	}
	var pd gen.ProblemDetails
	if err := json.Unmarshal(w.Body.Bytes(), &pd); err != nil {
		t.Fatalf("body is not ProblemDetails JSON: %v\n%s", err, w.Body)
	}
	if pd.Status == nil || *pd.Status != w.Code {
		t.Fatalf("ProblemDetails.status %v does not match HTTP status %d", pd.Status, w.Code)
	}
	if pd.Title == nil || *pd.Title == "" {
		t.Fatalf("ProblemDetails.title missing")
	}
	return pd
}

func cause(pd gen.ProblemDetails) string {
	if pd.Cause == nil {
		return ""
	}
	return *pd.Cause
}

type chunked struct{ r io.Reader } // hides the length, as a chunked request body does

func (c chunked) Read(p []byte) (int, error) { return c.r.Read(p) }

func TestErrorResponses(t *testing.T) {
	big := strings.Repeat("x", testLimit+1)
	cases := []struct {
		name, method, target, contentType string
		body                              io.Reader
		status                            int
		cause                             string
		check                             func(t *testing.T, w *httptest.ResponseRecorder, pd gen.ProblemDetails)
	}{
		{name: "unknown API", method: http.MethodGet, target: "/nfoo/v1/x", status: 400, cause: problem.InvalidAPI},
		{name: "root path", method: http.MethodGet, target: "/", status: 400, cause: problem.InvalidAPI},
		{name: "unsupported API version", method: http.MethodGet, target: "/" + testAPI + "/v2/items", status: 400, cause: problem.InvalidAPI},
		{name: "API without version", method: http.MethodGet, target: "/" + testAPI, status: 400, cause: problem.InvalidAPI},
		{name: "unknown resource", method: http.MethodGet, target: "/" + testAPI + "/v1/nothing", status: 404, cause: problem.ResourceURIStructureNotFound},
		{name: "trailing slash is not redirected", method: http.MethodGet, target: itemsPath + "/", status: 404, cause: problem.ResourceURIStructureNotFound},
		{
			name: "method not allowed on resource", method: http.MethodDelete, target: itemsPath, status: 405,
			check: func(t *testing.T, w *httptest.ResponseRecorder, _ gen.ProblemDetails) {
				if allow := w.Header().Get("Allow"); !strings.Contains(allow, "GET") || !strings.Contains(allow, "POST") {
					t.Errorf("Allow = %q, want GET and POST", allow)
				}
			},
		},
		{name: "unknown method on known resource", method: "BREW", target: itemsPath, status: 501},
		{name: "unknown method on unknown URI", method: "BREW", target: "/nfoo", status: 501},
		{
			name: "wrong media type", method: http.MethodPost, target: itemsPath, contentType: "text/plain",
			body: strings.NewReader(`{"name":"a"}`), status: 415,
		},
		{
			name: "missing media type", method: http.MethodPost, target: itemsPath,
			body: strings.NewReader(`{"name":"a"}`), status: 415,
		},
		{
			name: "unparsable media type", method: http.MethodPost, target: itemsPath, contentType: "application/",
			body: strings.NewReader(`{"name":"a"}`), status: 415,
		},
		{
			name: "declared body too large", method: http.MethodPost, target: itemsPath, contentType: jsonType,
			body: strings.NewReader(big), status: 413, cause: problem.MaxJSONSizeExceeded,
		},
		{
			name: "streamed body too large", method: http.MethodPost, target: itemsPath, contentType: jsonType,
			body: chunked{strings.NewReader(`{"name":"` + big + `"}`)}, status: 413, cause: problem.MaxJSONSizeExceeded,
		},
		{
			name: "malformed JSON", method: http.MethodPost, target: itemsPath, contentType: jsonType,
			body: strings.NewReader(`{"name":`), status: 400, cause: problem.InvalidMsgFormat,
		},
		{
			name: "wrong JSON type", method: http.MethodPost, target: itemsPath, contentType: jsonType,
			body: strings.NewReader(`{"count":"three"}`), status: 400, cause: problem.InvalidMsgFormat,
			check: func(t *testing.T, _ *httptest.ResponseRecorder, pd gen.ProblemDetails) {
				if pd.InvalidParams == nil || (*pd.InvalidParams)[0].Param != "/count" {
					t.Errorf("invalidParams = %+v, want /count", pd.InvalidParams)
				}
				if strings.Contains(*pd.Detail, "sbi.item") || strings.Contains(*pd.Detail, "Go ") {
					t.Errorf("detail leaks internal type names: %q", *pd.Detail)
				}
			},
		},
		{
			name: "JSON array instead of object", method: http.MethodPost, target: itemsPath, contentType: jsonType,
			body: strings.NewReader(`[1]`), status: 400, cause: problem.InvalidMsgFormat,
		},
		{
			name: "empty body", method: http.MethodPost, target: itemsPath, contentType: jsonType,
			body: strings.NewReader(""), status: 400, cause: problem.InvalidMsgFormat,
		},
		{name: "handler panic", method: http.MethodGet, target: "/" + testAPI + "/v1/panic", status: 500, cause: problem.SystemFailure},
	}
	e := testEngine(nil)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := serve(e, tc.method, tc.target, tc.contentType, tc.body)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d\n%s", w.Code, tc.status, w.Body)
			}
			pd := readProblem(t, w)
			if got := cause(pd); got != tc.cause {
				t.Errorf("cause = %q, want %q", got, tc.cause)
			}
			if tc.check != nil {
				tc.check(t, w, pd)
			}
		})
	}
}

func TestSuccessfulRequests(t *testing.T) {
	e := testEngine(nil)
	cases := []struct {
		name, method, contentType, body string
		status                          int
	}{
		{"GET without body", http.MethodGet, "", "", http.StatusOK},
		{"POST JSON", http.MethodPost, jsonType, `{"name":"a","count":2}`, http.StatusCreated},
		{"media type with charset", http.MethodPost, "application/json; charset=utf-8", `{"name":"a"}`, http.StatusCreated},
		{"unknown attributes are ignored", http.MethodPost, jsonType, `{"name":"a","vendorSpecific-000001":{"x":1}}`, http.StatusCreated},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			}
			w := serve(e, tc.method, itemsPath, tc.contentType, body)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d\n%s", w.Code, tc.status, w.Body)
			}
		})
	}
}

func TestRequestsAreRecorded(t *testing.T) {
	rec := &fakeRecorder{}
	e := testEngine(rec)
	serve(e, http.MethodGet, itemsPath, "", nil)
	serve(e, http.MethodGet, "/nfoo/v1/x", "", nil)

	want := []recorded{
		{testAPI, itemsPath, http.MethodGet, 200},
		{UnmatchedRoute, UnmatchedRoute, http.MethodGet, 400},
	}
	if len(rec.seen) != len(want) {
		t.Fatalf("recorded %v, want %v", rec.seen, want)
	}
	for i := range want {
		if rec.seen[i] != want[i] {
			t.Errorf("observation %d = %+v, want %+v", i, rec.seen[i], want[i])
		}
	}
}
