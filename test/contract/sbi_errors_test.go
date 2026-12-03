// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/gin-gonic/gin"
)

// TestSBIErrorBodiesConformToTS29571 checks every kind of error body the SBI engine
// produces against the original TS 29.571 ProblemDetails schema.
func TestSBIErrorBodiesConformToTS29571(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const api = "nnwdaf-analyticsinfo"
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{{Name: api, Versions: []string{"v1"}}}, MaxRequestBodyBytes: 16})
	g := sbi.Group(e, api, "v1")
	g.POST("/x", func(c *gin.Context) {
		var v struct {
			N int `json:"n"`
		}
		if pd := sbi.ReadJSON(c, &v); pd != nil {
			problem.Abort(c, pd)
		}
	})
	g.GET("/panic", func(*gin.Context) { panic("boom") })

	schema := spec.Schema(t, spec.CommonData, "ProblemDetails")
	cases := []struct {
		name, method, path, contentType, body string
		status                                int
	}{
		{"400 INVALID_API", http.MethodGet, "/nfoo", "", "", 400},
		{"404 RESOURCE_URI_STRUCTURE_NOT_FOUND", http.MethodGet, "/" + api + "/v1/none", "", "", 404},
		{"405 with Allow", http.MethodPut, "/" + api + "/v1/x", "", "", 405},
		{"501 unknown method", "BREW", "/" + api + "/v1/x", "", "", 501},
		{"415 media type", http.MethodPost, "/" + api + "/v1/x", "text/plain", "{}", 415},
		{"413 MAX_JSON_SIZE_EXCEEDED", http.MethodPost, "/" + api + "/v1/x", jsonCT, strings.Repeat(" ", 17), 413},
		{"400 INVALID_MSG_FORMAT with invalidParams", http.MethodPost, "/" + api + "/v1/x", jsonCT, `{"n":"a"}`, 400},
		{"500 SYSTEM_FAILURE", http.MethodGet, "/" + api + "/v1/panic", "", "", 500},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, strings.NewReader(tc.body))
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			w := httptest.NewRecorder()
			e.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d", w.Code, tc.status)
			}
			if err := spec.Validate(schema, w.Body.Bytes()); err != nil {
				t.Fatalf("not a TS 29.571 ProblemDetails: %v\n%s", err, w.Body)
			}
		})
	}
}
