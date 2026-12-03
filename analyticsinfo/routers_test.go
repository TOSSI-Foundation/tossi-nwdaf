// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package analyticsinfo

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/gin-gonic/gin"
)

// TestRoutes: only GET /analytics is mounted, and it answers with the producer's rejection.
func TestRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{{Name: API, Versions: []string{Version}}}})
	AddRoutes(sbi.Group(e, API, Version), producer.New(analytics.None{}))
	routes := e.Routes()
	if len(routes) != 1 || routes[0].Method != http.MethodGet || routes[0].Path != "/nnwdaf-analyticsinfo/v1/analytics" {
		t.Fatalf("routes %v, want only GET /nnwdaf-analyticsinfo/v1/analytics", routes)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/"+API+"/v1/analytics?event-id=NF_LOAD", nil)
	w := httptest.NewRecorder()
	e.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), `"MANDATORY_QUERY_PARAM_INCORRECT"`) {
		t.Errorf("GET: %d %s", w.Code, w.Body)
	}
}
