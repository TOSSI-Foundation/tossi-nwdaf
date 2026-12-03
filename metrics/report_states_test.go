// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestReportStatesExposition: the nwdaf_ee_report_states_total series, exactly as /metrics
// writes it. Tools that read UE states from /metrics match this text, so a rename of the
// metric or of a label breaks them.
func TestReportStatesExposition(t *testing.T) {
	m := New("test")
	m.ObserveEEReportState("AMF_EE", "REGISTRATION_STATE_REPORT", "3GPP_ACCESS", "DEREGISTERED", "notify")
	m.ObserveEEReportState("AMF_EE", "REGISTRATION_STATE_REPORT", "3GPP_ACCESS", "DEREGISTERED", "notify")
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
	body, err := io.ReadAll(w.Result().Body)
	if err != nil {
		t.Fatal(err)
	}
	want := `nwdaf_ee_report_states_total{access="3GPP_ACCESS",event="REGISTRATION_STATE_REPORT",kind="AMF_EE",source="notify",state="DEREGISTERED"} 2`
	if !strings.Contains(string(body), want+"\n") {
		t.Errorf("/metrics lacks %q", want)
	}
}
