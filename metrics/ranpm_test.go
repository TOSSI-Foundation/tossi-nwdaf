// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
)

// TestRANPMExposition: the RAN PM collector's counters, read at each scrape.
func TestRANPMExposition(t *testing.T) {
	m := New("test")
	s := RANPMStats{Polls: 10, PollFailures: 3, Points: 42, Invalid: 1, UnknownValues: 2, GuardDropped: 4}
	m.WatchRANPM(func() RANPMStats { return s })
	scrape := func() string {
		w := httptest.NewRecorder()
		m.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
		return w.Body.String()
	}
	body := scrape()
	for _, want := range []string{
		`nwdaf_ranpm_polls_total{result="ok"} 7`, `nwdaf_ranpm_polls_total{result="failed"} 3`,
		"nwdaf_ranpm_points_total 42", "nwdaf_ranpm_invalid_records_total 1", "nwdaf_ranpm_unknown_values_total 2",
		"nwdaf_ranpm_guard_dropped_total 4",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	s.Polls, s.Points = 11, 50
	if body = scrape(); !strings.Contains(body, `nwdaf_ranpm_polls_total{result="ok"} 8`) || !strings.Contains(body, "nwdaf_ranpm_points_total 50") {
		t.Error("counters not read at scrape time")
	}
}
