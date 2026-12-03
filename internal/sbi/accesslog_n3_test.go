// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sbi

// Defect N3 (V1 readiness review): the access log must not record the query string. A
// consumer's tgt-ue carries UE identifiers (SUPIs, GPSIs), and was logged at Info even when the
// request was refused.

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// TestAccessLogOmitsQuery: one access-log line per request, "GET <path>" with the status as a field, and none of
// the query in the message or in any field.
func TestAccessLogOmitsQuery(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	saved := logger.GinLog
	logger.GinLog = zap.New(core).Sugar()
	t.Cleanup(func() { logger.GinLog = saved })

	const marker = "ue-identity-marker"
	e := testEngine(nil)
	w := serve(e, http.MethodGet, itemsPath+`?tgt-ue=%7B%22supis%22%3A%5B%22`+marker+`%22%5D%7D&event-id=NF_LOAD`, "", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("%d access-log entries, want 1: %v", len(entries), entries)
	}
	entry := entries[0]
	if want := http.MethodGet + " " + itemsPath; entry.Message != want {
		t.Errorf("access log message %q, want %q", entry.Message, want)
	}
	if got := entry.ContextMap()["status"]; got != int64(http.StatusOK) {
		t.Errorf("access log status = %v, want %d", got, http.StatusOK)
	}
	line := fmt.Sprint(entry.Message, " ", entry.ContextMap())
	for _, leak := range []string{marker, "tgt-ue", "supis", "?", "NF_LOAD"} {
		if strings.Contains(line, leak) {
			t.Errorf("access log %q contains the query (%q)", line, leak)
		}
	}
}
