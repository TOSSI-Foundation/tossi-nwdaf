// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package sbi

// The access log must not record the query string: a consumer's tgt-ue carries UE identifiers
// (SUPIs, GPSIs), which would otherwise be logged at Info, even when the request is refused.

import (
	"net/http"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// TestAccessLogOmitsQuery: one access-log line per request, with the status, method and path,
// and none of the query.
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
	line := entries[0].Message
	for _, want := range []string{"200", http.MethodGet, itemsPath} {
		if !strings.Contains(line, want) {
			t.Errorf("access log %q lacks %q", line, want)
		}
	}
	for _, leak := range []string{marker, "tgt-ue", "supis", "?", "NF_LOAD"} {
		if strings.Contains(line, leak) {
			t.Errorf("access log %q contains the query (%q)", line, leak)
		}
	}
}
