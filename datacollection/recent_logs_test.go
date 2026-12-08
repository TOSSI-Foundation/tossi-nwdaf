// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// TestDuplicateCheckLogsNothingIdentifying: an SMF notification with a (synthetic) SUPI, its exact
// resend and a malformed body go through the data collection with every log at debug level
// captured. No entry carries the SUPI, the body, the canonical input or its plain digest.
func TestDuplicateCheckLogsNothingIdentifying(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	saved := logger.EeLog
	logger.EeLog = zap.New(core).Sugar()
	t.Cleanup(func() { logger.EeLog = saved })

	h := start(t, setup{smfMode: modeSpec, smfEnabled: true})
	h.eventually("SMF ACTIVE", func() bool { return h.state(store.KindSMFEventExposure) == store.StateActive })
	s := h.sub(store.KindSMFEventExposure)
	raw := []byte(`{"notifId":"` + s.CorrID + `","eventNotifs":[{"event":"PDU_SES_EST","timeStamp":"2026-10-19T12:00:05Z","supi":"` + keyedSUPI + `","dnn":"internet","pduSeId":5}]}`)
	var n gen.NsmfEventExposureNotification
	if err := json.Unmarshal(raw, &n); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if pd := h.m.SmfNotification(context.Background(), s.CorrID, raw, n); pd != nil {
			t.Fatalf("notification: %+v", pd)
		}
	}
	if got := h.accepted(store.KindSMFEventExposure); got != 1 {
		t.Errorf("accepted %d, want 1 (the resend is a duplicate)", got)
	}
	_ = h.m.SmfNotification(context.Background(), s.CorrID, []byte(`{"notifId":"`+s.CorrID+`","eventNotifs":[{"supi":"`+keyedSUPI+`"`), n)

	in, err := store.NotificationIDInput(store.KindSMFEventExposure, s.CorrID, s.ProducerNfInstanceID, raw)
	if err != nil {
		t.Fatal(err)
	}
	plain := sha256.Sum256(in)
	forbidden := []string{keyedSUPI, strings.TrimPrefix(keyedSUPI, "imsi-"), hex.EncodeToString(plain[:]), string(raw)}
	for _, e := range logs.All() {
		line := e.Message + fmt.Sprint(e.ContextMap())
		for _, f := range forbidden {
			if strings.Contains(line, f) {
				t.Errorf("FINDING: a log entry carries an identifier or the body: %q", e.Message)
			}
		}
	}
	t.Logf("%d log entries checked", logs.Len())
}
