// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

// ueIdentifier matches UE-like identifier values: SUPI/IMSI, GPSI/MSISDN, PEI/IMEI, an RNTI with
// a value, an IPv4 UE address attribute with a value.
var ueIdentifier = regexp.MustCompile(`imsi-[0-9]{5,15}|msisdn-[0-9]{5,}|imei(sv)?-[0-9]{14,}|"(rnti|c_rnti)"\s*:\s*[0-9]|"(ueIpv4Addr|ueIpAddr)"\s*:\s*"[0-9]`)

// TestFixturesHoldNoUEIdentifiers: no committed fixture under test/fixtures holds a UE-like
// identifier value; the placeholders are filled by readFixture with synthetic values.
func TestFixturesHoldNoUEIdentifiers(t *testing.T) {
	placeholders := 0
	err := filepath.WalkDir(fixturesDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if ueIdentifier.Match(b) {
			t.Errorf("%s holds a UE-like identifier value (value not printed)", path)
		}
		placeholders += strings.Count(string(b), "{{SUPI:")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if placeholders == 0 {
		t.Fatal("no placeholder in the fixtures: the fill below would be vacuous")
	}
	// readFixture fills them: the decoded documents carry synthetic SUPIs, never a placeholder.
	for _, f := range []string{"valid/amf/event_notification_registration.json", "valid/smf/notification_pdu_ses_est.json"} {
		got := string(readFixture(t, f))
		if strings.Contains(got, "{{") || !strings.Contains(got, testids.SUPI(1)[:12]) {
			t.Errorf("%s not filled with a synthetic SUPI", f)
		}
	}
}
