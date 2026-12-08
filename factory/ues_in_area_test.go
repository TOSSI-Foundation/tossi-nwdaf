// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"strings"
	"testing"
	"time"
)

// TestUesInAreaEvents: UES_IN_AREA_REPORT needs an S-NSSAI and any-UE subscriptions; the S-NSSAI is
// only for that event; the in-memory retention of the counts defaults to one hour.
func TestUesInAreaEvents(t *testing.T) {
	section := func(events, extra string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection:\n    amf:\n      anyUe: true\n"+extra+"      events:\n"+events, 1)
	}
	ok := mustParse(t, section("        - {type: UES_IN_AREA_REPORT, immediateFlag: true, snssai: {sst: 1, sd: \"010203\"}}\n", ""))
	a := ok.Configuration.DataCollection.Amf
	if e := a.Events[0]; e.Snssai == nil || e.Snssai.Sst != 1 || e.Snssai.Sd != "010203" || a.UesInAreaRetention != time.Hour {
		t.Errorf("parsed %+v, retention %s", e, a.UesInAreaRetention)
	}
	ta := mustParse(t, section("        - {type: UES_IN_AREA_REPORT, tai: {mcc: \"001\", mnc: \"01\", tac: \"00000A\"}}\n", ""))
	if e := ta.Configuration.DataCollection.Amf.Events[0]; e.Tai == nil || e.Tai.Tac != "00000A" || e.Snssai != nil {
		t.Errorf("parsed tai %+v", e)
	}
	sliceEvent := "        - {type: UES_IN_AREA_REPORT, snssai: {sst: 1}}\n"
	for name, tc := range map[string]struct{ events, extra, want string }{
		"no snssai":          {"        - {type: UES_IN_AREA_REPORT}\n", "", "UES_IN_AREA_REPORT needs one of snssai"},
		"snssai elsewhere":   {"        - {type: REGISTRATION_STATE_REPORT, snssai: {sst: 1}}\n", "", "snssai and tai are only for UES_IN_AREA_REPORT"},
		"bad sst":            {"        - {type: UES_IN_AREA_REPORT, snssai: {sst: 300}}\n", "", "snssai.sst 300"},
		"bad sd":             {"        - {type: UES_IN_AREA_REPORT, snssai: {sst: 1, sd: xyz}}\n", "", "snssai.sd"},
		"one UE":             {sliceEvent, "", "set dataCollection.amf.anyUe"},
		"snssai and tai":     {"        - {type: UES_IN_AREA_REPORT, snssai: {sst: 1}, tai: {mcc: \"001\", mnc: \"01\", tac: \"000001\"}}\n", "", "needs one of snssai"},
		"bad tac":            {"        - {type: UES_IN_AREA_REPORT, tai: {mcc: \"001\", mnc: \"01\", tac: \"00001\"}}\n", "", "tac 4 or 6"},
		"engine without tai": {sliceEvent, "", "NETWORK_PERFORMANCE, which needs"},
		"negative retention": {sliceEvent, "      uesInAreaRetention: -1s\n", "uesInAreaRetention"},
	} {
		content := section(tc.events, tc.extra)
		if name == "engine without tai" {
			content = strings.Replace(content, cfgSection, cfgSection+"  analytics:\n    engines: [NETWORK_PERFORMANCE]\n", 1)
		}
		if name == "one UE" {
			content = strings.Replace(content, "anyUe: true", "anyUe: false", 1)
		}
		if _, err := parse(t, content); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}
