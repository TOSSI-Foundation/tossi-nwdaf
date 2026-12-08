// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestAbnormalConfig: ABNORMAL_BEHAVIOUR needs an any-UE LOCATION_REPORT with locationFilters
// [CELL_ID] and no immediate report (the granularity needed and no more); the
// window (the lifetime of a pseudonym) is 5m..1h; pingPongReturns at least 2.
func TestAbnormalConfig(t *testing.T) {
	section := func(anyUe bool, events, analytics string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection:\n    amf:\n      anyUe: "+strconv.FormatBool(anyUe)+"\n      events:\n"+events+analytics, 1)
	}
	const wantCellFilter = "needs locationFilters [CELL_ID]"
	const loc = "        - {type: LOCATION_REPORT, locationFilters: [CELL_ID]}\n"
	const eng = "  analytics:\n    engines: [ABNORMAL_BEHAVIOUR]\n"
	ok := mustParse(t, section(true, loc, eng+"    abnormal:\n      window: 30m\n      pingPongReturns: 3\n"))
	if ab := ok.Configuration.Analytics.Abnormal; ab == nil || ab.Window != 30*time.Minute || ab.PingPongReturns != 3 {
		t.Errorf("parsed %+v", ab)
	}
	for name, tc := range map[string]struct {
		anyUe                   bool
		events, analytics, want string
	}{
		"no filter":        {true, "        - {type: LOCATION_REPORT}\n", "", wantCellFilter},
		"TAI filter":       {true, "        - {type: LOCATION_REPORT, locationFilters: [TAI]}\n", "", wantCellFilter},
		"two filters":      {true, "        - {type: LOCATION_REPORT, locationFilters: [CELL_ID, TAI]}\n", "", wantCellFilter},
		"filter on other":  {true, "        - {type: REGISTRATION_STATE_REPORT, locationFilters: [CELL_ID]}\n", "", "only for LOCATION_REPORT"},
		"one UE target":    {false, loc, "", "for any UE and without immediate reports"},
		"immediate":        {true, "        - {type: LOCATION_REPORT, immediateFlag: true, locationFilters: [CELL_ID]}\n", "", "without immediate reports"},
		"engine, no event": {true, "        - {type: REGISTRATION_STATE_REPORT}\n", eng, "needs a dataCollection.amf.events LOCATION_REPORT"},
		"long window":      {true, loc, eng + "    abnormal:\n      window: 2h\n", "between 5m and 1h"},
		"short window":     {true, loc, eng + "    abnormal:\n      window: 1m\n", "between 5m and 1h"},
		"one return":       {true, loc, eng + "    abnormal:\n      pingPongReturns: 1\n", "at least 2"},
	} {
		if _, err := parse(t, section(tc.anyUe, tc.events, tc.analytics)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}

// TestTooFrequentConfig: analytics.abnormal.tooFrequent is off by default; enabled, it needs the
// ABNORMAL_BEHAVIOUR engine and SMF data collection with PDU_SES_EST, a grace below the window and
// a tolerance in [0, 1).
func TestTooFrequentConfig(t *testing.T) {
	const loc = "        - {type: LOCATION_REPORT, locationFilters: [CELL_ID]}\n"
	section := func(smf, analytics string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection:\n    amf:\n      anyUe: true\n      events:\n"+loc+smf+analytics, 1)
	}
	const smfOn = "    smf:\n      enabled: true\n      anyUe: true\n      events: [PDU_SES_EST, PDU_SES_REL]\n"
	const eng = "  analytics:\n    engines: [ABNORMAL_BEHAVIOUR]\n"
	off := mustParse(t, section("", eng)) // SMF collection defaults to enabled with PDU_SES_EST
	if ab := off.Configuration.Analytics.Abnormal; ab != nil && ab.TooFrequent != nil && BoolValue(ab.TooFrequent.Enabled) {
		t.Error("on by default")
	}
	on := mustParse(t, section(smfOn, eng+"    abnormal:\n      tooFrequent: {enabled: true, grace: 1m, tolerance: 0.2}\n"))
	if tf := on.Configuration.Analytics.Abnormal.TooFrequent; tf == nil || tf.Grace != time.Minute || tf.Tolerance != 0.2 {
		t.Errorf("parsed %+v", tf)
	}
	for name, tc := range map[string]struct{ smf, analytics, want string }{
		"SMF disabled":         {"    smf:\n      enabled: false\n", eng + "    abnormal:\n      tooFrequent: {enabled: true}\n", "needs dataCollection.smf enabled with PDU_SES_EST"},
		"no PDU_SES_EST":       {"    smf:\n      enabled: true\n      anyUe: true\n      events: [PDU_SES_REL]\n", eng + "    abnormal:\n      tooFrequent: {enabled: true}\n", "with PDU_SES_EST"},
		"grace":                {smfOn, eng + "    abnormal:\n      tooFrequent: {enabled: true, grace: 15m}\n", "must be below the window"},
		"tolerance":            {smfOn, eng + "    abnormal:\n      tooFrequent: {enabled: true, tolerance: 1}\n", "must be in [0, 1)"},
		"SMF not any UE":       {"    smf:\n      enabled: true\n      anyUe: false\n      events: [PDU_SES_EST]\n", eng + "    abnormal:\n      tooFrequent: {enabled: true}\n", "smf.anyUe true"},
		"SMF immediate report": {"    smf:\n      enabled: true\n      anyUe: true\n      immediateReport: true\n      events: [PDU_SES_EST]\n", eng + "    abnormal:\n      tooFrequent: {enabled: true}\n", "smf.immediateReport false"},
	} {
		if _, err := parse(t, section(tc.smf, tc.analytics)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}
