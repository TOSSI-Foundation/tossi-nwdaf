// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Mandatory and optional IEs of Nnwdaf_EventsSubscription_Subscribe, per event.
//
// TS 29.520 V18.15.0 clause 4.2.2.2.2 ("shall provide" per event): NF_LOAD tgtUe (and nfLoadLvlThds
// for a threshold-based event); SLICE_LOAD_LEVEL the slices (snssaia in the Rel-18 YAML, or
// anySlice) and loadLevelThreshold; NSI_LOAD_LEVEL nsiIdInfos or anySlice, and nsiLevelThrds;
// NETWORK_PERFORMANCE tgtUe and nwPerfRequs (networkArea with anyUe); ABNORMAL_BEHAVIOUR tgtUe and
// exptAnaType or excepRequs; every event: repetitionPeriod when PERIODIC. Causes, TS 29.500
// V18.10.0 Table 5.2.7.2-1: a value of the wrong JSON type or a body the YAML schema forbids is
// INVALID_MSG_FORMAT; an absent mandatory IE MANDATORY_IE_MISSING; a semantically incorrect
// mandatory IE MANDATORY_IE_INCORRECT; a semantically incorrect (here: unsupported) optional IE
// OPTIONAL_IE_INCORRECT.

package contract

import (
	"net/http"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

func TestSubscriptionMandatoryIEs(t *testing.T) {
	nf := newNFLoadFixture(t)
	nf2 := newNFLoadFixture(t) // the fixtures issue one fixed subscription ID: one 201 per fixture
	slices := &nfLoadFixture{e: sliceEngine(t).e}
	nsi := &nfLoadFixture{e: nsiFixture(t).e}
	netperf, _ := netPerfFixture(t)
	ab := &abnormalEngine(t).nfLoadFixture

	const (
		periodic  = `"notificationMethod": "PERIODIC", "repetitionPeriod": 60, `
		anyUe     = `"tgtUe": {"anyUe": true}`
		sliceA    = `"snssaia": [{"sst": 1, "sd": "010203"}]`
		nsiA      = `"nsiIdInfos": [{"snssai": {"sst": 1, "sd": "010203"}}]`
		perfReq   = `"nwPerfRequs": [{"nwPerfType": "NUM_OF_UE"}]`
		pingPong  = `"excepRequs": [{"excepId": "PING_PONG_ACROSS_CELLS"}]`
		e0        = "/eventSubscriptions/0/"
		evNF      = `"event": "NF_LOAD", `
		evSlice   = `"event": "SLICE_LOAD_LEVEL", `
		evNsi     = `"event": "NSI_LOAD_LEVEL", `
		evPerf    = `"event": "NETWORK_PERFORMANCE", `
		evAbnorml = `"event": "ABNORMAL_BEHAVIOUR", "notificationMethod": "PERIODIC", "repetitionPeriod": 1800, `
	)
	perfArea := `"networkArea": ` + netPerfArea
	abArea := `"networkArea": {"tais": [` + abTai + `]}`

	for _, tc := range []struct {
		name   string
		f      *nfLoadFixture
		event  string // the EventSubscription object
		status int
		cause  string
		param  string // an invalidParams entry the 400 must name ("" for none required)
	}{
		// NF_LOAD
		{"nf: valid", nf, `{` + evNF + periodic + anyUe + `}`, 201, "", ""},
		{"nf: tgtUe missing", nf, `{` + evNF + periodic + `"nfTypes": ["AMF"]}`, 400, problem.MandatoryIEMissing, e0 + "tgtUe"},
		{"nf: tgtUe incorrect", nf, `{` + evNF + periodic + `"tgtUe": {"anyUe": false}}`, 400, problem.MandatoryIEIncorrect, e0 + "tgtUe"},
		{"nf: tgtUe UE-level", nf, `{` + evNF + periodic + `"tgtUe": {"intGroupIds": ["01ab-001-001-00000001"]}}`, 400, problem.MandatoryIEIncorrect, e0 + "tgtUe"},
		{"nf: tgtUe wrong type", nf, `{` + evNF + periodic + `"tgtUe": {"anyUe": "yes"}}`, 400, problem.InvalidMsgFormat, ""},
		{"nf: threshold missing", nf, `{` + evNF + anyUe + `}`, 400, problem.MandatoryIEMissing, e0 + "nfLoadLvlThds"},
		{"nf: threshold incorrect", nf, `{` + evNF + anyUe + `, "nfLoadLvlThds": [{"nfLoadLevel": 150}]}`, 400, problem.MandatoryIEIncorrect, e0 + "nfLoadLvlThds/0"},
		{"nf: threshold wrong type", nf, `{` + evNF + anyUe + `, "nfLoadLvlThds": {"nfLoadLevel": 50}}`, 400, problem.InvalidMsgFormat, ""},
		{"nf: valid threshold", nf2, `{` + evNF + anyUe + `, "nfLoadLvlThds": [{"nfLoadLevel": 50}]}`, 201, "", ""},
		{"nf: repetitionPeriod below the minimum", nf, `{` + evNF + `"notificationMethod": "PERIODIC", "repetitionPeriod": 5, ` + anyUe + `}`, 400, problem.MandatoryIEIncorrect, e0 + "repetitionPeriod"},
		{"nf: optional IE unsupported", nf, `{` + evNF + periodic + anyUe + `, "dnns": ["internet"]}`, 400, problem.OptionalIEIncorrect, e0 + "dnns"},

		// SLICE_LOAD_LEVEL
		{"slice: valid", slices, `{` + evSlice + sliceA + `, "loadLevelThreshold": 40}`, 201, "", ""},
		{"slice: slices missing", slices, `{` + evSlice + `"loadLevelThreshold": 40}`, 400, problem.MandatoryIEMissing, ""},
		{"slice: threshold incorrect", slices, `{` + evSlice + sliceA + `, "loadLevelThreshold": 101}`, 400, problem.MandatoryIEIncorrect, e0 + "loadLevelThreshold"},
		{"slice: threshold wrong type", slices, `{` + evSlice + sliceA + `, "loadLevelThreshold": "40"}`, 400, problem.InvalidMsgFormat, ""},
		{"slice: optional IE unsupported", slices, `{` + evSlice + sliceA + `, "loadLevelThreshold": 40, "nfTypes": ["SMF"]}`, 400, problem.OptionalIEIncorrect, e0 + "nfTypes"},

		// NSI_LOAD_LEVEL
		{"nsi: valid", nsi, `{` + evNsi + nsiA + `, "nsiLevelThrds": [40]}`, 201, "", ""},
		{"nsi: slices missing", nsi, `{` + evNsi + `"nsiLevelThrds": [40]}`, 400, problem.MandatoryIEMissing, e0 + "nsiIdInfos"},
		{"nsi: threshold incorrect", nsi, `{` + evNsi + nsiA + `, "nsiLevelThrds": [101]}`, 400, problem.MandatoryIEIncorrect, e0 + "nsiLevelThrds/0"},
		{"nsi: nsiIdInfos wrong type", nsi, `{` + evNsi + `"nsiIdInfos": {"snssai": {"sst": 1}}, "nsiLevelThrds": [40]}`, 400, problem.InvalidMsgFormat, ""},
		{"nsi: optional IE unsupported", nsi, `{` + evNsi + nsiA + `, "nsiLevelThrds": [40], "snssais": [{"sst": 1}]}`, 400, problem.OptionalIEIncorrect, e0 + "snssais"},

		// NETWORK_PERFORMANCE
		{"netperf: valid", netperf, `{` + evPerf + periodic + anyUe + `, ` + perfArea + `, ` + perfReq + `}`, 201, "", ""},
		{"netperf: nwPerfRequs missing", netperf, `{` + evPerf + periodic + anyUe + `, ` + perfArea + `}`, 400, problem.MandatoryIEMissing, e0 + "nwPerfRequs"},
		{"netperf: tgtUe missing", netperf, `{` + evPerf + periodic + perfArea + `, ` + perfReq + `}`, 400, problem.MandatoryIEMissing, e0 + "tgtUe"},
		{"netperf: nwPerfRequs empty", netperf, `{` + evPerf + periodic + anyUe + `, ` + perfArea + `, "nwPerfRequs": []}`, 400, problem.MandatoryIEIncorrect, e0 + "nwPerfRequs"},
		{"netperf: an unserved nwPerfType", netperf, `{` + evPerf + periodic + anyUe + `, ` + perfArea + `, "nwPerfRequs": [{"nwPerfType": "HO_SUCC_RATIO"}]}`, 400, problem.MandatoryIEIncorrect, ""},
		{"netperf: nwPerfRequs wrong type", netperf, `{` + evPerf + periodic + anyUe + `, ` + perfArea + `, "nwPerfRequs": {"nwPerfType": "NUM_OF_UE"}}`, 400, problem.InvalidMsgFormat, ""},
		{"netperf: optional IE unsupported", netperf, `{` + evPerf + periodic + anyUe + `, ` + perfArea + `, ` + perfReq + `, "dnns": ["internet"]}`, 400, problem.OptionalIEIncorrect, e0 + "dnns"},

		// ABNORMAL_BEHAVIOUR
		{"abnormal: valid", ab, `{` + evAbnorml + anyUe + `, ` + pingPong + `, ` + abArea + `}`, 201, "", ""},
		{"abnormal: tgtUe missing", ab, `{` + evAbnorml + pingPong + `, ` + abArea + `}`, 400, problem.MandatoryIEMissing, e0 + "tgtUe"},
		{"abnormal: excepRequs incorrect", ab, `{` + evAbnorml + anyUe + `, "excepRequs": [{"excepId": "UNEXPECTED_UE_LOCATION"}], ` + abArea + `}`, 400, problem.MandatoryIEIncorrect, ""},
		{"abnormal: excepRequs with exptAnaType (schema)", ab, `{` + evAbnorml + anyUe + `, ` + pingPong + `, "exptAnaType": "MOBILITY", ` + abArea + `}`, 400, problem.InvalidMsgFormat, ""},
		{"abnormal: excepRequs wrong type", ab, `{` + evAbnorml + anyUe + `, "excepRequs": "PING_PONG_ACROSS_CELLS", ` + abArea + `}`, 400, problem.InvalidMsgFormat, ""},
		{"abnormal: optional IE unsupported", ab, `{` + evAbnorml + anyUe + `, ` + pingPong + `, ` + abArea + `, "appIds": ["app1"]}`, 400, problem.OptionalIEIncorrect, e0 + "appIds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collection := evRoot + subscriptionsTemplate
			body := `{"eventSubscriptions": [` + tc.event + `], "notificationURI": "` + notifyTo + `", "notifCorrId": "ie1", "supportedFeatures": "10"}`
			w := tc.f.serve(t, http.MethodPost, collection, body)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			if tc.cause == "" {
				return
			}
			cause, params := invalidParams(t, w.Body.Bytes())
			if cause != tc.cause {
				t.Errorf("cause %q, want %q: %s", cause, tc.cause, w.Body)
			}
			if tc.param != "" && !params[tc.param] {
				t.Errorf("invalidParams %v do not name %s", params, tc.param)
			}
		})
	}
}
