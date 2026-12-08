// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// Mandatory query parameters of Nnwdaf_AnalyticsInfo GET /analytics, per event.
//
// TS 29.520 V18.15.0 clause 4.3.2.2.2 (Table 5.2.3.2.3.1-1 for the parameters): event-filter is
// conditionally mandatory for LOAD_LEVEL_INFORMATION, NSI_LOAD_LEVEL, NETWORK_PERFORMANCE
// (nwPerfTypes, and networkArea with anyUe) and ABNORMAL_BEHAVIOUR; tgt-ue is mandatory for NF_LOAD,
// NETWORK_PERFORMANCE and ABNORMAL_BEHAVIOUR. The causes are those of TS 29.500 V18.10.0
// Table 5.2.7.2-1: a parameter that is not valid JSON of the right type is INVALID_MSG_FORMAT; a
// mandatory one that is absent is MANDATORY_QUERY_PARAM_MISSING; a mandatory one that is present
// but semantically incorrect (including one lacking a required attribute) is
// MANDATORY_QUERY_PARAM_INCORRECT; an optional one that is incorrect stays
// OPTIONAL_QUERY_PARAM_INCORRECT.

package contract

import (
	"net/http"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

const (
	evSliceLoad    = "LOAD_LEVEL_INFORMATION"
	evNetPerf      = "NETWORK_PERFORMANCE"
	evAbnormal     = "ABNORMAL_BEHAVIOUR"
	evNFLoad       = "NF_LOAD"
	anySliceFilter = `{"anySlice": true}`
)

func TestAnalyticsInfoMandatoryParameters(t *testing.T) {
	slices := &nfLoadFixture{e: sliceEngine(t).e}
	nsi := &nfLoadFixture{e: nsiFixture(t).e}
	netperf, _ := netPerfFixture(t)
	ab := &abnormalEngine(t).nfLoadFixture
	nf := newNFLoadFixture(t)

	abPeriod := `{"startTs": "` + p3t0.Format(time.RFC3339) + `", "endTs": "` + p3t0.Add(30*time.Minute).Format(time.RFC3339) + `"}`
	abFilter := `{"excepIds": ["PING_PONG_ACROSS_CELLS"], "networkArea": {"tais": [` + abTai + `]}}`
	npFilter := `{"nwPerfTypes": ["NUM_OF_UE"], "networkArea": ` + netPerfArea + `}`

	type tc struct {
		name   string
		f      *nfLoadFixture
		kv     []string
		status int
		cause  string // "" for a 2xx
		param  string // an invalidParams entry the 400 must name ("" for none required); a missing
		// event-filter is named by the attributes it must carry where the engine lists them
	}
	cases := []tc{
		// LOAD_LEVEL_INFORMATION: event-filter (a slice selector) mandatory.
		{"slice: missing event-filter", slices, []string{producer.ParamEventID, evSliceLoad}, 400, problem.MandatoryQueryParamMissing, efParam},
		{"slice: event-filter not JSON", slices, []string{producer.ParamEventID, evSliceLoad, efParam, `{"anySlice": `}, 400, problem.InvalidMsgFormat, ""},
		{"slice: snssais of the wrong type", slices, []string{producer.ParamEventID, evSliceLoad, efParam, `{"snssais": {"sst": 1}}`}, 400, problem.InvalidMsgFormat, ""},
		{"slice: no slice selected", slices, []string{producer.ParamEventID, evSliceLoad, efParam, `{"anySlice": false}`}, 400, problem.MandatoryQueryParamIncorrect, efParam},
		{"slice: empty snssais", slices, []string{producer.ParamEventID, evSliceLoad, efParam, `{"snssais": []}`}, 400, problem.MandatoryQueryParamIncorrect, ""},
		{"slice: valid", slices, []string{producer.ParamEventID, evSliceLoad, efParam, anySliceFilter}, 200, "", ""},

		// NSI_LOAD_LEVEL: event-filter (nsiIdInfos or anySlice) mandatory.
		{"nsi: missing event-filter", nsi, []string{producer.ParamEventID, nsiEvent}, 400, problem.MandatoryQueryParamMissing, efParam},
		{"nsi: nsiIdInfos of the wrong type", nsi, []string{producer.ParamEventID, nsiEvent, efParam, `{"nsiIdInfos": {"snssai": {"sst": 1}}}`}, 400, problem.InvalidMsgFormat, ""},
		{"nsi: nsiIdInfos without snssai", nsi, []string{producer.ParamEventID, nsiEvent, efParam, `{"nsiIdInfos": [{}]}`}, 400, problem.MandatoryQueryParamIncorrect, "event-filter/nsiIdInfos/0/snssai"},
		{"nsi: event-filter without a selector", nsi, []string{producer.ParamEventID, nsiEvent, efParam, `{}`}, 400, problem.MandatoryQueryParamIncorrect, efParam},
		{"nsi: valid", nsi, []string{producer.ParamEventID, nsiEvent, efParam, anySliceFilter}, 200, "", ""},

		// NETWORK_PERFORMANCE: tgt-ue and event-filter (nwPerfTypes; networkArea with anyUe) mandatory.
		{"netperf: missing tgt-ue", netperf, []string{producer.ParamEventID, evNetPerf, efParam, npFilter}, 400, problem.MandatoryQueryParamMissing, producer.ParamTgtUe},
		{"netperf: tgt-ue of the wrong type", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, `{"anyUe": "yes"}`, efParam, npFilter}, 400, problem.InvalidMsgFormat, ""},
		{"netperf: missing event-filter", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, anyUeTarget}, 400, problem.MandatoryQueryParamMissing, "event-filter/nwPerfTypes"},
		{"netperf: nwPerfTypes of the wrong type", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, anyUeTarget, efParam, `{"nwPerfTypes": "NUM_OF_UE", "networkArea": ` + netPerfArea + `}`}, 400, problem.InvalidMsgFormat, ""},
		{"netperf: no nwPerfTypes", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, anyUeTarget, efParam, `{"networkArea": ` + netPerfArea + `}`}, 400, problem.MandatoryQueryParamIncorrect, "event-filter/nwPerfTypes"},
		{"netperf: no networkArea with anyUe", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, anyUeTarget, efParam, `{"nwPerfTypes": ["NUM_OF_UE"]}`}, 400, problem.MandatoryQueryParamIncorrect, "event-filter/networkArea"},
		{"netperf: an unserved nwPerfType", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, anyUeTarget, efParam, `{"nwPerfTypes": ["HO_SUCC_RATIO"], "networkArea": ` + netPerfArea + `}`}, 400, problem.MandatoryQueryParamIncorrect, "event-filter/nwPerfTypes/0"},
		{"netperf: valid", netperf, []string{producer.ParamEventID, evNetPerf, producer.ParamTgtUe, anyUeTarget, efParam, npFilter}, 200, "", ""},

		// ABNORMAL_BEHAVIOUR: tgt-ue and event-filter (excepIds/exptAnaType, networkArea) mandatory.
		{"abnormal: missing tgt-ue", ab, []string{producer.ParamEventID, evAbnormal, producer.ParamSupportedFeatures, "20", efParam, abFilter, producer.ParamAnaReq, abPeriod}, 400, problem.MandatoryQueryParamMissing, producer.ParamTgtUe},
		{"abnormal: missing event-filter", ab, []string{producer.ParamEventID, evAbnormal, producer.ParamSupportedFeatures, "20", producer.ParamTgtUe, anyUeTarget, producer.ParamAnaReq, abPeriod}, 400, problem.MandatoryQueryParamMissing, "event-filter/networkArea"},
		{"abnormal: excepIds of the wrong type", ab, []string{producer.ParamEventID, evAbnormal, producer.ParamSupportedFeatures, "20", producer.ParamTgtUe, anyUeTarget, efParam, `{"excepIds": "PING_PONG_ACROSS_CELLS", "networkArea": {"tais": [` + abTai + `]}}`, producer.ParamAnaReq, abPeriod}, 400, problem.InvalidMsgFormat, ""},
		{"abnormal: no networkArea", ab, []string{producer.ParamEventID, evAbnormal, producer.ParamSupportedFeatures, "20", producer.ParamTgtUe, anyUeTarget, efParam, `{"excepIds": ["PING_PONG_ACROSS_CELLS"]}`, producer.ParamAnaReq, abPeriod}, 400, problem.MandatoryQueryParamIncorrect, ""},
		{"abnormal: valid", ab, []string{producer.ParamEventID, evAbnormal, producer.ParamSupportedFeatures, "20", producer.ParamTgtUe, anyUeTarget, efParam, abFilter, producer.ParamAnaReq, abPeriod}, 200, "", ""},

		// NF_LOAD: tgt-ue mandatory; event-filter optional.
		{"nf: missing tgt-ue", nf, []string{producer.ParamEventID, evNFLoad}, 400, problem.MandatoryQueryParamMissing, producer.ParamTgtUe},
		{"nf: tgt-ue not JSON", nf, []string{producer.ParamEventID, evNFLoad, producer.ParamTgtUe, `{"anyUe": `}, 400, problem.InvalidMsgFormat, ""},
		{"nf: tgt-ue of the wrong type", nf, []string{producer.ParamEventID, evNFLoad, producer.ParamTgtUe, `{"anyUe": 1}`}, 400, problem.InvalidMsgFormat, ""},
		{"nf: UE-level tgt-ue", nf, []string{producer.ParamEventID, evNFLoad, producer.ParamTgtUe, `{"intGroupIds": ["01ab-001-001-00000001"]}`}, 400, problem.MandatoryQueryParamIncorrect, ""},
		{"nf: optional event-filter incorrect", nf, []string{producer.ParamEventID, evNFLoad, producer.ParamTgtUe, anyUeTarget, efParam, `{"dnns": ["internet"]}`}, 400, problem.OptionalQueryParamIncorrect, ""},
		{"nf: valid", nf, []string{producer.ParamEventID, evNFLoad, producer.ParamTgtUe, anyUeTarget}, 200, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			target := aiRoot + analyticsTemplate + analyticsQuery(c.kv...)
			w := c.f.serve(t, http.MethodGet, target, "")
			if w.Code != c.status {
				t.Fatalf("status %d, want %d: %s", w.Code, c.status, w.Body)
			}
			in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform: %v\n%s", err, w.Body)
			}
			if c.cause == "" {
				return
			}
			cause, params := invalidParams(t, w.Body.Bytes())
			if cause != c.cause {
				t.Errorf("cause %q, want %q: %s", cause, c.cause, w.Body)
			}
			if c.param != "" && !params[c.param] {
				t.Errorf("invalidParams %v do not name %s", params, c.param)
			}
		})
	}
}
