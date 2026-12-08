// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package contract

// Members no Rel-18 schema defines, vendor-specific ones included, are ignored (TS 29.500
// V18.10.0 clauses 6.6.2 and 6.6.3); defined members this NWDAF does not serve are still refused;
// malformed values are still rejected. Every answer must conform to the YAML.

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

// syntheticSUPI is a test identity of the test PLMN 001/01 (built here, not a real subscriber).
var syntheticSUPI = "imsi-00101" + strings.Repeat("9", 9) + "1"

// TestExtensibleAnalyticsInfo: an extended query gets the same answer as the plain one.
func TestExtensibleAnalyticsInfo(t *testing.T) {
	f := newNFLoadFixture(t)
	base := map[string]string{efParam: `{"nfTypes": ["AMF", "SMF"]}`, producer.ParamTgtUe: `{"anyUe": true}`, producer.ParamAnaReq: `{"maxObjectNbr": 2}`}
	extended := map[string][]string{
		efParam:              {`{"nfTypes": ["AMF", "SMF"], "vendorSpecific-000001": {"x": 1}}`, `{"nfTypes": ["AMF", "SMF"], "someFutureAttr": true}`},
		producer.ParamTgtUe:  {`{"anyUe": true, "vendorSpecific-000001": {}}`},
		producer.ParamAnaReq: {`{"maxObjectNbr": 2, "vendorSpecific-000001": [1, 2]}`},
	}
	get := func(param, value string) (int, string) {
		kv := []string{producer.ParamEventID, "NF_LOAD"}
		for p, v := range base {
			if p == param {
				v = value
			}
			kv = append(kv, p, v)
		}
		target := aiRoot + analyticsTemplate + analyticsQuery(kv...)
		w := f.serve(t, http.MethodGet, target, "")
		in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Errorf("%s=%s: the answer does not conform: %v", param, value, err)
		}
		return w.Code, w.Body.String()
	}
	wantCode, wantBody := get("", "")
	if wantCode != http.StatusOK {
		t.Fatalf("plain query: %d %s", wantCode, wantBody)
	}
	for param, values := range extended {
		for _, v := range values {
			code, b := get(param, v)
			t.Logf("%s=%s: %d", param, v, code)
			if code != wantCode || b != wantBody {
				t.Errorf("FINDING: %s=%s: %d %s, want the plain query's %d answer", param, v, code, b, wantCode)
			}
		}
	}
	for _, tc := range []struct{ name, param, value, cause string }{
		{"defined, not served: refused", efParam, `{"nfTypes": ["AMF"], "dnns": ["internet"]}`, problem.OptionalQueryParamIncorrect},
		{"wrong type: refused", efParam, `{"nfTypes": "AMF"}`, problem.InvalidMsgFormat},
		{"not JSON: refused", efParam, `{"nfTypes": [`, problem.InvalidMsgFormat},
		// tgt-ue is mandatory for NF_LOAD (TS 29.520 V18.15.0 clause 4.3.2.2.2): an unserved value of it is
		// MANDATORY_QUERY_PARAM_INCORRECT (TS 29.500 V18.10.0 Table 5.2.7.2-1).
		{"UE-level target with a vendor member: still refused", producer.ParamTgtUe, `{"supis": ["` + syntheticSUPI + `"], "vendorSpecific-000001": {}}`, problem.MandatoryQueryParamIncorrect},
	} {
		code, b := get(tc.param, tc.value)
		var pd gen.ProblemDetails
		if err := json.Unmarshal([]byte(b), &pd); err != nil {
			t.Fatalf("%s: %v %s", tc.name, err, b)
		}
		t.Logf("%s: %d %s", tc.name, code, deref(pd.Cause))
		if code != http.StatusBadRequest || deref(pd.Cause) != tc.cause {
			t.Errorf("%s: %d %s, want 400 %s", tc.name, code, deref(pd.Cause), tc.cause)
		}
	}
}

// TestExtensibleSubscription: POST and PUT with undefined members are served as without them.
func TestExtensibleSubscription(t *testing.T) {
	f := newNFLoadFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	go f.mgr.Run(ctx)
	t.Cleanup(func() { cancel(); <-f.mgr.Done() })
	if _, ok := f.clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("the scheduler is not waiting")
	}
	event := `"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": 60, "tgtUe": {"anyUe": true}, "nfTypes": ["AMF"]`
	sub := func(eventExtra, extra string) string {
		return `{"eventSubscriptions": [{` + event + eventExtra + `}], "notificationURI": "` + notifyTo + `", "notifCorrId": "c1"` + extra + `}`
	}
	collection := evRoot + subscriptionsTemplate
	post := func(body string) (int, []byte) {
		w := f.serve(t, http.MethodPost, collection, body)
		in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, collection, jsonCT, body)
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Errorf("the answer does not conform: %v\n%s", err, w.Body)
		}
		return w.Code, w.Body.Bytes()
	}
	for name, body := range map[string]string{
		"top-level vendor member":     sub("", `, "vendorSpecific-000001": {"x": 1}`),
		"event-level vendor member":   sub(`, "vendorSpecific-000001": {"event": "NOT INTERPRETED"}`, ""),
		"evtReq undefined member":     sub("", `, "evtReq": {"immRep": false, "someFutureAttr": true}`),
		"extraReportReq vendor":       sub(`, "extraReportReq": {"maxObjectNbr": 1, "vendorSpecific-010415": 1}`, ""),
		"top-level undefined member":  sub("", `, "someFutureAttr": true`),
		"case-variant name (unknown)": sub("", `, "NotifCorrId": "x"`),
	} {
		code, out := post(body)
		t.Logf("%s: %d", name, code)
		if code != http.StatusCreated {
			t.Errorf("FINDING: %s: %d %s, want 201", name, code, out)
			continue
		}
		if strings.Contains(string(out), "vendorSpecific") || strings.Contains(string(out), "someFutureAttr") {
			t.Errorf("%s: the ignored member is echoed: %s", name, out)
		}
		// This fixture issues one fixed subscription ID: delete before the next case.
		if w := f.serve(t, http.MethodDelete, collection+"/3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c", ""); w.Code != http.StatusNoContent {
			t.Fatalf("%s: delete %d", name, w.Code)
		}
	}
	// PUT with undefined members: served as without them.
	if code, out := post(sub("", "")); code != http.StatusCreated {
		t.Fatalf("create for PUT: %d %s", code, out)
	}
	individual := collection + "/3f1c5a8e-2b7d-4e90-a1c6-0d9e8f7a6b5c"
	put := sub(`, "vendorSpecific-000001": 1`, `, "evtReq": {"someFutureAttr": 1}`)
	w := f.serve(t, http.MethodPut, individual, put)
	in := yamlInput(t, spec.NnwdafEvents, subscriptionTemplate, http.MethodPut, individual, jsonCT, put)
	if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
		t.Errorf("the PUT answer does not conform: %v", err)
	}
	t.Logf("PUT with undefined members: %d", w.Code)
	if w.Code != http.StatusOK {
		t.Errorf("FINDING: PUT with undefined members: %d %s", w.Code, w.Body)
	}
	if w := f.serve(t, http.MethodDelete, individual, ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete after PUT: %d", w.Code)
	}
	for _, tc := range []struct{ name, body, cause string }{
		{"defined, not served (prevSub): refused", sub("", `, "prevSub": {"subscriptionId": "x"}`), problem.OptionalIEIncorrect},
		{"defined, not served for NF_LOAD (dnns): refused", sub(`, "dnns": ["internet"]`, ""), problem.OptionalIEIncorrect},
		{"wrong type: refused", `{"eventSubscriptions": [{"event": "NF_LOAD", "notificationMethod": "PERIODIC", "repetitionPeriod": "sixty"}],` +
			` "notificationURI": "` + notifyTo + `", "vendorSpecific-000001": {}}`, problem.InvalidMsgFormat},
	} {
		code, out := post(tc.body)
		var pd gen.ProblemDetails
		if err := json.Unmarshal(out, &pd); err != nil {
			t.Fatalf("%s: %v %s", tc.name, err, out)
		}
		t.Logf("%s: %d %s", tc.name, code, deref(pd.Cause))
		if code != http.StatusBadRequest || deref(pd.Cause) != tc.cause {
			t.Errorf("%s: %d %s, want 400 %s", tc.name, code, deref(pd.Cause), tc.cause)
		}
	}
}
