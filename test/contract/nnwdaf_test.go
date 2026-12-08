// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/gin-gonic/gin"
)

// nnwdafEngine is the SBI engine with the Nnwdaf routes, as the runtime builds it.
func nnwdafEngine(maxBody int64) *gin.Engine {
	gin.SetMode(gin.TestMode)
	e := sbi.NewEngine(sbi.Options{
		APIs: []sbi.API{
			{Name: eventssubscription.API, Versions: []string{eventssubscription.Version}},
			{Name: analyticsinfo.API, Versions: []string{analyticsinfo.Version}},
		},
		MaxRequestBodyBytes: maxBody,
	})
	p := producer.New(analytics.None{})
	eventssubscription.AddRoutes(sbi.Group(e, eventssubscription.API, eventssubscription.Version), p)
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, analyticsinfo.Version), p)
	return e
}

const (
	evRoot = "/" + eventssubscription.API + "/" + eventssubscription.Version
	aiRoot = "/" + analyticsinfo.API + "/" + analyticsinfo.Version
	jsonCT = "application/json"
	// YAML path templates and body attribute pointers used by several cases.
	subscriptionsTemplate = "/subscriptions"
	subscriptionTemplate  = "/subscriptions/{subscriptionId}"
	analyticsTemplate     = "/analytics"
	pEventSubs            = "/eventSubscriptions"
	pEvent0               = "/eventSubscriptions/0/event"
	// A request body that is valid against the YAML: rejected only because the event is not
	// supported.
	validSub = `{"eventSubscriptions": [{"event": "NF_LOAD", "nfTypes": ["AMF"]}],` +
		` "notificationURI": "https://consumer.example.org/nwdaf-notify", "notifCorrId": "c1"}`
)

// anyUeTarget is the tgt-ue of an any-UE request, mandatory for NF_LOAD, NETWORK_PERFORMANCE and
// ABNORMAL_BEHAVIOUR (TS 29.520 V18.15.0 clause 4.3.2.2.2).
const anyUeTarget = `{"anyUe": true}`

func analyticsQuery(kv ...string) string {
	v := url.Values{}
	for i := 0; i < len(kv); i += 2 {
		v.Add(kv[i], kv[i+1])
	}
	return "?" + v.Encode()
}

// TestNnwdafConformsToTS29520: every answer of the Nnwdaf services has the expected status,
// cause and invalidParams, and validates against the original TS 29.520 YAML: the status
// code is one the operation defines, and the media type and body match its response
// definition. Requests that are valid against the YAML are validated too, so their
// rejection is the refusal of an unsupported event or analytics, not a malformed request.
// No POST or GET is answered 501.
func TestNnwdafConformsToTS29520(t *testing.T) {
	e := nnwdafEngine(4096)
	for _, tc := range []struct {
		name                     string
		method, target, ct, body string
		file, yamlPath           string // operation in the YAML; "" = method not defined there
		requestValid             bool   // the request itself is valid against the YAML
		status                   int
		cause                    string
		params                   []string
		allow                    string
	}{
		// POST /subscriptions
		{
			"POST valid, event not supported", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT, validSub,
			spec.NnwdafEvents, subscriptionsTemplate, true, 400, problem.UnspecifiedMsgFailure,
			[]string{pEvent0},
			"",
		},
		{
			"POST several events, evtReq, supportedFeatures", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT,
			`{"eventSubscriptions": [{"event": "NF_LOAD"}, {"event": "UE_MOBILITY", "notificationMethod": "PERIODIC", "repetitionPeriod": 30}],` +
				` "evtReq": {"immRep": true}, "notificationURI": "http://consumer.example.org/n", "supportedFeatures": "0f"}`,
			spec.NnwdafEvents, subscriptionsTemplate, true, 400, problem.UnspecifiedMsgFailure,
			[]string{pEvent0, "/eventSubscriptions/1/event"},
			"",
		},
		{
			"POST notificationURI missing (procedure: shall)", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT,
			`{"eventSubscriptions": [{"event": "NF_LOAD"}]}`,
			spec.NnwdafEvents, subscriptionsTemplate, true, 400, problem.MandatoryIEMissing,
			[]string{"/notificationURI"},
			"",
		},
		{
			"POST eventSubscriptions missing", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT,
			`{"notificationURI": "http://consumer.example.org/n"}`,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.MandatoryIEMissing,
			[]string{pEventSubs},
			"",
		},
		{
			"POST event missing", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT,
			`{"eventSubscriptions": [{"anySlice": true}], "notificationURI": "http://consumer.example.org/n"}`,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.MandatoryIEMissing,
			[]string{pEvent0},
			"",
		},
		{
			"POST malformed JSON", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT, `{"eventSubscriptions": [`,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.InvalidMsgFormat, nil, "",
		},
		{
			"POST wrong JSON type", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT, `{"eventSubscriptions": "NF_LOAD"}`,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.InvalidMsgFormat,
			[]string{pEventSubs},
			"",
		},
		{
			"POST empty body", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT, ``,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.InvalidMsgFormat, nil, "",
		},
		{
			"POST supportedFeatures not hexadecimal", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT,
			`{"eventSubscriptions": [{"event": "NF_LOAD"}], "notificationURI": "http://c.example.org/n", "supportedFeatures": "xyz"}`,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.InvalidMsgFormat,
			[]string{"/supportedFeatures"},
			"",
		},
		{
			"POST query parameter (TS 29.500 §5.2.9)", http.MethodPost, evRoot + "/subscriptions?x=1", jsonCT, validSub,
			spec.NnwdafEvents, subscriptionsTemplate, false, 400, problem.InvalidQueryParam,
			[]string{"x"},
			"",
		},
		{
			"POST not JSON", http.MethodPost, evRoot + subscriptionsTemplate, "text/plain", validSub,
			spec.NnwdafEvents, subscriptionsTemplate, false, 415, "", nil, "",
		},
		{
			"POST body too large", http.MethodPost, evRoot + subscriptionsTemplate, jsonCT, strings.Repeat(" ", 4097),
			spec.NnwdafEvents, subscriptionsTemplate, false, 413, problem.MaxJSONSizeExceeded, nil, "",
		},
		// PUT, DELETE /subscriptions/{subscriptionId}
		{
			"PUT valid: no such subscription", http.MethodPut, evRoot + "/subscriptions/s1", jsonCT, validSub,
			spec.NnwdafEvents, subscriptionTemplate, true, 404, problem.SubscriptionNotFound, nil, "",
		},
		{
			"PUT invalid body: 400 first", http.MethodPut, evRoot + "/subscriptions/s1", jsonCT, `{}`,
			spec.NnwdafEvents, subscriptionTemplate, false, 400, "MANDATORY_IE_MISSING",
			[]string{pEventSubs, "/notificationURI"},
			"",
		},
		{
			"DELETE no such subscription", http.MethodDelete, evRoot + "/subscriptions/s1", "", "",
			spec.NnwdafEvents, subscriptionTemplate, true, 404, problem.SubscriptionNotFound, nil, "",
		},
		{
			"DELETE query parameter (TS 29.500 §5.2.9)", http.MethodDelete, evRoot + "/subscriptions/s1?force=true", "", "",
			spec.NnwdafEvents, subscriptionTemplate, false, 400, problem.InvalidQueryParam,
			[]string{"force"},
			"",
		},
		// Methods and resources not served
		{
			"GET on the collection: 405", http.MethodGet, evRoot + subscriptionsTemplate, "", "",
			"", "", false, 405, "", nil, "POST",
		},
		{
			"PATCH on a subscription: 405", http.MethodPatch, evRoot + "/subscriptions/s1", jsonCT, `[]`,
			"", "", false, 405, "", nil, "DELETE, PUT",
		},
		{
			"transfers not mounted", http.MethodPost, evRoot + "/transfers", jsonCT, `{}`,
			spec.NnwdafEvents, "/transfers", false, 404, problem.ResourceURIStructureNotFound, nil, "",
		},
		// GET /analytics
		{
			"GET valid, analytics not supported", http.MethodGet, aiRoot + analyticsTemplate + analyticsQuery(producer.ParamEventID, "NF_LOAD"), "", "",
			spec.NnwdafAnalysis, analyticsTemplate, true, 400, problem.MandatoryQueryParamIncorrect,
			[]string{producer.ParamEventID},
			"",
		},
		{
			"GET every parameter, JSON-encoded", http.MethodGet, aiRoot + analyticsTemplate + analyticsQuery(producer.ParamEventID, "NF_LOAD",
				"ana-req", `{"startTs":"2026-10-19T00:00:00Z","endTs":"2026-10-19T01:00:00Z"}`,
				"event-filter", `{"nfTypes":["AMF","SMF"]}`, "tgt-ue", `{"anyUe":true}`, "supported-features", "3"), "", "",
			spec.NnwdafAnalysis, analyticsTemplate, true, 400, problem.MandatoryQueryParamIncorrect,
			[]string{producer.ParamEventID},
			"",
		},
		{
			"GET future event-id", http.MethodGet, aiRoot + analyticsTemplate + analyticsQuery(producer.ParamEventID, "NOT_YET_DEFINED"), "", "",
			spec.NnwdafAnalysis, analyticsTemplate, true, 400, problem.MandatoryQueryParamIncorrect,
			[]string{producer.ParamEventID},
			"",
		},
		{
			"GET event-id missing", http.MethodGet, aiRoot + analyticsTemplate + analyticsQuery("tgt-ue", `{"anyUe":true}`), "", "",
			spec.NnwdafAnalysis, analyticsTemplate, false, 400, problem.MandatoryQueryParamMissing,
			[]string{producer.ParamEventID},
			"",
		},
		{
			"GET malformed JSON parameter", http.MethodGet, aiRoot + analyticsTemplate + analyticsQuery(producer.ParamEventID, "NF_LOAD", "event-filter", "{nfTypes"), "", "",
			spec.NnwdafAnalysis, analyticsTemplate, false, 400, problem.InvalidMsgFormat,
			[]string{"event-filter"},
			"",
		},
		{
			"GET supported-features not hexadecimal", http.MethodGet, aiRoot + analyticsTemplate + analyticsQuery(producer.ParamEventID, "NF_LOAD", "supported-features", "zz"), "", "",
			spec.NnwdafAnalysis, analyticsTemplate, false, 400, problem.OptionalQueryParamIncorrect,
			[]string{"supported-features"},
			"",
		},
		{
			"POST on analytics: 405", http.MethodPost, aiRoot + analyticsTemplate, jsonCT, `{}`,
			"", "", false, 405, "", nil, "GET",
		},
		{
			"context not mounted", http.MethodGet, aiRoot + "/context" + analyticsQuery("context-ids", `{"contextIds":[]}`), "", "",
			spec.NnwdafAnalysis, "/context", false, 404, problem.ResourceURIStructureNotFound, nil, "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader(tc.body))
			if tc.ct != "" {
				req.Header.Set("Content-Type", tc.ct)
			}
			w := httptest.NewRecorder()
			e.ServeHTTP(w, req)

			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			if (tc.method == http.MethodPost || tc.method == http.MethodGet) && w.Code == http.StatusNotImplemented {
				t.Fatal("501 on POST/GET")
			}
			var pd gen.ProblemDetails
			if err := json.Unmarshal(w.Body.Bytes(), &pd); err != nil {
				t.Fatalf("body %q: %v", w.Body, err)
			}
			if cause := deref(pd.Cause); cause != tc.cause {
				t.Errorf("cause %q, want %q", cause, tc.cause)
			}
			var params []string
			if pd.InvalidParams != nil {
				for _, p := range *pd.InvalidParams {
					params = append(params, p.Param)
				}
			}
			if !slices.Equal(params, tc.params) {
				t.Errorf("invalidParams %v, want %v", params, tc.params)
			}
			if tc.allow != "" {
				got := strings.Split(w.Header().Get("Allow"), ", ")
				slices.Sort(got)
				if strings.Join(got, ", ") != tc.allow {
					t.Errorf("Allow %q, want the methods %q", w.Header().Get("Allow"), tc.allow)
				}
			}

			if tc.yamlPath == "" { // the method is not in the YAML: the body is still a ProblemDetails
				if err := spec.Validate(spec.Schema(t, spec.CommonData, "ProblemDetails"), w.Body.Bytes()); err != nil {
					t.Fatalf("not a TS 29.571 ProblemDetails: %v", err)
				}
				return
			}
			in := yamlInput(t, tc.file, tc.yamlPath, tc.method, tc.target, tc.ct, tc.body)
			if tc.requestValid {
				if err := openapi3filter.ValidateRequest(t.Context(), in); err != nil {
					t.Fatalf("test request is not valid against %s: %v", tc.file, err)
				}
			}
			if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
				t.Fatalf("response does not conform to %s %s %s: %v\n%s", tc.file, tc.method, tc.yamlPath, err, w.Body)
			}
		})
	}
}

// checkResponse validates a response against the operation of in: the status code must be
// listed for the operation itself (every Nnwdaf operation also has a "default" response,
// which openapi3filter accepts for any code), then openapi3filter checks the media type
// and the body against that response definition.
func checkResponse(t *testing.T, in *openapi3filter.RequestValidationInput, status int, header http.Header, body []byte) error {
	t.Helper()
	if in.Route.Operation.Responses.Status(status) == nil {
		return fmt.Errorf("status %d is not defined for the operation (only through \"default\")", status)
	}
	return openapi3filter.ValidateResponse(t.Context(), &openapi3filter.ResponseValidationInput{
		RequestValidationInput: in, Status: status, Header: header,
		Body: io.NopCloser(bytes.NewReader(body)), Options: in.Options,
	})
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// yamlInput builds an openapi3filter input for the operation method+path of a 3GPP file.
func yamlInput(t *testing.T, file, path, method, target, ct, body string) *openapi3filter.RequestValidationInput {
	t.Helper()
	doc := spec.Doc(t, file)
	item := doc.Paths.Find(path)
	if item == nil || item.GetOperation(method) == nil {
		t.Fatalf("%s: no operation %s %s", file, method, path)
	}
	req := httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	params := map[string]string{}
	if strings.Contains(path, "{subscriptionId}") {
		p, _, _ := strings.Cut(target, "?")
		params["subscriptionId"] = p[strings.LastIndex(p, "/")+1:]
	}
	return &openapi3filter.RequestValidationInput{
		Request:    req,
		PathParams: params,
		Route:      &routers.Route{Spec: doc, Path: path, PathItem: item, Method: method, Operation: item.GetOperation(method)},
		Options: &openapi3filter.Options{
			IncludeResponseStatus: true,
			// TossiCore does not use OAuth2 on the SBI.
			AuthenticationFunc: openapi3filter.NoopAuthenticationFunc,
		},
	}
}

// TestNnwdafRejectionDetail: the invalidParams reasons name the unsupported analytics, so a
// consumer can tell "not provided by this NWDAF" from a malformed request.
func TestNnwdafRejectionDetail(t *testing.T) {
	e := nnwdafEngine(0)
	for target, want := range map[string]string{
		evRoot + subscriptionsTemplate:         producer.ReasonEventNotSupported,
		aiRoot + "/analytics?event-id=NF_LOAD": producer.ReasonAnalyticsNotSupported,
	} {
		method, body := http.MethodGet, ""
		if strings.HasSuffix(target, subscriptionsTemplate) {
			method, body = http.MethodPost, validSub
		}
		req := httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", jsonCT)
		w := httptest.NewRecorder()
		e.ServeHTTP(w, req)
		var pd gen.ProblemDetails
		if err := json.Unmarshal(w.Body.Bytes(), &pd); err != nil || pd.InvalidParams == nil {
			t.Fatalf("%s: %v %s", target, err, w.Body)
		}
		if r := deref((*pd.InvalidParams)[0].Reason); r != want {
			t.Errorf("%s: reason %q, want %q", target, r, want)
		}
		if ct := w.Header().Get("Content-Type"); ct != problem.ContentType {
			t.Errorf("%s: Content-Type %q", target, ct)
		}
	}
}

// TestYAMLResponseValidationIsEffective guards the harness above: checkResponse refuses a
// status the operation does not define (501 on POST /subscriptions, which the YAML leaves
// out), a ProblemDetails sent as application/json, and a 400 body that is not a
// ProblemDetails; it accepts a correct 400.
func TestYAMLResponseValidationIsEffective(t *testing.T) {
	pd := `{"status":400,"cause":"MANDATORY_IE_INCORRECT"}`
	for _, tc := range []struct {
		name, ct, body string
		status         int
		ok             bool
	}{
		{"correct 400", problem.ContentType, pd, 400, true},
		{"501 not defined for POST", problem.ContentType, pd, 501, false},
		{"400 with the wrong media type", jsonCT, pd, 400, false},
		{"400 body not a ProblemDetails", problem.ContentType, `{"status":"bad"}`, 400, false},
	} {
		in := yamlInput(t, spec.NnwdafEvents, subscriptionsTemplate, http.MethodPost, evRoot+subscriptionsTemplate, jsonCT, validSub)
		err := checkResponse(t, in, tc.status, http.Header{"Content-Type": {tc.ct}}, []byte(tc.body))
		if (err == nil) != tc.ok {
			t.Errorf("%s: error %v, want ok=%t", tc.name, err, tc.ok)
		}
	}
}
