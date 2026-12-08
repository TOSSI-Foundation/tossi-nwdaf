// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

// The collection-state guard of ABNORMAL_BEHAVIOUR. Statistics of a period the AMF
// collection did not cover are answered 500 UNAVAILABLE_DATA, the TS 29.520 V18.15.0 answer when
// "the necessary data to perform the service is unavailable" (Table 5.2.7.3-1), never 204 ("no
// exception"). Complete data without an exception is 204. The coverage depends on the AMF
// subscriptions only: during an outage every TA gets the same answer, whatever UEs it held.

package contract

import (
	"net/http"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
)

func TestAbnormalCollectionGuard(t *testing.T) {
	period := `{"startTs": "` + p3t0.Format(time.RFC3339) + `", "endTs": "` + p3t0.Add(30*time.Minute).Format(time.RFC3339) + `"}`
	const emptyTai = `{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000002"}` // no UE was ever seen there
	get := func(t *testing.T, f *abnormalFixture, tai string) (int, string) {
		t.Helper()
		filter := `{"excepIds": ["PING_PONG_ACROSS_CELLS"], "networkArea": {"tais": [` + tai + `]}}`
		target := aiRoot + analyticsTemplate + analyticsQuery(producer.ParamEventID, "ABNORMAL_BEHAVIOUR", producer.ParamSupportedFeatures, "20",
			producer.ParamTgtUe, `{"anyUe": true}`, producer.ParamEventFilter, filter, producer.ParamAnaReq, period)
		w := f.serve(t, http.MethodGet, target, "")
		in := yamlInput(t, spec.NnwdafAnalysis, analyticsTemplate, http.MethodGet, target, "", "")
		if err := checkResponse(t, in, w.Code, w.Header(), w.Body.Bytes()); err != nil {
			t.Fatalf("response does not conform: %v\n%s", err, w.Body)
		}
		cause := ""
		if w.Code >= 400 {
			cause, _ = invalidParams(t, w.Body.Bytes())
		}
		f.noSupi(t, w.Body.Bytes())
		return w.Code, cause
	}
	t.Run("complete collection, no exception: 204", func(t *testing.T) {
		f := abnormalEngine(t)
		if code, cause := get(t, f, emptyTai); code != http.StatusNoContent {
			t.Errorf("%d %s, want 204", code, cause)
		}
	})
	t.Run("AMF outage: 500 UNAVAILABLE_DATA for every TA", func(t *testing.T) {
		f := abnormalEngine(t)
		f.w.MarkIncomplete(p3t0, p3t0.Add(30*time.Minute), "amf-change") // the AMF left during both windows
		for _, tai := range []string{abTai, emptyTai} {
			if code, cause := get(t, f, tai); code != http.StatusInternalServerError || cause != problem.UnavailableData {
				t.Errorf("FINDING: %s during an outage: %d %s, want 500 %s", tai, code, cause, problem.UnavailableData)
			}
		}
	})
}
