// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package problem

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestNewAndWrite(t *testing.T) {
	pd := New(http.StatusBadRequest, MandatoryIEIncorrect, "analytics event not supported",
		Param("/eventSubscriptions/0/event", "not supported"))
	w := httptest.NewRecorder()
	Write(w, pd)

	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != ContentType {
		t.Errorf("Content-Type = %q", ct)
	}
	var got map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"status": float64(400), "title": "Bad Request", "cause": MandatoryIEIncorrect,
		"detail":        "analytics event not supported",
		"invalidParams": []any{map[string]any{"param": "/eventSubscriptions/0/event", "reason": "not supported"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("body = %v\nwant %v", got, want)
	}
}

func TestOptionalFieldsOmitted(t *testing.T) {
	w := httptest.NewRecorder()
	Write(w, New(http.StatusNotImplemented, "", ""))
	if body := w.Body.String(); body != `{"status":501,"title":"Not Implemented"}` {
		t.Errorf("body = %s", body)
	}
}

func TestParamWithoutReason(t *testing.T) {
	p := Param("event-id", "")
	if p.Param != "event-id" || p.Reason != nil {
		t.Errorf("Param = %+v", p)
	}
}
