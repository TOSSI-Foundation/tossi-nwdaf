// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

// TestValidatePendingPrediction: only aggregate keys, subjects and models are kept (privacy rule:
// aggregates only, no UE identifier).
func TestValidatePendingPrediction(t *testing.T) {
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	ok := PendingPrediction{
		Key: "NF_LOAD/PCF/load_mean", Series: SeriesNFLoad, Value: "load_mean", Model: "hw-1",
		Subject: map[string]string{SubjectNFType: "PCF"}, Made: t0, ValidStart: t0, ValidEnd: t0.Add(time.Hour), Mean: 3,
	}
	if err := ValidatePendingPrediction(ok); err != nil {
		t.Fatalf("valid prediction refused: %v", err)
	}
	for name, change := range map[string]func(*PendingPrediction){
		"UE identity as subject": func(p *PendingPrediction) { p.Subject = map[string]string{SubjectNFType: testids.SUPI(7591)} },
		"unknown subject key":    func(p *PendingPrediction) { p.Subject = map[string]string{"supi": "x"} },
		"UE identity in model":   func(p *PendingPrediction) { p.Model = "hw-" + testids.SUPI(7591)[len("imsi-"):] },
		"unknown series":         func(p *PendingPrediction) { p.Series = "ue_locations" },
		"empty period":           func(p *PendingPrediction) { p.ValidEnd = p.ValidStart },
		"not a model key":        func(p *PendingPrediction) { p.Key = "UE/" + testids.SUPI(7591)[len("imsi-"):] + "/x" },
	} {
		p := ok
		p.Subject = map[string]string{SubjectNFType: "PCF"}
		change(&p)
		if ValidatePendingPrediction(p) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
