// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

// supiLike is a synthetic SUPI (internal/testids).
var supiLike = testids.SUPI(7500)

const (
	nfID = "913a2f38-d92d-428b-8af2-15cba6eb8d7e"
)

var t0 = time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)

func valid() HistoryPoint {
	return HistoryPoint{
		Series:   SeriesNFLoad,
		Subject:  map[string]string{SubjectNFType: "AMF", SubjectNFInstanceID: nfID},
		Start:    t0,
		Interval: time.Minute,
		Values:   map[string]float64{"load_mean": 12.5},
	}
}

// TestValidateHistoryPoint: only aggregates of known series pass; anything shaped like a UE
// identifier, an IP address or free text is refused (privacy rule:
// aggregates only, no UE identifier).
const uesMean = "ues_mean"

func TestValidateHistoryPoint(t *testing.T) {
	if err := ValidateHistoryPoint(valid()); err != nil {
		t.Fatalf("valid point refused: %v", err)
	}
	ok := []HistoryPoint{
		{Series: SeriesSliceSessions, Subject: map[string]string{SubjectSnssai: "1-010203"}, Start: t0, Interval: time.Minute, Values: map[string]float64{"sessions_mean": 5}},
		{Series: SeriesSliceUEs, Subject: map[string]string{SubjectSnssai: "2"}, Start: t0, Interval: time.Minute, Values: map[string]float64{uesMean: 1}},
		{Series: SeriesUPFUsage, Subject: map[string]string{SubjectUPF: nfID, SubjectSnssai: "unknown"}, Start: t0, Interval: time.Minute, Values: map[string]float64{"ul_bytes": 0}},
		{Series: SeriesEEReports, Subject: map[string]string{SubjectKind: "AMF_EE", SubjectEvent: "REGISTRATION_STATE_REPORT"}, Start: t0, Interval: time.Minute, Values: map[string]float64{"reports": 3}},
		{Series: SeriesTAUEs, Subject: map[string]string{SubjectTAI: "001-01-00000a"}, Start: t0, Interval: time.Minute, Values: map[string]float64{uesMean: 2}},
		{Series: SeriesTAUEs, Subject: map[string]string{SubjectTAI: "310-410-0001"}, Start: t0, Interval: time.Minute, Values: map[string]float64{uesMean: 2}},
	}
	for _, p := range ok {
		if err := ValidateHistoryPoint(p); err != nil {
			t.Errorf("%s refused: %v", p.Series, err)
		}
	}
	mutate := map[string]func(*HistoryPoint){
		"unknown series":        func(p *HistoryPoint) { p.Series = "ue_location" },
		"SUPI as instance":      func(p *HistoryPoint) { p.Subject[SubjectNFInstanceID] = supiLike },
		"bare IMSI as instance": func(p *HistoryPoint) { p.Subject[SubjectNFInstanceID] = testids.SUPI(7500)[len("imsi-"):] },
		"IP as instance":        func(p *HistoryPoint) { p.Subject[SubjectNFInstanceID] = "192.168.100.1" },
		"extra subject key":     func(p *HistoryPoint) { p.Subject["supi"] = supiLike },
		"missing subject key":   func(p *HistoryPoint) { delete(p.Subject, SubjectNFType) },
		"lowercase NF type":     func(p *HistoryPoint) { p.Subject[SubjectNFType] = "amf" },
		"off-grid start":        func(p *HistoryPoint) { p.Start = t0.Add(30 * time.Second) },
		"zero start":            func(p *HistoryPoint) { p.Start = time.Time{} },
		"sub-second interval":   func(p *HistoryPoint) { p.Interval = time.Millisecond },
		"no values":             func(p *HistoryPoint) { p.Values = map[string]float64{} },
		"NaN value":             func(p *HistoryPoint) { p.Values["load_mean"] = math.NaN() },
		"Inf value":             func(p *HistoryPoint) { p.Values["load_mean"] = math.Inf(1) },
		"value named by UE":     func(p *HistoryPoint) { p.Values[supiLike] = 1 },
	}
	for name, m := range mutate {
		p := valid()
		m(&p)
		if err := ValidateHistoryPoint(p); err == nil || !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: accepted (%v)", name, err)
		}
	}
	bad := []map[string]string{
		{SubjectSnssai: "192.0.2.44"},
		{SubjectSnssai: supiLike},
		{SubjectSnssai: "1-0102"},
	}
	for _, subj := range bad {
		p := HistoryPoint{Series: SeriesSliceSessions, Subject: subj, Start: t0, Interval: time.Minute, Values: map[string]float64{"x": 1}}
		if ValidateHistoryPoint(p) == nil {
			t.Errorf("slice subject %v accepted", subj)
		}
	}
	for _, tai := range []string{supiLike, testids.SUPI(7500)[len("imsi-"):], testids.UEIPv4(1), "001-01-00000A", "001-01-00001", "001-1-000001"} {
		p := HistoryPoint{Series: SeriesTAUEs, Subject: map[string]string{SubjectTAI: tai}, Start: t0, Interval: time.Minute, Values: map[string]float64{uesMean: 1}}
		if ValidateHistoryPoint(p) == nil {
			t.Errorf("tracking area subject %q accepted", tai)
		}
	}
	p := HistoryPoint{Series: SeriesEEReports, Subject: map[string]string{SubjectKind: "AMF_EE", SubjectEvent: supiLike}, Start: t0, Interval: time.Minute, Values: map[string]float64{"reports": 1}}
	if ValidateHistoryPoint(p) == nil {
		t.Error("event named by a SUPI accepted")
	}
}

func TestSubjectKeyAndMatch(t *testing.T) {
	p := valid()
	if got := p.Key(); got != "nfInstanceId="+nfID+",nfType=AMF" {
		t.Errorf("key %q", got)
	}
	q := HistoryQuery{Series: SeriesNFLoad, Subject: map[string]string{SubjectNFType: "AMF"}, From: t0, To: t0.Add(time.Minute)}
	if !MatchesHistory(p, q) {
		t.Error("not matched")
	}
	q.To = t0
	if MatchesHistory(p, q) {
		t.Error("To is exclusive")
	}
	q = HistoryQuery{Series: SeriesNFLoad, Subject: map[string]string{SubjectNFType: "SMF"}}
	if MatchesHistory(p, q) {
		t.Error("subject mismatch matched")
	}
}

// TestValidateAccuracyGroup: accuracy groups name model keys of NF types, slices and tracking
// areas, and models; nothing that looks like a UE identity is kept (privacy rule).
func TestValidateAccuracyGroup(t *testing.T) {
	const amfLoad = "NF_LOAD/AMF/load_mean"
	ok := []AccuracyGroup{
		{Key: amfLoad, Model: "seasonal-naive", Bucket: time.Hour},
		{Key: "NSI_LOAD_LEVEL/1-010203/sessions_mean", Model: "NSI_LOAD_LEVEL/1-010203/sessions_mean/hw/20261116T0000Z", Bucket: time.Hour},
		{Key: "NETWORK_PERFORMANCE/001-01-000001/ues_mean", Model: "persistence", Bucket: 15 * time.Minute},
	}
	for _, g := range ok {
		if err := ValidateAccuracyGroup(g); err != nil {
			t.Errorf("%+v refused: %v", g, err)
		}
	}
	bad := []AccuracyGroup{
		{Key: "NF_LOAD/" + testids.SUPI(1) + "/load_mean", Model: "m", Bucket: time.Hour},
		{Key: "NF_LOAD/" + testids.SUPI(1)[len("imsi-"):] + "/load_mean", Model: "m", Bucket: time.Hour},
		{Key: "NF_LOAD/192.0.2.44/load_mean", Model: "m", Bucket: time.Hour},
		{Key: amfLoad, Model: testids.SUPI(1), Bucket: time.Hour},
		{Key: amfLoad, Model: "m-" + testids.SUPI(75)[len("imsi-"):len("imsi-")+13], Bucket: time.Hour},
		{Key: amfLoad, Model: "m-192.168.100.1", Bucket: time.Hour},
		{Key: amfLoad, Model: "m", Bucket: 0},
		{Key: amfLoad, Model: "m", Bucket: time.Hour, Outcomes: []AccuracyOutcome{{AbsErr: math.NaN()}}},
	}
	for _, g := range bad {
		if err := ValidateAccuracyGroup(g); err == nil {
			t.Errorf("%+v accepted", g)
		}
	}
}
