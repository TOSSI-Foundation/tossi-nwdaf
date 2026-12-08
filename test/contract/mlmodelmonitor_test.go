// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodelmonitor"
)

const mlMonFile = "TS29520_Nnwdaf_MLModelMonitor.yaml"

type monModels struct{}

func (monModels) InstalledByUID() map[int]mlmodelmonitor.InstalledModel {
	return map[int]mlmodelmonitor.InstalledModel{3: {Key: "NF_LOAD/AMF/load_mean", ModelID: "hw-3"}}
}

type monAccuracy struct{}

func (monAccuracy) TallyModel(string, string) (int, int, time.Time) { return 40, 30, p3t0 }

type monSink struct {
	got []mlmodelmonitor.MLModelMonitorNotify
}

func (s *monSink) NotifyMonitor(_ context.Context, _ string, b mlmodelmonitor.MLModelMonitorNotify) error {
	s.got = append(s.got, b)
	return nil
}

// TestMLModelMonitorConformsToTS29520: the subscription this NWDAF accepts (as the MTLF sends it),
// the 201 body and the notification are valid MLModelMonitorSub and MLModelMonitorNotify bodies.
func TestMLModelMonitorConformsToTS29520(t *testing.T) {
	sub := []byte(`{"modelIds": [3], "notificationUri": "http://nwdaf-mtlf:8080/mlmodelmonitor-notify",
		"notifCorrId": "mtlf-1", "modelMetric": "ACCURACY", "accuThreshold": 60, "eventReportReq": {"repPeriod": 600}}`)
	if err := validate(schemaFor(t, mlMonFile, "MLModelMonitorSub"), sub); err != nil {
		t.Fatalf("request: %v", err)
	}
	out := &monSink{}
	clk := clock.NewManual(p3t0.Add(time.Hour))
	s := mlmodelmonitor.New(mlmodelmonitor.Options{
		Models: monModels{}, Accuracy: monAccuracy{}, Notifier: out, Clock: clk,
		Root: "https://nwdaf.example.org:29520/nnwdaf-mlmodelmonitor/v1",
	})
	_, _, created, pd := s.Create(sub)
	if pd != nil {
		t.Fatalf("create: %+v", pd)
	}
	b, err := json.Marshal(created)
	if err != nil {
		t.Fatal(err)
	}
	if err = validate(schemaFor(t, mlMonFile, "MLModelMonitorSub"), b); err != nil {
		t.Errorf("201 body: %v\n%s", err, b)
	}
	s.Check(context.Background(), clk.Now())
	if len(out.got) != 1 {
		t.Fatalf("%d notifications", len(out.got))
	}
	b, err = json.Marshal(out.got[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := validate(schemaFor(t, mlMonFile, "MLModelMonitorNotify"), b); err != nil {
		t.Errorf("notification: %v\n%s", err, b)
	}
	if acc := out.got[0].ModelAccuInfos[0]; *acc.MlModelAcc != 75 || !*out.got[0].AccuMeetInd {
		t.Errorf("notification %s", b)
	}
}
