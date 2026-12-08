// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package history

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
)

func TestExport(t *testing.T) {
	t0 := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	m := memory.New(memory.Options{Clock: clock.NewManual(t0.Add(time.Hour))})
	var pts []store.HistoryPoint
	for i := range 3 {
		pts = append(pts, store.HistoryPoint{
			Series: store.SeriesSliceSessions, Subject: map[string]string{store.SubjectSnssai: "1-010203"},
			Start: t0.Add(time.Duration(i) * time.Minute), Interval: time.Minute,
			Values: map[string]float64{"sessions_mean": float64(i), "sessions_max": float64(2 * i)},
		})
	}
	pts[0].Values = map[string]float64{"sessions_mean": 0} // no max: empty CSV cell
	if err := m.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	n, err := Export(context.Background(), m.History(), Request{Series: store.SeriesSliceSessions, From: t0, To: t0.Add(time.Hour), Format: FormatCSV}, &buf)
	if err != nil || n != 3 {
		t.Fatalf("csv: %d %v", n, err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if lines[0] != "start,interval_sec,snssai,sessions_max,sessions_mean" || lines[1] != "2026-11-13T10:00:00Z,60,1-010203,,0" || lines[3] != "2026-11-13T10:02:00Z,60,1-010203,4,2" {
		t.Errorf("csv:\n%s", buf.String())
	}
	buf.Reset()
	n, err = Export(context.Background(), m.History(), Request{Series: store.SeriesSliceSessions, From: t0, To: t0.Add(2 * time.Minute)}, &buf)
	if err != nil || n != 2 || !strings.Contains(buf.String(), `"intervalSec":60`) {
		t.Errorf("jsonl: %d %v %s", n, err, buf.String())
	}
	if _, err := Export(context.Background(), m.History(), Request{Series: "ue_location"}, &buf); err == nil {
		t.Error("unknown series accepted")
	}
}
