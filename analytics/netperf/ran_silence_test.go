// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package netperf

import (
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestRANNoInput: with no ran_cell record of any configured gNB in the period, the RAN PM stream
// itself is silent, so GNB_ACTIVE_RATIO has no input (UNAVAILABLE_DATA), not "0 % of the gNBs up";
// with another gNB reporting, the silent one is counted down.
func TestRANNoInput(t *testing.T) {
	e := ranEngine(t, nil, nil)
	if _, err := e.Compute(query(gen.NetworkPerfTypeGNBACTIVERATIO)); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("GNB_ACTIVE_RATIO without RAN PM: %v, want unavailable", err)
	}
	if _, err := e.Compute(query()); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("all types without any input: %v, want unavailable", err)
	}
	// gNB a reports, b of the same TA is silent: a up, b down, 50 %.
	e = ranEngine(t, map[string][]int{cell1: {0, 1, 2}}, nil)
	res, err := e.Compute(query(gen.NetworkPerfTypeGNBACTIVERATIO))
	if err != nil || len(res.NwPerf) != 1 || res.NwPerf[0].RelativeRatio == nil || *res.NwPerf[0].RelativeRatio != 50 {
		t.Errorf("one gNB reporting: %v %s", err, nwPerfJSON(t, res.NwPerf))
	}
}

// TestHORatioCompleteMinutesOnly: a bucket that only overlaps the period is not counted; a
// period with no complete bucket has no handover input.
func TestHORatioCompleteMinutesOnly(t *testing.T) {
	// Minute 0: 10 attempts, 0 successes; minute 1: 10 and 10; minute 2: 10 and 10.
	ho := map[int][2]float64{0: {10, 0}, 1: {10, 10}, 2: {10, 10}}
	e := ranEngine(t, map[string][]int{cell1: {0, 1, 2}, cell2: {0, 1, 2}}, ho)
	q := query(gen.NetworkPerfTypeHOSUCCRATIO)
	// 10:00:30 to 10:03:00: minute 0 is partial and left out, so 20 of 20.
	q.Window = analytics.Window{Start: ranT0.Add(30 * time.Second), End: ranT0.Add(3 * time.Minute)}
	res, err := e.Compute(q)
	if err != nil || len(res.NwPerf) != 1 || res.NwPerf[0].RelativeRatio == nil || *res.NwPerf[0].RelativeRatio != 100 {
		t.Errorf("partial first minute: %v %s, want 100 %%", err, nwPerfJSON(t, res.NwPerf))
	}
	// 10:00:59 to 10:01:01 covers no complete minute: no input.
	q.Window = analytics.Window{Start: ranT0.Add(59 * time.Second), End: ranT0.Add(61 * time.Second)}
	if _, err := e.Compute(q); !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no complete minute: %v, want unavailable", err)
	}
}

// TestRANNoInputWithUEType: NUM_OF_UE and a RAN type asked for together, and neither has data in
// the period: UNAVAILABLE_DATA (500), not an empty "no such data" (204).
func TestRANNoInputWithUEType(t *testing.T) {
	e := ranEngine(t, nil, nil)
	e.src = uecount.New(time.Hour, clock.NewManual(ranT0), nil)
	_, err := e.Compute(query(gen.NetworkPerfTypeNUMOFUE, gen.NetworkPerfTypeHOSUCCRATIO))
	if !errors.Is(err, analytics.ErrUnavailable) {
		t.Errorf("no UE counts and no RAN PM: %v, want unavailable", err)
	}
}
