// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package netperf

// RAN-based network performance types (TS 23.288 V18.13.0 Table 6.6.3-1; input Table 6.6.2-1:
// OAM statistics on RAN status, load and performance per cell). The RAN input is the ran_cell
// history written by the NWDAF OAM collector from the RAN PM adapter (OCUDU).
//
// Provided:
//   - GNB_ACTIVE_RATIO ("gNB status information: average ratio of gNBs that have been up and
//     running during the entire analytics target period in the area subset"): a gNB counts as up
//     when one of its cells has a RAN PM record for every complete minute of the period. The
//     liveness of the PM stream stands for gNB status, an approximation: OCUDU reports no cell
//     availability (TS 28.552 5.1.4.1 is not in its JSON). When no configured gNB has a record
//     in the period the stream itself is silent and the type has no input (not "0 % up").
//   - HO_SUCC_RATIO ("mobility performance: average ratio of successful handover"):
//     MM.HoExeIntraSucc / MM.HoExeIntraReq (TS 28.552 5.1.1.6.2) summed over the one-minute
//     buckets entirely inside the period, from the gNB's CU-CP record; omitted when no handover
//     was attempted. Intra-gNB executions only: a part of "successful handover".
//
// Both are approximations from a non-MnS source: their provenance Basis is mapped 3GPP.
//
// Not provided (refused): GNB_RSC_USAGE_* (OCUDU reports PRB usage only for TDD cells and no
// PRB available/total; FDD cells have no source), SESS_SUCC_RATIO (OCUDU serialises the PDU-session
// counters of one S-NSSAI only), GNB_COMPUTING/MEMORY/DISK_USAGE (no source).
//
// relativeRatio is a SamplingRatio (TS 29.571: 1..100). A ratio of 0 cannot be expressed that
// way: it is given as absoluteNum 0 (NOTE 1 of TS 29.520 Table 5.1.6.2.23-1 allows either).

import (
	"context"
	"math"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// RANNode is one gNB of the configuration: its tracking area, the ran_cell subjects of its
// cells ("pci-1") and of its CU-CP ("cucp").
type RANNode struct {
	Name  string
	Tai   gen.Tai
	Cells []string
	CUCP  string
}

// History value names of the RAN PM collector (ranpm.HistoryName of the TS 28.552 names).
const (
	valHoExeReq  = "mm_hoexeintrareq"
	valHoExeSucc = "mm_hoexeintrasucc"
)

const ranTimeout = 5 * time.Second

// ranSettle: a minute is judged only when it ended this long ago, so the RAN PM pipeline (adapter
// minute + poll interval + history delay) has written it; a gNB is not reported down because its
// last minute is still on the way.
const ranSettle = 3 * time.Minute

// WithRAN enables the RAN-based types for the configured gNBs, from the ran_cell history.
func (e *Engine) WithRAN(h store.History, nodes []RANNode) *Engine {
	e.ran = h
	e.ranNodes = nodes
	for _, n := range nodes {
		e.known[uecount.TAIKey(n.Tai)] = true
	}
	return e
}

func (e *Engine) supports(t gen.NetworkPerfType) bool {
	switch t {
	case gen.NetworkPerfTypeNUMOFUE:
		return true
	case gen.NetworkPerfTypeGNBACTIVERATIO, gen.NetworkPerfTypeHOSUCCRATIO:
		return e.ran != nil && len(e.ranNodes) > 0
	}
	return false
}

// wanted returns the requested types this engine provides (all of them when none is requested).
func (e *Engine) wanted(q analytics.Query) []gen.NetworkPerfType {
	all := []gen.NetworkPerfType{gen.NetworkPerfTypeNUMOFUE}
	if e.ran != nil && len(e.ranNodes) > 0 {
		all = append(all, gen.NetworkPerfTypeGNBACTIVERATIO, gen.NetworkPerfTypeHOSUCCRATIO)
	}
	if len(q.NwPerfTypes) == 0 {
		return all
	}
	var out []gen.NetworkPerfType
	seen := map[gen.NetworkPerfType]bool{}
	for _, t := range q.NwPerfTypes {
		if e.supports(t) && !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

func ratioInfo(t gen.Tai, typ gen.NetworkPerfType, ratio float64) gen.NetworkPerfInfo {
	tais := []gen.Tai{t}
	in := gen.NetworkPerfInfo{NetworkArea: &gen.NpcfBDTPolicyControlNetworkAreaInfo{Tais: &tais}, NwPerfType: ptr(typ)}
	pct := int(math.Round(100 * math.Max(0, math.Min(1, ratio))))
	if pct == 0 {
		zero := 0
		in.AbsoluteNum = &zero
	} else {
		in.RelativeRatio = &pct
	}
	return in
}

// completeMinutes are the starts of the one-minute buckets entirely inside w and before now (the
// settled time).
func completeMinutes(w analytics.Window, now time.Time) []time.Time {
	end := w.End
	if limit := now.Truncate(time.Minute); end.After(limit) {
		end = limit
	}
	var out []time.Time
	for t := w.Start.Truncate(time.Minute); !t.Add(time.Minute).After(end); t = t.Add(time.Minute) {
		if !t.Before(w.Start) {
			out = append(out, t)
		}
		if len(out) > 100_000 {
			break
		}
	}
	return out
}

func (e *Engine) ranPoints(subject string, w analytics.Window) ([]store.HistoryPoint, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ranTimeout)
	defer cancel()
	return e.ran.Range(ctx, store.HistoryQuery{
		Series:  store.SeriesRANCell,
		Subject: map[string]string{store.SubjectCell: subject}, From: w.Start.Truncate(time.Minute), To: w.End,
	})
}

// activeRatio is the share of the TA's gNBs with a cell record in every complete minute of w.
func (e *Engine) activeRatio(t gen.Tai, w analytics.Window, now time.Time) (float64, int, bool, error) {
	minutes := completeMinutes(w, now.Add(-ranSettle))
	if len(minutes) == 0 {
		return 0, 0, false, nil
	}
	nodes, up, samples := 0, 0, 0
	for _, n := range e.ranNodes {
		if uecount.TAIKey(n.Tai) != uecount.TAIKey(t) {
			continue
		}
		nodes++
		have := map[int64]bool{}
		for _, c := range n.Cells {
			pts, err := e.ranPoints(c, w)
			if err != nil {
				return 0, 0, false, err
			}
			for _, p := range pts {
				have[p.Start.Unix()] = true
			}
			samples += len(pts)
		}
		all := true
		for _, m := range minutes {
			if !have[m.Unix()] {
				all = false
				break
			}
		}
		if all {
			up++
		}
	}
	if nodes == 0 {
		return 0, 0, false, nil
	}
	if samples == 0 {
		// No record of the TA's gNBs. Liveness of the PM stream stands for gNB status, so silence
		// is evidence of a gNB down only while the stream itself is alive: when no configured gNB
		// has a record in the period either, the input is missing, not "0 % up".
		alive, err := e.ranAlive(w)
		if err != nil || !alive {
			return 0, 0, false, err
		}
	}
	return float64(up) / float64(nodes), samples, true, nil
}

// ranAlive reports whether any configured gNB has a cell record in w: the RAN PM stream was
// delivering in the period.
func (e *Engine) ranAlive(w analytics.Window) (bool, error) {
	for _, n := range e.ranNodes {
		for _, c := range n.Cells {
			pts, err := e.ranPoints(c, w)
			if err != nil {
				return false, err
			}
			if len(pts) > 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

// hoRatio is the handover execution success ratio of the TA's gNBs over w, from the one-minute
// buckets entirely inside w (a bucket that only overlaps the period would add handovers from
// outside it).
func (e *Engine) hoRatio(t gen.Tai, w analytics.Window) (float64, int, bool, error) {
	var req, succ float64
	samples := 0
	for _, n := range e.ranNodes {
		if uecount.TAIKey(n.Tai) != uecount.TAIKey(t) || n.CUCP == "" {
			continue
		}
		pts, err := e.ranPoints(n.CUCP, w)
		if err != nil {
			return 0, 0, false, err
		}
		for _, p := range pts {
			if p.Start.Before(w.Start) || p.Start.Add(time.Minute).After(w.End) {
				continue
			}
			r, okr := p.Values[valHoExeReq]
			s, oks := p.Values[valHoExeSucc]
			if okr && oks {
				req += r
				succ += s
				samples++
			}
		}
	}
	if req <= 0 {
		return 0, samples, false, nil
	}
	return math.Min(1, succ/req), samples, true, nil
}

// computeRAN adds the RAN-based entries of a TA.
func (e *Engine) computeRAN(res *analytics.Result, t gen.Tai, typ gen.NetworkPerfType, w analytics.Window, now time.Time) error {
	var (
		ratio   float64
		samples int
		ok      bool
		err     error
		input   string
		note    string
	)
	switch typ {
	case gen.NetworkPerfTypeGNBACTIVERATIO:
		ratio, samples, ok, err = e.activeRatio(t, w, now)
		input, note = "ran.gnb.up", "share of the TA's gNBs with RAN PM records in every complete minute (PM stream liveness, an approximation of gNB status)"
	case gen.NetworkPerfTypeHOSUCCRATIO:
		ratio, samples, ok, err = e.hoRatio(t, w)
		input, note = "ran.ho.exe.success", "MM.HoExeIntraSucc / MM.HoExeIntraReq (TS 28.552 5.1.1.6.2) over the period, CU-CP totals"
	default:
		return nil
	}
	if err != nil || !ok {
		return err
	}
	res.NwPerf = append(res.NwPerf, ratioInfo(t, typ, ratio))
	res.Samples += samples
	res.Provenance = append(res.Provenance, analytics.Provenance{
		Subject: uecount.TAIKey(t), Input: input, Collector: "oam/ran-pm-adapter (OCUDU) history/" + store.SeriesRANCell,
		// The RAN PM adapter is a JSON API, not a TS 28.532 MnS, and both values are
		// approximations of their TS 28.552 counterparts: a mapped input.
		Basis: observation.BasisMapped3GPP, Samples: samples, From: w.Start, To: w.End, Note: note,
	})
	return nil
}
