// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package history exports the historical aggregates (store.History) as JSON Lines or CSV: the
// datasets for offline analysis and model training. The points are aggregates only (privacy
// rule: no UE identifier); the export adds nothing to them.
package history

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Formats.
const (
	FormatJSONL = "jsonl"
	FormatCSV   = "csv"
)

// chunk bounds one read: a day of one series at a time.
const chunk = 24 * time.Hour

// Request is what to export.
type Request struct {
	Series   string
	Subject  map[string]string
	From, To time.Time
	Format   string
}

type jsonPoint struct {
	Series   string             `json:"series"`
	Subject  map[string]string  `json:"subject"`
	Start    time.Time          `json:"start"`
	Interval int64              `json:"intervalSec"`
	Values   map[string]float64 `json:"values"`
}

// Export writes the points of req to w and returns how many it wrote. CSV has one column per
// subject key and per value name of the series (empty when a point has no such value).
func Export(ctx context.Context, h store.History, req Request, w io.Writer) (int, error) {
	if !slices.Contains(store.HistorySeries(), req.Series) {
		return 0, fmt.Errorf("unknown series %q (one of %v)", req.Series, store.HistorySeries())
	}
	if req.To.IsZero() {
		req.To = time.Now().UTC()
	}
	if req.From.IsZero() {
		req.From = req.To.Add(-35 * 24 * time.Hour)
	}
	if !req.From.Before(req.To) {
		return 0, fmt.Errorf("from %s is not before to %s", req.From, req.To)
	}
	var all []store.HistoryPoint
	n := 0
	enc := json.NewEncoder(w)
	for from := req.From; from.Before(req.To); from = from.Add(chunk) {
		to := from.Add(chunk)
		if to.After(req.To) {
			to = req.To
		}
		points, err := h.Range(ctx, store.HistoryQuery{Series: req.Series, Subject: req.Subject, From: from, To: to})
		if err != nil {
			return n, err
		}
		switch req.Format {
		case FormatJSONL, "":
			for _, p := range points {
				if err := enc.Encode(jsonPoint{p.Series, p.Subject, p.Start.UTC(), int64(p.Interval / time.Second), p.Values}); err != nil {
					return n, err
				}
				n++
			}
		case FormatCSV:
			all = append(all, points...)
		default:
			return n, fmt.Errorf("unknown format %q (jsonl or csv)", req.Format)
		}
	}
	if req.Format == FormatCSV {
		return writeCSV(w, all)
	}
	return n, nil
}

func writeCSV(w io.Writer, points []store.HistoryPoint) (int, error) {
	subjectKeys, valueNames := map[string]bool{}, map[string]bool{}
	for _, p := range points {
		for k := range p.Subject {
			subjectKeys[k] = true
		}
		for k := range p.Values {
			valueNames[k] = true
		}
	}
	sk, vn := sorted(subjectKeys), sorted(valueNames)
	sort.SliceStable(points, func(i, j int) bool {
		if !points[i].Start.Equal(points[j].Start) {
			return points[i].Start.Before(points[j].Start)
		}
		return points[i].Key() < points[j].Key()
	})
	cw := csv.NewWriter(w)
	header := append(append([]string{"start", "interval_sec"}, sk...), vn...)
	if err := cw.Write(header); err != nil {
		return 0, err
	}
	for _, p := range points {
		row := []string{p.Start.UTC().Format(time.RFC3339), strconv.FormatInt(int64(p.Interval/time.Second), 10)}
		for _, k := range sk {
			row = append(row, p.Subject[k])
		}
		for _, k := range vn {
			if v, ok := p.Values[k]; ok {
				row = append(row, strconv.FormatFloat(v, 'g', -1, 64))
			} else {
				row = append(row, "")
			}
		}
		if err := cw.Write(row); err != nil {
			return 0, err
		}
	}
	cw.Flush()
	return len(points), cw.Error()
}

func sorted(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
