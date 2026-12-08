// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// Privacy filter (privacy rule: aggregates only, no UE identifier). A scrape is filtered line by
// line BEFORE it is parsed: a line is kept only when its family is on the allow-list of the
// target's NF type and is not denied. The lines of a UE-level family (Denied) never reach the
// parser, so its label values (SUPI, IMSI, UE IP, F-SEID) are never held in a parsed structure;
// they are counted and discarded whole, not relabelled.

// FilterStats counts what a filter pass discarded.
type FilterStats struct {
	// Denied lists the UE-level families seen (each once).
	Denied []string
	// Ignored is the number of other families not on the allow-list.
	Ignored int
}

var (
	histSuffixes = []string{"_bucket", "_sum", "_count"}
	// MaxScrapeBytes bounds one scrape.
	MaxScrapeBytes int64 = 8 << 20
)

// familyOf returns the family a sample name belongs to, given the allowed set: the name itself or
// the name without a histogram/summary suffix.
func familyOf(name string, allowed map[string]bool) string {
	if allowed[name] {
		return name
	}
	for _, s := range histSuffixes {
		if base, ok := strings.CutSuffix(name, s); ok && (allowed[base] || Denied(base)) {
			return base
		}
	}
	return name
}

var metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*`)

// Filter copies the allowed lines of the Prometheus text exposition r to a buffer.
func Filter(r io.Reader, allowed map[string]bool) ([]byte, FilterStats, error) {
	var out bytes.Buffer
	var st FilterStats
	seenDenied := map[string]bool{}
	seenIgnored := map[string]bool{}
	sc := bufio.NewScanner(io.LimitReader(r, MaxScrapeBytes+1))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	var read int64
	for sc.Scan() {
		line := sc.Bytes()
		read += int64(len(line)) + 1
		if read > MaxScrapeBytes {
			return nil, st, fmt.Errorf("scrape larger than %d bytes", MaxScrapeBytes)
		}
		var name string
		switch {
		case len(bytes.TrimSpace(line)) == 0:
			continue
		case line[0] == '#':
			f := strings.Fields(string(line))
			if len(f) < 3 || (f[1] != "HELP" && f[1] != "TYPE") {
				continue // other comments are dropped
			}
			name = f[2]
		default:
			name = metricName.FindString(string(line))
			if name == "" {
				continue
			}
		}
		fam := familyOf(name, allowed)
		if Denied(fam) {
			if !seenDenied[fam] {
				seenDenied[fam] = true
				st.Denied = append(st.Denied, fam)
			}
			continue
		}
		if !allowed[fam] {
			if !seenIgnored[fam] {
				seenIgnored[fam] = true
				st.Ignored++
			}
			continue
		}
		out.Write(line)
		out.WriteByte('\n')
	}
	if err := sc.Err(); err != nil {
		return nil, st, err
	}
	return out.Bytes(), st, nil
}
