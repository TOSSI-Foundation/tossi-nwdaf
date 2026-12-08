// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

import (
	"regexp"
	"strconv"
	"strings"
)

// Label normalisation. Only three label values ever leave the collector, each normalised to a
// bounded form: an S-NSSAI, a cause, and nothing else (every other label is used for matching
// only and then forgotten: node IDs, NF instance IDs, gNB IPs, DNNs).

// Unknown is the value of an S-NSSAI or cause that does not normalise.
const Unknown = "unknown"

var (
	sdHex      = regexp.MustCompile(`^[0-9a-fA-F]{6}$`)
	causeBad   = regexp.MustCompile(`[^a-z0-9_]+`)
	digitsOnly = regexp.MustCompile(`^[0-9]+$`)
)

// MaxCausesPerProcedure bounds the distinct causes kept per NF, procedure and bucket; the rest
// are summed under "other".
const MaxCausesPerProcedure = 16

// NormalizeSnssai returns "SST" or "SST-sd" (sd as 6 lower-case hex digits), or Unknown.
// format "snssai" reads "1", "1-010203" or "1-010203"; format "metricfunc" reads
// "sd:010203 sst:1".
func NormalizeSnssai(v, format string) string {
	v = strings.TrimSpace(v)
	var sst, sd string
	switch format {
	case FormatMetricfunc:
		for _, f := range strings.Fields(v) {
			switch {
			case strings.HasPrefix(f, "sst:"):
				sst = f[4:]
			case strings.HasPrefix(f, "sd:"):
				sd = f[3:]
			}
		}
	default:
		sst, sd, _ = strings.Cut(v, "-")
	}
	n, err := strconv.Atoi(sst)
	if err != nil || n < 0 || n > 255 || !digitsOnly.MatchString(sst) {
		return Unknown
	}
	if sd == "" || strings.EqualFold(sd, "ffffff") {
		return strconv.Itoa(n)
	}
	if !sdHex.MatchString(sd) {
		return Unknown
	}
	return strconv.Itoa(n) + "-" + strings.ToLower(sd)
}

// NormalizeCause returns a cause in lower snake case, at most 48 characters, or "none" for an
// empty one. A value that looks like an identifier (long digit runs, as in a SUPI or an IP
// address) becomes Unknown.
func NormalizeCause(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "none"
	}
	if looksLikeIdentifier(v) {
		return Unknown
	}
	v = strings.ToLower(v)
	v = causeBad.ReplaceAllString(v, "_")
	v = strings.Trim(v, "_")
	if len(v) > 48 {
		v = strings.TrimRight(v[:48], "_")
	}
	if v == "" || (v[0] < 'a' || v[0] > 'z') && (v[0] < '0' || v[0] > '9') {
		return Unknown
	}
	return v
}

// looksLikeIdentifier: 6 or more consecutive digits (IMSI, MSISDN), or a dotted or colon address.
func looksLikeIdentifier(v string) bool {
	run := 0
	for _, c := range v {
		if c >= '0' && c <= '9' {
			run++
			if run >= 6 {
				return true
			}
		} else {
			run = 0
		}
	}
	return strings.Count(v, ".") >= 3 || strings.Count(v, ":") >= 2
}
