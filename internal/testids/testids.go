// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package testids makes the UE identifiers that tests feed to the NWDAF, at run time, so that no
// committed test file or fixture holds a UE-like identifier.
//
// The values are deterministic (the same n gives the same value in every run, for stable tests)
// and recognisably synthetic:
//   - SUPI: "imsi-0010199" + 8 digits: the test PLMN 001-01 with the MSIN prefix 99, outside the
//     provisioned test-subscriber range (MSIN 0100007xxx), so a synthetic SUPI never names a
//     provisioned subscriber;
//   - GPSI: "msisdn-99900" + 7 digits;
//   - UE IPv4 address: 198.51.100.0/24 (TEST-NET-2, RFC 5737, documentation only).
//
// Only tests import this package.
package testids

import (
	"bytes"
	"fmt"
)

// SUPI returns the n-th synthetic SUPI (n ≥ 0).
func SUPI(n int) string { return fmt.Sprintf("imsi-0010199%08d", n) }

// GPSI returns the n-th synthetic GPSI.
func GPSI(n int) string { return fmt.Sprintf("msisdn-99900%07d", n) }

// UEIPv4 returns the n-th synthetic UE address in 198.51.100.1-254.
func UEIPv4(n int) string { return fmt.Sprintf("198.51.100.%d", n%254+1) }

// Fill replaces the placeholders {{SUPI:n}}, {{GPSI:n}} and {{UEIP:n}} of a fixture with the
// synthetic values above; a fixture without placeholders is returned unchanged.
func Fill(doc []byte) []byte {
	out := doc
	for _, k := range []struct {
		tag string
		gen func(int) string
	}{{"SUPI", SUPI}, {"GPSI", GPSI}, {"UEIP", UEIPv4}} {
		for n := range 100 {
			ph := []byte(fmt.Sprintf("{{%s:%d}}", k.tag, n))
			out = bytes.ReplaceAll(out, ph, []byte(k.gen(n)))
		}
	}
	return out
}
