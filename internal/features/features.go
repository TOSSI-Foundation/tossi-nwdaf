// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package features handles supportedFeatures (TS 29.500 §6.6.2; TS 29.571 SupportedFeatures):
// a bitmask in hexadecimal, most significant character first, where the last character
// carries features 1 to 4 and feature 1 is its least significant bit.
package features

import (
	"fmt"
	"math/big"
	"strings"
)

// Set is a set of feature numbers (1, 2, …) of one API. The zero value is the empty set.
type Set struct{ bits big.Int }

// Of returns the set holding the given feature numbers (each at least 1).
func Of(numbers ...int) Set {
	var s Set
	for _, n := range numbers {
		if n < 1 {
			panic(fmt.Sprintf("feature number %d: features are numbered from 1", n))
		}
		s.bits.SetBit(&s.bits, n-1, 1)
	}
	return s
}

// Parse reads a supportedFeatures string. The empty string is the empty set; any
// character other than 0-9, a-f, A-F is an error (TS 29.571 pattern ^[A-Fa-f0-9]*$).
func Parse(hex string) (Set, error) {
	var s Set
	for _, c := range hex {
		if !strings.ContainsRune("0123456789abcdefABCDEF", c) {
			return Set{}, fmt.Errorf("supportedFeatures %q is not hexadecimal", hex)
		}
	}
	if hex != "" {
		s.bits.SetString(hex, 16)
	}
	return s, nil
}

// Has reports whether feature n is in the set.
func (s Set) Has(n int) bool { return n >= 1 && s.bits.Bit(n-1) == 1 }

// Empty reports whether the set has no feature.
func (s Set) Empty() bool { return s.bits.Sign() == 0 }

// Intersect returns the features in both sets.
func (s Set) Intersect(o Set) Set {
	var r Set
	r.bits.And(&s.bits, &o.bits)
	return r
}

// String formats the set as supportedFeatures: lower-case hexadecimal without leading
// zeros, "" for the empty set.
func (s Set) String() string {
	if s.Empty() {
		return ""
	}
	return s.bits.Text(16)
}

// Negotiate returns the supportedFeatures a producer sends back: the features both the
// consumer (consumerHex, as received) and the producer (supported) support (TS 29.500
// §6.6.2). An empty result means the attribute is left out.
func Negotiate(consumerHex string, supported Set) (string, error) {
	consumer, err := Parse(consumerHex)
	if err != nil {
		return "", err
	}
	return consumer.Intersect(supported).String(), nil
}

// The features this NWDAF supports, per API (TS 29.520 §5.1.8 for
// Nnwdaf_EventsSubscription, §5.2.8 for Nnwdaf_AnalyticsInfo, Rel-19 numbering): none, as
// the implemented analytics use no optional feature. A feature's bit is added here
// with the code that implements it.
var (
	EventsSubscription Set
	AnalyticsInfo      Set
)
