// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package kubemetrics

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// binarySuffixes and decimalSuffixes are the Kubernetes quantity suffixes
// (k8s.io/apimachinery resource.Quantity): a number, then a binary-SI suffix, a
// decimal-SI suffix, or a decimal exponent (e3, E-2). The metrics API sends CPU in
// nanocores ("31506418n") and memory in kibibytes ("26592Ki").
var binarySuffixes = map[string]float64{
	"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40, "Pi": 1 << 50, "Ei": 1 << 60,
}

var decimalSuffixes = map[string]float64{
	"n": 1e-9, "u": 1e-6, "m": 1e-3, "": 1, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18,
}

// ParseQuantity returns the value of a Kubernetes quantity string ("31506418n", "26592Ki", "500m", "1Gi"). It accepts the
// canonical forms the API server emits and rejects anything else, including negative,
// infinite and NaN values (resource usage cannot be negative).
func ParseQuantity(s string) (float64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty quantity")
	}
	end := len(s)
	for end > 0 && !isDigitOrDot(s[end-1]) {
		end--
	}
	number, suffix := s[:end], s[end:]
	if number == "" || strings.HasPrefix(number, "-") || strings.HasPrefix(number, "+") {
		return 0, fmt.Errorf("quantity %q: not a non-negative number", s)
	}
	// A decimal exponent ("1e3", "5E-2") ends in digits, so it is still in number.
	var mult float64
	if e := strings.IndexAny(number, "eE"); e >= 0 {
		if suffix != "" {
			return 0, fmt.Errorf("quantity %q: exponent and suffix together", s)
		}
		exp, err := strconv.Atoi(number[e+1:])
		if err != nil {
			return 0, fmt.Errorf("quantity %q: bad exponent", s)
		}
		number, mult = number[:e], math.Pow10(exp)
	} else if m, ok := binarySuffixes[suffix]; ok {
		mult = m
	} else if m, ok := decimalSuffixes[suffix]; ok {
		mult = m
	} else {
		return 0, fmt.Errorf("quantity %q: unknown suffix %q", s, suffix)
	}
	if strings.Count(number, ".") > 1 || number == "." {
		return 0, fmt.Errorf("quantity %q: not a number", s)
	}
	v, err := strconv.ParseFloat(number, 64)
	if err != nil {
		return 0, fmt.Errorf("quantity %q: %w", s, err)
	}
	v *= mult
	if math.IsInf(v, 0) || math.IsNaN(v) || v < 0 {
		return 0, fmt.Errorf("quantity %q: out of range", s)
	}
	return v, nil
}

// isDigitOrDot marks where the suffix starts: the suffix is the trailing run of other
// characters, so an exponent form ("1e-3"), which ends in a digit, stays whole.
func isDigitOrDot(c byte) bool {
	return (c >= '0' && c <= '9') || c == '.'
}
