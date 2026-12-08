// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import "math"

// wilsonZ is the two-sided 95 % normal quantile of the Wilson score interval.
const wilsonZ = 1.959964

// WilsonUpper is the upper end of the 95 % Wilson score interval of the share correct/evaluated
// (0..1); 1 when nothing was evaluated.
func WilsonUpper(evaluated, correct int) float64 {
	if evaluated <= 0 {
		return 1
	}
	n := float64(evaluated)
	p := float64(correct) / n
	z2 := wilsonZ * wilsonZ
	centre := p + z2/(2*n)
	half := wilsonZ * math.Sqrt(p*(1-p)/n+z2/(4*n*n))
	return math.Min(1, (centre+half)/(1+z2/n))
}

// Insufficient reports whether the evaluated predictions of a model show, with 95 % confidence,
// an accuracy below thresholdPercent: at least minEvaluated were evaluated and the upper end of
// the Wilson interval of correct/evaluated is below the threshold. A low share over few
// predictions is not enough: 3 correct of 30 is insufficient against 50 % (upper end 26 %), 12 of
// 30 is not yet (upper end 58 %). The interval treats the predictions as independent; predictions
// whose periods overlap are not, so the evidence is weaker than the count suggests and the rule
// errs towards keeping a model only by that much (the AnLF's lease and the MTLF's own backtest
// remain). thresholdPercent <= 0 disables the rule.
func Insufficient(evaluated, correct, minEvaluated int, thresholdPercent float64) bool {
	if thresholdPercent <= 0 || evaluated < max(minEvaluated, 1) {
		return false
	}
	return WilsonUpper(evaluated, correct) < thresholdPercent/100
}
