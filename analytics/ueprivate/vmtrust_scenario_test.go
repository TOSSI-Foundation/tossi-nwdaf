// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package ueprivate

import (
	"testing"
	"time"
)

// vmTrustScenario: a complete window with 6 affected and 7 other UEs, reconciled with an equal SMF
// count, with trust as NewFrequency sets it (no package-test override).
func vmTrustScenario(t *testing.T) FrequencyCounts {
	t.Helper()
	x := newFx(t)
	x.f = NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, Now: func() time.Time { return x.now }})
	x.f.CollectionState(true, x.t0.Add(-2*time.Minute))
	activate(t, x.f)
	x.population(6, 7)
	x.closeAndAttest(0)
	return x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
}
