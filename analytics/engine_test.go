// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package analytics

import (
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/features"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// TestAbnormalBehaviourFeature: AbnormalBehaviour (EventsSubscription 5, AnalyticsInfo 6, TS 29.520
// V18.15.0 Tables 5.1.8-1 and 5.2.8-1) is supported only when the ABNORMAL_BEHAVIOUR engine is
// configured, and nothing else is added (EnAbnormalBehaviour in particular is never supported): the
// sets are compared bit for bit.
func TestAbnormalBehaviourFeature(t *testing.T) {
	if SupportedFeatures().Has(FeatureAbnormalBehaviour) || FeaturesFor().Has(FeatureAbnormalBehaviour) {
		t.Error("AbnormalBehaviour supported without the engine")
	}
	var none *Set
	if none.SupportedFeatures().Has(FeatureAbnormalBehaviour) {
		t.Error("AbnormalBehaviour supported by a nil engine set")
	}
	with := FeaturesFor(gen.NwdafEventNFLOAD, gen.NwdafEventABNORMALBEHAVIOUR)
	if !with.Has(FeatureAbnormalBehaviour) {
		t.Error("AbnormalBehaviour not supported with the engine")
	}
	// EventsSubscription 5, 7, 8, 9, 11, 14, 47 (AnalyticsAccuracy); AnalyticsInfo 3, 6, 8, 9, 10,
	// 13, 36 (AnalyticsAccuracy). Without the engine, the same less 5 (6).
	if with.String() != "4000000025d0" || InfoNumbering(with).String() != "8000013a4" {
		t.Errorf("with the engine: %s / %s, want 4000000025d0 / 8000013a4", with, InfoNumbering(with))
	}
	if without := FeaturesFor(gen.NwdafEventNFLOAD); without.String() != "4000000025c0" || InfoNumbering(without).String() != "800001384" {
		t.Errorf("without the engine: %s / %s, want 4000000025c0 / 800001384", without, InfoNumbering(without))
	}
	if info := InfoNumbering(with); !info.Has(InfoFeatureAbnormalBehaviour) || info.Has(5) {
		t.Errorf("AnalyticsInfo numbering %s: want bit 6, not 5", info)
	}
	if es := InfoFeatures(features.Of(InfoFeatureAbnormalBehaviour)); !es.Has(FeatureAbnormalBehaviour) || es.Has(6) {
		t.Errorf("EventsSubscription numbering %s: want bit 5, not 6", es)
	}
	if f, ok := RequiredFeature(gen.NwdafEventABNORMALBEHAVIOUR); !ok || f != FeatureAbnormalBehaviour {
		t.Errorf("required feature %d %v", f, ok)
	}
	for _, ev := range []gen.NwdafEvent{gen.NwdafEventNFLOAD, gen.NwdafEventNETWORKPERFORMANCE, gen.NwdafEventSLICELOADLEVEL} {
		if _, ok := RequiredFeature(ev); ok {
			t.Errorf("%s gated: the other events keep their behaviour", ev)
		}
	}
}

// TestInfoNumberingRoundTrip: every supported feature maps between the two numberings.
func TestInfoNumberingRoundTrip(t *testing.T) {
	es := FeaturesFor(gen.NwdafEventABNORMALBEHAVIOUR)
	if got := InfoFeatures(InfoNumbering(es)); got.String() != es.String() {
		t.Errorf("round trip %s -> %s -> %s", es, InfoNumbering(es), got)
	}
}
