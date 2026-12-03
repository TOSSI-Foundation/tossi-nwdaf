// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"slices"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
)

// TestDefaultCollectedTypesAreProducerKinds: the defaults of nrf.statusSubscriptionNfTypes and
// nwdafInfo.servingNfTypeList are producer kinds, so a default configuration always passes the
// producer-type checks, and the message names the kinds. The UPF kind is opt-in: it is not a
// default.
func TestDefaultCollectedTypesAreProducerKinds(t *testing.T) {
	for _, d := range defaultCollectedTypes {
		if !slices.Contains(eekind.NfTypes(), d) {
			t.Errorf("default %s is not a producer kind (%v)", d, eekind.NfTypes())
		}
	}
	if slices.Contains(defaultCollectedTypes, "UPF") {
		t.Errorf("the UPF is collected by default (%v)", defaultCollectedTypes)
	}
	if got := producerTypes(); got != "AMF or SMF or UPF" {
		t.Errorf("producerTypes() = %q", got)
	}
}
