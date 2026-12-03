// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package callback

import (
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/gin-gonic/gin"
)

// TestProducerKindRoutes: the callback path of each producer kind is the route the AMF or SMF
// notifications have always used (and upf-events for the UPF), and the kinds' routes and the other callback routes can be
// registered together (gin panics on a conflict).
func TestProducerKindRoutes(t *testing.T) {
	want := map[gen.NFType]string{gen.NFTypeAMF: AMFEventsPath, gen.NFTypeSMF: SMFEventsPath, gen.NFTypeUPF: UPFEventsPath}
	if len(eekind.All) != len(want) {
		t.Fatalf("%d producer kinds, want %d", len(eekind.All), len(want))
	}
	gin.SetMode(gin.TestMode)
	cb := gin.New().Group("/" + API + "/" + Version)
	noop := func(*gin.Context) {}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("callback routes conflict: %v", r)
		}
	}()
	cb.POST(NFStatusNotifyPath, noop)
	cb.POST(SMFSliceEventsPath, noop)
	for _, k := range eekind.All {
		path := "/" + k.Callback + "/:corrId"
		if path != want[k.NfType] {
			t.Errorf("%s: callback path %s, want %s", k.Kind, path, want[k.NfType])
		}
		cb.POST(path, noop)
	}
}
