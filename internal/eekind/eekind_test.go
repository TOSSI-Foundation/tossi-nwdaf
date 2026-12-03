// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package eekind

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestAllIsTheAMFSMFAndUPF: the list holds the two kinds the NWDAF collected from before it
// existed, with the same store kinds, services and callback paths, then the UPF kind
// (Nupf_EventExposure of the UPF fork).
func TestAllIsTheAMFSMFAndUPF(t *testing.T) {
	want := []Info{
		{Kind: "AMF_EE", NfType: "AMF", Service: "namf-evts", Callback: "amf-events"},
		{Kind: "SMF_EE", NfType: "SMF", Service: "nsmf-event-exposure", Callback: "smf-events"},
		{Kind: "UPF_EE", NfType: "UPF", Service: "nupf-ee", Callback: "upf-events"},
	}
	if !reflect.DeepEqual(All, want) {
		t.Errorf("All = %+v, want %+v", All, want)
	}
	if got := NfTypes(); !slices.Equal(got, []string{"AMF", "SMF", "UPF"}) {
		t.Errorf("NfTypes() = %v", got)
	}
	wantServices := map[gen.NFType]gen.ServiceName{
		gen.NFTypeAMF: gen.ServiceNameNamfEvts, gen.NFTypeSMF: gen.ServiceNameNsmfEventExposure, gen.NFTypeUPF: gen.ServiceNameNupfEe,
	}
	if got := Services(); !maps.Equal(got, wantServices) {
		t.Errorf("Services() = %v", got)
	}
	if k, ok := ByNfType(gen.NFTypeSMF); !ok || k.Kind != store.KindSMFEventExposure {
		t.Errorf("ByNfType(SMF) = %+v, %t", k, ok)
	}
	if k, ok := ByNfType(gen.NFTypeUPF); !ok || k.Kind != store.KindUPFEventExposure {
		t.Errorf("ByNfType(UPF) = %+v, %t", k, ok)
	}
	if k, ok := ByNfType(gen.NFTypeUDM); ok {
		t.Errorf("ByNfType(UDM) = %+v, want none", k)
	}
}

// TestCheckRejects: each kind of malformed list is refused, naming the problem.
func TestCheckRejects(t *testing.T) {
	amf, smf := All[0], All[1]
	const badSegment = "callback segment"
	with := func(k Info, change func(*Info)) Info { change(&k); return k }
	cases := []struct {
		name  string
		infos []Info
		want  string
	}{
		{"no kind", []Info{with(amf, func(k *Info) { k.Kind = "" })}, `kind ""`},
		{"the NRF status kind", []Info{with(amf, func(k *Info) { k.Kind = store.KindNRFStatus })}, `kind "NRF_STATUS"`},
		{"invalid NF type", []Info{with(amf, func(k *Info) { k.NfType = "AMFX" })}, "not a TS 29.510 NFType"},
		{"invalid service", []Info{with(amf, func(k *Info) { k.Service = "namf-nope" })}, "not a TS 29.510 ServiceName"},
		{"empty callback", []Info{with(amf, func(k *Info) { k.Callback = "" })}, badSegment},
		{"callback with a slash", []Info{with(amf, func(k *Info) { k.Callback = "amf/events" })}, badSegment},
		{"callback with a parameter", []Info{with(amf, func(k *Info) { k.Callback = ":corrId" })}, badSegment},
		{"kind twice", []Info{amf, with(smf, func(k *Info) { k.Kind = amf.Kind })}, "same kind AMF_EE"},
		{"NF type twice", []Info{amf, with(smf, func(k *Info) { k.NfType = amf.NfType })}, "same NF type AMF"},
		{"service twice", []Info{amf, with(smf, func(k *Info) { k.Service = amf.Service })}, "same service namf-evts"},
		{"callback twice", []Info{amf, with(smf, func(k *Info) { k.Callback = amf.Callback })}, "same callback segment amf-events"},
	}
	for _, tc := range cases {
		err := Check(tc.infos)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error with %q", tc.name, err, tc.want)
		}
	}
	if err := Check(All); err != nil {
		t.Errorf("All: %v", err)
	}
}
