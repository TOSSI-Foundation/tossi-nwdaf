// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package eekind lists the Event Exposure producer kinds the NWDAF collects from: for each, the
// store kind of its subscriptions, the producer NF type, the service it is discovered by and the
// callback path segment its notifications arrive at.
//
// It is a leaf package (it imports only internal/store and the generated models), so that
// configuration validation (factory), NRF discovery (consumer, nfstatus) and data collection
// share one list without an import cycle: consumer imports factory, and datacollection imports
// consumer. What a kind does (its requests and notifications) is in package datacollection.
//
// The peer label of a kind in metrics and errors is its NF type ("AMF", "SMF").
package eekind

import (
	"fmt"
	"regexp"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Info describes one producer kind.
type Info struct {
	// Kind is the kind of the subscription records and the "kind" label of the metrics.
	Kind store.Kind
	// NfType is the producer NF type.
	NfType gen.NFType
	// Service is the Event Exposure service the producers are discovered by (service-names) and
	// followed by at the NRF (ServiceNameCond).
	Service gen.ServiceName
	// Callback is the path segment of the notifications under /nnwdaf-callback/v1, followed by
	// the correlation ID.
	Callback string
}

// All is every producer kind, in the order the data collection handles them.
var All = []Info{
	{Kind: store.KindAMFEventExposure, NfType: gen.NFTypeAMF, Service: gen.ServiceNameNamfEvts, Callback: "amf-events"},
	{Kind: store.KindSMFEventExposure, NfType: gen.NFTypeSMF, Service: gen.ServiceNameNsmfEventExposure, Callback: "smf-events"},
	{Kind: store.KindUPFEventExposure, NfType: gen.NFTypeUPF, Service: gen.ServiceNameNupfEe, Callback: "upf-events"},
}

// A malformed list is a programming error: every binary and test using the package fails at once.
func init() {
	if err := Check(All); err != nil {
		panic("eekind: " + err.Error())
	}
}

// segment is a callback path segment: lower-case letters, digits and hyphens.
var segment = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// Check reports the first problem of a list of kinds: a missing or invalid attribute, the NRF
// status subscriptions' own kind, or a kind, NF type, service or callback segment used twice.
func Check(infos []Info) error {
	seen := map[string]int{}
	for i, k := range infos {
		switch {
		case k.Kind == "" || k.Kind == store.KindNRFStatus:
			return fmt.Errorf("kind %d: kind %q", i, k.Kind)
		case !k.NfType.Valid():
			return fmt.Errorf("kind %s: NF type %q is not a TS 29.510 NFType", k.Kind, k.NfType)
		case !k.Service.Valid():
			return fmt.Errorf("kind %s: service %q is not a TS 29.510 ServiceName", k.Kind, k.Service)
		case !segment.MatchString(k.Callback):
			return fmt.Errorf("kind %s: callback segment %q is not lower-case letters, digits and hyphens", k.Kind, k.Callback)
		}
		keys := []string{
			"kind " + string(k.Kind), "NF type " + string(k.NfType), "service " + string(k.Service), "callback segment " + k.Callback,
		}
		for _, key := range keys {
			if j, dup := seen[key]; dup {
				return fmt.Errorf("kinds %d and %d have the same %s", j, i, key)
			}
			seen[key] = i
		}
	}
	return nil
}

// ByNfType returns the kind whose producers have NF type t.
func ByNfType(t gen.NFType) (Info, bool) {
	for _, k := range All {
		if k.NfType == t {
			return k, true
		}
	}
	return Info{}, false
}

// NfTypes returns the producer NF types, in the order of All.
func NfTypes() []string {
	out := make([]string, 0, len(All))
	for _, k := range All {
		out = append(out, string(k.NfType))
	}
	return out
}

// Services returns the Event Exposure service of each producer NF type.
func Services() map[gen.NFType]gen.ServiceName {
	out := make(map[gen.NFType]gen.ServiceName, len(All))
	for _, k := range All {
		out[k.NfType] = k.Service
	}
	return out
}
