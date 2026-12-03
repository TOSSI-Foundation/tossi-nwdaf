// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package kubemetrics

import (
	"net"
	"net/url"
	"strings"

	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/observation"
)

// Workload maps the pods of one NF Deployment to an NF type. In the TossiCore chart every
// NF's Deployment and Service select the pod label app=<name>, and the NF registers in the
// NRF under its Service name (AMF fqdn "amf", SMF ipv4Addresses ["smf"]). So the label
// value is also the host of the NF's API root.
type Workload struct {
	App     string // value of the selecting pod label
	NFType  string // TS 29.510 NFType
	Service string // Service name the NF registers under; App when empty
}

func (w Workload) service() string {
	if w.Service != "" {
		return w.Service
	}
	return w.App
}

// Resolver lists the NF instances the NWDAF knows (the producer inventory).
type Resolver interface {
	Producers(nfType string) []nfctx.Producer
}

// resolveInstance returns the one inventory instance of w's type whose API root host is w's
// Service ("smf", or "smf.<namespace>[.svc…]"), with the quality flag that explains a
// failure. IP addresses never match: the TossiCore NFs register Service names, and an IP match
// would depend on pod addresses that change on every restart.
func resolveInstance(r Resolver, w Workload, namespace string) (string, observation.Quality) {
	if r == nil {
		return "", observation.QualityInstanceUnresolved
	}
	var ids []string
	for _, p := range r.Producers(w.NFType) {
		if hostMatches(p.APIRoot, w.service(), namespace) {
			ids = append(ids, p.NfInstanceID)
		}
	}
	switch len(ids) {
	case 1:
		return ids[0], 0
	case 0:
		return "", observation.QualityInstanceUnresolved
	default:
		return "", observation.QualityAmbiguous
	}
}

func hostMatches(apiRoot, service, namespace string) bool {
	u, err := url.Parse(apiRoot)
	if err != nil {
		return false
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" || net.ParseIP(host) != nil {
		return false
	}
	labels := strings.Split(host, ".")
	if labels[0] != strings.ToLower(service) {
		return false
	}
	// "smf" alone resolves in the pod's own namespace; a longer name must name it.
	return len(labels) == 1 || labels[1] == strings.ToLower(namespace)
}
