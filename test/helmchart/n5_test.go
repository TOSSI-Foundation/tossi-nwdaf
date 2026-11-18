// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

package helmchart

// Defect N5 (V1 readiness review) and D-ALL-7 P1 (owner decision, 2026-10-30): the NWDAF's store
// must be its own database with its own credentials, not SD-Core's shared, unauthenticated
// MongoDB. The chart refuses to deploy the NWDAF with a store but without the URL Secret, unless
// the shared database is explicitly allowed (development only).

import (
	"strings"
	"testing"
)

const (
	errOwnMongodb  = "config.nwdaf.mongodbUrlSecret is required"
	keyAllowShared = "allowSharedMongodb"
	keyMongodb     = "mongodb"
)

// ownStoreValues is nwdafValues(configuration) without the shared-database allowance, with the
// chart values set added.
func ownStoreValues(configuration obj, set obj) obj {
	values := nwdafValues(configuration)
	nwdaf := at(values, "config", nf).(obj)
	delete(nwdaf, keyAllowShared)
	for k, v := range set {
		nwdaf[k] = v
	}
	return values
}

// TestRenderRequiresOwnMongodb: without the URL Secret the render fails; with the Secret (and
// urlFile), with no store at all (mongodb.enabled false), or with allowSharedMongodb it renders.
func TestRenderRequiresOwnMongodb(t *testing.T) {
	refused := map[string][]string{
		"values without the URL Secret": {"-f", valuesFile(t, ownStoreValues(obj{}, nil))},
		"--set deploy=true":             {setFlag, "config.nwdaf.deploy=true"},
	}
	for name, args := range refused {
		if _, err := renderErr(t, treePatched, namespace, args...); err == nil || !strings.Contains(err.Error(), errOwnMongodb) {
			t.Errorf("%s: err = %v, want %q", name, err, errOwnMongodb)
		}
	}
	for name, values := range map[string]obj{
		"own database": ownStoreValues(obj{keyMongodb: obj{"urlFile": "/etc/nwdaf/mongodb/url"}},
			obj{"mongodbUrlSecret": "nwdaf-mongodb-url"}),
		"no store":                ownStoreValues(obj{keyMongodb: obj{keyEnabled: false}}, nil),
		"shared database allowed": ownStoreValues(obj{}, obj{keyAllowShared: true}),
	} {
		if _, err := renderErr(t, treePatched, namespace, "-f", valuesFile(t, values)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
