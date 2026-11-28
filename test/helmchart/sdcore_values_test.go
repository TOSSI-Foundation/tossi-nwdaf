// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

package helmchart

import (
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"go.yaml.in/yaml/v4"
)

// changedObjects returns the keys of the objects that differ between two renders of the same
// objects, after the per-render values are masked.
func changedObjects(t *testing.T, base, r rendering) []string {
	t.Helper()
	if !slices.Equal(base.keys(), r.keys()) {
		t.Fatalf("objects differ\nbase:    %v\noverlay: %v", base.keys(), r.keys())
	}
	var changed []string
	for key, b := range base.objs {
		o := r.objs[key]
		normalize(b)
		normalize(o)
		if !reflect.DeepEqual(b, o) {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	return changed
}

// TestSDCoreValues: the 5g-control-plane part of deploy/sdcore/values.yaml selects the patched
// NF images, turns their load reporting on, and deploys an NWDAF whose rendered configuration
// loads with the AMF, SMF and UPF collection and the three analytics engines.
func TestSDCoreValues(t *testing.T) {
	values := subchartValues(t, filepath.Join(repoRoot, "deploy", "sdcore", "values.yaml"))
	r := renderChart(t, treePatched, namespace, "-f", values)
	noClusterScopedRBAC(t, r)

	images := map[string]string{
		"amf": "5gc-amf:rel-3.3.2-nwdaf", "smf": "5gc-smf:rel-4.3.3-nwdaf", "ausf": "5gc-ausf:rel-3.1.2-nwdaf",
		"udm": "5gc-udm:rel-3.1.2-nwdaf", "udr": "5gc-udr:rel-3.1.2-nwdaf", "pcf": "5gc-pcf:rel-3.2.2-nwdaf",
		"nssf": "5gc-nssf:rel-3.1.2-nwdaf", "nwdaf": "5gc-nwdaf:0.1.0-dev",
	}
	for nf, image := range images {
		if got := str(r.get(t, "Deployment/"+nf), "spec", "template", "spec", "containers", 0, "image"); got != "127.0.0.1:5000/"+image {
			t.Errorf("%s image %q", nf, got)
		}
		if nf == "nwdaf" {
			continue
		}
		var doc map[string]any
		if err := yaml.Unmarshal([]byte(str(r.get(t, "ConfigMap/"+nf), "data", nf+"cfg.yaml")), &doc); err != nil {
			t.Fatalf("%s: %v", nf, err)
		}
		cfg, _ := doc["configuration"].(map[string]any)
		if cfg == nil || cfg["enableNfLoadReport"] != true || cfg["nfLoadCpus"] != 2 {
			t.Errorf("%s: enableNfLoadReport %v nfLoadCpus %v, want true and 2", nf, cfg["enableNfLoadReport"], cfg["nfLoadCpus"])
		}
	}

	c := loadRenderedConfig(t, r, str(r.get(t, objNWDAFConfigMap), "data", "nwdafcfg.yaml")).Configuration
	if got := c.Nrf.StatusSubscriptionNfTypes; !slices.Equal(got, []string{"AMF", "SMF", "UPF"}) {
		t.Errorf("statusSubscriptionNfTypes %v", got)
	}
	if got := c.DataCollection.NrfLoad.NfTypes; !slices.Equal(got, []string{"AUSF", "UDM", "UDR", "PCF", "NSSF"}) {
		t.Errorf("nrfLoad.nfTypes %v", got)
	}
	if u := c.DataCollection.Upf; u == nil || u.Enabled == nil || !*u.Enabled || u.ReportingPeriod != 30*time.Second {
		t.Errorf("dataCollection.upf %+v", u)
	}
	ev := c.DataCollection.Amf.Events
	if len(ev) != 3 || ev[2].Type != "UES_IN_AREA_REPORT" || ev[2].Snssai == nil || ev[2].Snssai.Sst != 1 || ev[2].Snssai.Sd != "010203" {
		t.Errorf("amf events %+v", ev)
	}
	a := c.Analytics
	if !slices.Equal(a.Engines, []string{factory.EngineNFLoad, factory.EngineSliceLoad, factory.EngineNsiLoad}) ||
		len(a.SliceLoad.Slices) != 1 || a.SliceLoad.Slices[0].Sst != 1 || a.SliceLoad.Slices[0].Sd != "010203" || a.SliceLoad.Slices[0].Capacity != 100 {
		t.Errorf("analytics %+v", *a)
	}
}
