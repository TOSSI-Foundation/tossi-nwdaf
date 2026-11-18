// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

package helmchart

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// TestNFImageOverride: config.<nf>.image (patches/0003) replaces only that NF's container image;
// unset, the chart renders as before.
func TestNFImageOverride(t *testing.T) {
	base := renderChart(t, treePatched, namespace)
	nfs := []string{"amf", "ausf", "nssf", "pcf", "smf", "udm", "udr"}
	var args, want []string
	for _, nf := range nfs {
		args = append(args, "--set", "config."+nf+".image=registry.example.org/lab/5gc-"+nf+":override")
		want = append(want, "Deployment/"+nf)
	}
	r := renderChart(t, treePatched, namespace, args...)
	for _, nf := range nfs {
		key := "Deployment/" + nf
		b, o := base.get(t, key), r.get(t, key)
		if img := str(o, "spec", "template", "spec", "containers", 0, "image"); img != "registry.example.org/lab/5gc-"+nf+":override" {
			t.Errorf("%s image %q", nf, img)
		}
		if img := str(b, "spec", "template", "spec", "containers", 0, "image"); !strings.HasPrefix(img, "ghcr.io/omec-project/5gc-"+nf+":") {
			t.Errorf("%s default image %q", nf, img)
		}
	}
	slices.Sort(want)
	if changed := changedObjects(t, base, r); !slices.Equal(changed, want) {
		t.Errorf("objects changed: %v, want %v", changed, want)
	}
	// Only the image differs in each changed Deployment.
	for _, nf := range nfs {
		key := "Deployment/" + nf
		b, o := base.get(t, key), r.get(t, key)
		c := at(o, "spec", "template", "spec", "containers").([]any)[0].(obj)
		c["image"] = str(b, "spec", "template", "spec", "containers", 0, "image")
		normalize(b)
		normalize(o)
		if !reflect.DeepEqual(b, o) {
			t.Errorf("%s: more than the image changed", key)
		}
	}
}
