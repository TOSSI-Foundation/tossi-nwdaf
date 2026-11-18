// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

package helmchart

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

// TestPhase3PersistentVolume: the prepared PV is the one cluster-scoped object, local to node1,
// Retain, reserved for the dedicated MongoDB's claim, and valid for the cluster's API version.
func TestPhase3PersistentVolume(t *testing.T) {
	path := filepath.Join(repoRoot, "deploy", "mongodb-nwdaf", "pv-node1-phase3.yaml")
	b := mustRead(t, path)
	var pv obj
	if err := yaml.Unmarshal(b, &pv); err != nil {
		t.Fatal(err)
	}
	if str(pv, "kind") != "PersistentVolume" || str(pv, "spec", "persistentVolumeReclaimPolicy") != "Retain" ||
		str(pv, "spec", "storageClassName") != "" || str(pv, "spec", "claimRef", "namespace") != "nwdaf-store" ||
		str(pv, "spec", "claimRef", "name") != "datadir-nwdaf-mongodb-0" || str(pv, "spec", "local", "path") != "/var/lib/nwdaf-mongodb" ||
		str(pv, "spec", "nodeAffinity", "required", "nodeSelectorTerms", 0, "matchExpressions", 0, "values", 0) != "node1" {
		t.Errorf("PersistentVolume %v", pv)
	}
	if strings.Contains(string(b), "hostPath") {
		t.Error("hostPath volume: use a local volume with node affinity")
	}
	cache := filepath.Join(workDir, "kubeconform-cache")
	if err := os.MkdirAll(cache, 0o755); err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), "kubeconform", "-strict", "-summary",
		"-kubernetes-version", upstream["KUBE_VERSION"], "-schema-location", upstream["KUBE_SCHEMA_LOCATION"],
		"-cache", cache, path).CombinedOutput()
	if err != nil {
		t.Errorf("kubeconform: %v\n%s", err, out)
	}
	t.Logf("kubeconform: %s", strings.TrimSpace(string(out)))
}
