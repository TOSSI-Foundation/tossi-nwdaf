// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

package helmchart

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

// The dedicated NWDAF MongoDB started by deploy/mongodb-nwdaf/self-init.sh, rendered offline
// with the cached, pinned Bitnami chart.

const (
	objMongoSTS      = "StatefulSet/nwdaf-mongodb"
	objSelfInitCM    = "ConfigMap/nwdaf-mongodb-self-init"
	readyMarkerCheck = "test -f /tmp/nwdaf-mongodb-ready"
	helmTemplate     = "template"
	flagNamespace    = "--namespace"
)

var mongoDir = filepath.Join(repoRoot, "deploy", "mongodb-nwdaf")

// renderMongo renders the cached mongodb chart, after checking it is the pinned one.
func renderMongo(t *testing.T, files ...string) rendering {
	t.Helper()
	chart := filepath.Join(workDir, "cache", upstream["MONGODB_CHART"])
	b, err := os.ReadFile(chart)
	if err != nil {
		t.Fatalf("cached chart: %v (run make helm-check once)", err)
	}
	if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != upstream["MONGODB_CHART_SHA256"] {
		t.Fatalf("%s is not the pinned chart", chart)
	}
	args := []string{helmTemplate, "nwdaf-mongodb", chart, flagNamespace, "nwdaf-store"}
	for _, f := range files {
		args = append(args, "-f", filepath.Join(mongoDir, f))
	}
	raw, err := helm(t.Context(), args...)
	if err != nil {
		t.Fatal(err)
	}
	r := rendering{raw: raw, objs: map[string]obj{}}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var o obj
		if err := dec.Decode(&o); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("decode: %v", err)
		}
		if o != nil {
			r.objs[str(o, "kind")+"/"+str(o, "metadata", "name")] = o
		}
	}
	return r
}

func mongoContainer(t *testing.T, r rendering) obj {
	t.Helper()
	c := find(at(r.get(t, objMongoSTS), "spec", "template", "spec"), "mongodb", "containers")
	if c == nil {
		t.Fatal("no mongodb container")
	}
	return c
}

func TestMongoSelfInitRendering(t *testing.T) {
	script, err := os.ReadFile(filepath.Join(mongoDir, "self-init.sh"))
	if err != nil {
		t.Fatal(err)
	}
	r := renderMongo(t, "values.yaml", "values-lab-self-init.yaml", "values-persistence-phase3.yaml")

	if got := str(r.get(t, objSelfInitCM), "data", "self-init.sh"); got != string(script) {
		t.Error("the ConfigMap's self-init.sh differs from deploy/mongodb-nwdaf/self-init.sh")
	}
	c := mongoContainer(t, r)
	if cmd := at(c, "command"); !slices.Equal(toStrings(cmd), []string{"/bin/bash", "/opt/nwdaf/self-init.sh"}) {
		t.Errorf("command %v", cmd)
	}
	if a := toStrings(at(c, "args")); len(a) != 0 {
		t.Errorf("args %v, want none (the direct start's args must not survive)", a)
	}
	if p := toStrings(at(c, "readinessProbe", "exec", "command")); !slices.Equal(p, []string{"/bin/sh", "-c", readyMarkerCheck}) {
		t.Errorf("readiness probe %v", at(c, "readinessProbe"))
	}
	if at(c, "livenessProbe", "tcpSocket", "port") != "mongodb" {
		t.Errorf("liveness probe %v, want the TCP probe", at(c, "livenessProbe"))
	}
	pod := at(r.get(t, objMongoSTS), "spec", "template", "spec")
	if num(pod, "terminationGracePeriodSeconds") != 60 {
		t.Errorf("terminationGracePeriodSeconds %v", at(pod, "terminationGracePeriodSeconds"))
	}
	m := find(c, "nwdaf-self-init", "volumeMounts")
	if str(m, "mountPath") != "/opt/nwdaf" || at(m, "readOnly") != true {
		t.Errorf("self-init mount %v", m)
	}
	v := find(pod, "nwdaf-self-init", "volumes")
	if str(v, "configMap", "name") != "nwdaf-mongodb-self-init" || num(v, "configMap", "defaultMode") != 0o555 {
		t.Errorf("self-init volume %v", v)
	}
	// What the script relies on: the Secret files, a writable /tmp for the ready file, the data
	// directory on the claim, the member name it initiates with.
	if str(find(c, "mongodb-secrets", "volumeMounts"), "mountPath") != "/opt/bitnami/mongodb/secrets" {
		t.Error("the Secret is not mounted where self-init.sh reads it")
	}
	tmp := false
	for _, x := range at(c, "volumeMounts").([]any) {
		tmp = tmp || str(x, "mountPath") == "/tmp"
	}
	if !tmp {
		t.Error("no writable /tmp for the ready file")
	}
	if str(find(c, "datadir", "volumeMounts"), "mountPath") != "/bitnami/mongodb" {
		t.Error("datadir is not mounted at /bitnami/mongodb (the script's DBPATH is under it)")
	}
	if find(pod, "datadir", "volumes") != nil {
		t.Error("datadir is still a pod volume (emptyDir) with persistence on")
	}
	vct := at(r.get(t, objMongoSTS), "spec", "volumeClaimTemplates", 0)
	if str(vct, "metadata", "name") != "datadir" || str(vct, "spec", "storageClassName") != "" || str(vct, "spec", "resources", "requests", "storage") != "5Gi" {
		t.Errorf("volumeClaimTemplates %v", vct)
	}
	if _, ok := r.objs["Service/nwdaf-mongodb-headless"]; !ok {
		t.Error("no headless Service: the script's member name nwdaf-mongodb-0.nwdaf-mongodb-headless.nwdaf-store.svc.cluster.local would not resolve")
	}
	if !strings.Contains(string(script), "nwdaf-mongodb-0.nwdaf-mongodb-headless.nwdaf-store.svc.cluster.local:27017") ||
		!strings.Contains(string(script), "RS_NAME:-rsnwdaf") {
		t.Error("the script's default member or replica set name changed")
	}
	// Nothing in the release runs kubectl: no other object mentions it, and the script mentions it
	// only in comments (they explain what it replaces).
	for k, o := range r.objs {
		if k != objSelfInitCM && bytes.Contains(mustYAML(t, o), []byte("kubectl")) {
			t.Errorf("%s mentions kubectl", k)
		}
	}
	for i, line := range strings.Split(string(script), "\n") {
		if code := strings.TrimSpace(line); !strings.HasPrefix(code, "#") && strings.Contains(code, "kubectl") {
			t.Errorf("self-init.sh line %d uses kubectl: %s", i+1, code)
		}
	}
	cmd := exec.CommandContext(t.Context(), "kubeconform", "-strict", "-summary",
		"-kubernetes-version", upstream["KUBE_VERSION"], "-schema-location", upstream["KUBE_SCHEMA_LOCATION"],
		"-cache", filepath.Join(workDir, "kubeconform-cache"), "-")
	cmd.Stdin = bytes.NewReader(r.raw)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("kubeconform: %v\n%s", err, out)
	}
}

// TestMongoSelfInitChangesOnlyTheStart: against the direct-start values (values.yaml +
// values-lab-direct-start.yaml), the overlay adds the ConfigMap and changes only the
// StatefulSet; without the persistence values the data directory stays an emptyDir.
func TestMongoSelfInitChangesOnlyTheStart(t *testing.T) {
	live := renderMongo(t, "values.yaml", "values-lab-direct-start.yaml")
	self := renderMongo(t, "values.yaml", "values-lab-self-init.yaml")
	var added, changed []string
	for k, o := range self.objs {
		l, ok := live.objs[k]
		switch {
		case !ok:
			added = append(added, k)
		case !equalYAML(t, l, o):
			changed = append(changed, k)
		}
	}
	for k := range live.objs {
		if _, ok := self.objs[k]; !ok {
			t.Errorf("%s removed", k)
		}
	}
	slices.Sort(added)
	slices.Sort(changed)
	if !slices.Equal(added, []string{objSelfInitCM}) || !slices.Equal(changed, []string{objMongoSTS}) {
		t.Errorf("added %v, changed %v; want the ConfigMap added and the StatefulSet changed", added, changed)
	}
	if find(at(self.get(t, objMongoSTS), "spec", "template", "spec"), "datadir", "volumes") == nil {
		t.Error("without the persistence values the datadir should stay an emptyDir")
	}
}

func mustYAML(t *testing.T, o obj) []byte {
	t.Helper()
	b, err := yaml.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func equalYAML(t *testing.T, a, b obj) bool {
	t.Helper()
	return bytes.Equal(mustYAML(t, a), mustYAML(t, b))
}

func toStrings(v any) []string {
	l, _ := v.([]any)
	out := make([]string, 0, len(l))
	for _, x := range l {
		s, _ := x.(string)
		out = append(out, s)
	}
	return out
}
