// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

// Package helmchart checks the NWDAF additions to the SD-Core 5g-control-plane Helm chart
// (deploy/helm/patches) and the Aether OnRamp additions (deploy/onramp). It renders the
// chart offline with helm and checks the result; nothing is installed in a cluster.
//
// Run with "make helm-check", which first prepares the chart trees with
// deploy/helm/prepare-chart.sh. Needs helm and kubeconform on PATH
// (scripts/install-tools.sh), and network access for the first kubeconform run.
package helmchart

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

const (
	// release is the release name OnRamp installs the chart under (deploy/5gc/roles/core).
	release = "sd-core"
	// The chart trees prepare-chart.sh builds.
	treeUpstream = "upstream"
	treePatched  = "patched"
	// nf is the name of the NWDAF's chart objects, labels and Service.
	nf = "nwdaf"
	// Keys of nwdafcfg.yaml.
	keyConfiguration = "configuration"
	keySbi           = "sbi"
)

var (
	repoRoot = mustAbs("../..")
	upstream = readEnvFile(filepath.Join(repoRoot, "deploy", "upstream.env"))
	workDir  = func() string {
		if d := os.Getenv("NWDAF_HELM_WORK"); d != "" {
			return mustAbs(d)
		}
		return filepath.Join(repoRoot, "build", "helm")
	}()
)

func mustAbs(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		panic(err)
	}
	return abs
}

// readEnvFile reads the KEY=VALUE lines of deploy/upstream.env.
func readEnvFile(path string) map[string]string {
	f, err := os.Open(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	env := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			env[k] = v
		}
	}
	if err := sc.Err(); err != nil {
		panic(err)
	}
	return env
}

// chartDir returns the 5g-control-plane chart in a prepared tree ("upstream" or "patched").
func chartDir(t *testing.T, tree string) string {
	t.Helper()
	dir := filepath.Join(workDir, tree, "5g-control-plane")
	if _, err := os.Stat(filepath.Join(dir, "charts")); err != nil {
		t.Fatalf("chart tree %s not prepared (%v): run deploy/helm/prepare-chart.sh or make helm-check", dir, err)
	}
	return dir
}

func helm(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "helm", args...)
	cmd.Env = append(os.Environ(),
		"HELM_CACHE_HOME="+filepath.Join(workDir, "helm-home", "cache"),
		"HELM_CONFIG_HOME="+filepath.Join(workDir, "helm-home", "config"),
		"HELM_DATA_HOME="+filepath.Join(workDir, "helm-home", "data"))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return out, fmt.Errorf("helm %s: %w\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return out, nil
}

// rendering is one "helm template" result.
type rendering struct {
	raw  []byte
	objs map[string]obj // by "Kind/name"
}

type obj = map[string]any

func renderChart(t *testing.T, tree, namespace string, args ...string) rendering {
	t.Helper()
	out, err := renderErr(t, tree, namespace, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func renderErr(t *testing.T, tree, namespace string, args ...string) (rendering, error) {
	t.Helper()
	all := append([]string{"template", release, chartDir(t, tree), "--namespace", namespace}, args...)
	raw, err := helm(t.Context(), all...)
	if err != nil {
		return rendering{}, err
	}
	r := rendering{raw: raw, objs: map[string]obj{}}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var o obj
		if err := dec.Decode(&o); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("decode rendered manifests: %v", err)
		}
		if o == nil {
			continue
		}
		key := str(o, "kind") + "/" + str(o, "metadata", "name")
		if _, dup := r.objs[key]; dup {
			t.Fatalf("object %s rendered twice", key)
		}
		r.objs[key] = o
	}
	return r, nil
}

func (r rendering) get(t *testing.T, key string) obj {
	t.Helper()
	o, ok := r.objs[key]
	if !ok {
		t.Fatalf("%s not rendered", key)
	}
	return o
}

func (r rendering) keys() []string {
	keys := make([]string, 0, len(r.objs))
	for k := range r.objs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// at walks maps (string keys) and lists (int indexes); nil when the path does not exist.
func at(v any, path ...any) any {
	for _, p := range path {
		switch k := p.(type) {
		case string:
			m, ok := v.(map[string]any)
			if !ok {
				return nil
			}
			v = m[k]
		case int:
			l, ok := v.([]any)
			if !ok || k >= len(l) {
				return nil
			}
			v = l[k]
		}
	}
	return v
}

func str(v any, path ...any) string {
	s, _ := at(v, path...).(string)
	return s
}

func num(v any, path ...any) int {
	n, _ := at(v, path...).(int)
	return n
}

// find returns the first element of the list at path whose "name" is name.
func find(v any, name string, path ...any) obj {
	l, _ := at(v, path...).([]any)
	for _, e := range l {
		if m, ok := e.(obj); ok && m["name"] == name {
			return m
		}
	}
	return nil
}

func secretData(t *testing.T, r rendering, name, key string) []byte {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(str(r.get(t, "Secret/"+name), "data", key))
	if err != nil || len(b) == 0 {
		t.Fatalf("Secret %s key %s: %v (%d bytes)", name, key, err, len(b))
	}
	return b
}

// valuesFile writes values to a temporary YAML file for "helm template -f".
func valuesFile(t *testing.T, values any) string {
	t.Helper()
	b, err := yaml.Marshal(values)
	if err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(f, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

// nwdafValues returns chart values that deploy the NWDAF with the given
// nwdafcfg.yaml "configuration" entries.
func nwdafValues(configuration obj) obj {
	return obj{"config": obj{nf: obj{
		"deploy":       true,
		keyAllowShared: true, // the store is not what these renders check (n5_test.go)
		"cfgFiles":     obj{"nwdafcfg.yaml": obj{keyConfiguration: configuration}},
	}}}
}

// subchartValues reads a values file for the sd-core umbrella chart and returns its
// "5g-control-plane" part, written as a values file for the 5g-control-plane chart.
func subchartValues(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var umbrella obj
	if err := yaml.Unmarshal(b, &umbrella); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	sub, ok := umbrella["5g-control-plane"].(obj)
	if !ok {
		t.Fatalf("%s has no 5g-control-plane section", path)
	}
	return valuesFile(t, sub)
}
