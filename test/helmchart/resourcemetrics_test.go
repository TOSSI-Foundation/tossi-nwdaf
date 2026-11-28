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

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"go.yaml.in/yaml/v4"
)

// config.nwdaf.resourceMetrics.enabled adds read access to the resource metrics API in the
// release namespace, and nothing broader.
const (
	resourceMetricsOn  = "config.nwdaf.resourceMetrics.enabled=true"
	objRMRole          = "Role/nwdaf-resource-metrics"
	objRMRoleBinding   = "RoleBinding/nwdaf-resource-metrics"
	objNWDAFDeployment = "Deployment/nwdaf"
	keyEnabled         = "enabled"
)

// noClusterScopedRBAC fails if any rendered object grants cluster-wide access.
func noClusterScopedRBAC(t *testing.T, r rendering) {
	t.Helper()
	for key := range r.objs {
		if strings.HasPrefix(key, "ClusterRole") {
			t.Errorf("%s rendered: the chart must not create cluster-scoped RBAC", key)
		}
	}
}

func TestResourceMetricsOffByDefault(t *testing.T) {
	r := renderChart(t, treePatched, namespace, setFlag, nwdafOn)
	for _, key := range []string{objRMRole, objRMRoleBinding} {
		if _, ok := r.objs[key]; ok {
			t.Errorf("%s rendered while config.nwdaf.resourceMetrics.enabled is false", key)
		}
	}
	noClusterScopedRBAC(t, r)
	if v := at(r.get(t, objNWDAFDeployment), "spec", "template", "spec", "automountServiceAccountToken"); v != nil {
		t.Errorf("automountServiceAccountToken = %v, want it absent (the ServiceAccount disables it)", v)
	}
	if v := at(r.get(t, "ServiceAccount/nwdaf"), "automountServiceAccountToken"); v != false {
		t.Errorf("ServiceAccount automountServiceAccountToken = %v, want false", v)
	}
	cfg := loadRenderedConfig(t, r, str(r.get(t, objNWDAFConfigMap), "data", "nwdafcfg.yaml"))
	if factory.BoolValue(cfg.Configuration.DataCollection.ResourceMetrics.Enabled) {
		t.Error("dataCollection.resourceMetrics.enabled is true by default")
	}
}

func TestResourceMetricsRBACIsNamespacedAndMinimal(t *testing.T) {
	off := renderChart(t, treePatched, namespace, setFlag, nwdafOn)
	on := renderChart(t, treePatched, namespace, setFlag, nwdafOn, setFlag, resourceMetricsOn)
	noClusterScopedRBAC(t, on)
	// Load the configuration first: normalize below masks the Secret the loader needs.
	content := str(on.get(t, objNWDAFConfigMap), "data", "nwdafcfg.yaml")
	cfg := loadRenderedConfig(t, on, content)

	// Exactly the Role and the RoleBinding are added; only the Deployment and the NWDAF
	// ConfigMap change.
	var added, changed []string
	for _, key := range on.keys() {
		o, ok := off.objs[key]
		if !ok {
			added = append(added, key)
			continue
		}
		n := on.objs[key]
		normalize(o)
		normalize(n)
		if !reflect.DeepEqual(o, n) {
			changed = append(changed, key)
		}
	}
	if want := []string{objRMRole, objRMRoleBinding}; !slices.Equal(added, want) {
		t.Errorf("added %v, want %v", added, want)
	}
	if want := []string{objNWDAFConfigMap, objNWDAFDeployment}; !slices.Equal(changed, want) {
		t.Errorf("changed %v, want %v", changed, want)
	}

	role := on.get(t, objRMRole)
	if got := str(role, "apiVersion"); got != "rbac.authorization.k8s.io/v1" {
		t.Errorf("Role apiVersion %q", got)
	}
	if got := str(role, "metadata", "namespace"); got != namespace {
		t.Errorf("Role namespace %q, want %q", got, namespace)
	}
	wantRules := []any{obj{"apiGroups": []any{"metrics.k8s.io"}, "resources": []any{"pods"}, "verbs": []any{"get", "list"}}}
	if rules := at(role, "rules"); !reflect.DeepEqual(rules, wantRules) {
		t.Errorf("Role rules %v, want exactly %v", rules, wantRules)
	}

	rb := on.get(t, objRMRoleBinding)
	if got := str(rb, "metadata", "namespace"); got != namespace {
		t.Errorf("RoleBinding namespace %q", got)
	}
	wantRef := obj{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "nwdaf-resource-metrics"}
	if ref := at(rb, "roleRef"); !reflect.DeepEqual(ref, wantRef) {
		t.Errorf("roleRef %v, want %v", ref, wantRef)
	}
	wantSubjects := []any{obj{"kind": "ServiceAccount", "name": nf, "namespace": namespace}}
	if s := at(rb, "subjects"); !reflect.DeepEqual(s, wantSubjects) {
		t.Errorf("subjects %v, want %v", s, wantSubjects)
	}

	// The Deployment change is only the token mount.
	d := on.get(t, objNWDAFDeployment)
	if v := at(d, "spec", "template", "spec", "automountServiceAccountToken"); v != true {
		t.Errorf("automountServiceAccountToken = %v, want true", v)
	}
	dOff := off.get(t, objNWDAFDeployment)
	delete(at(d, "spec", "template", "spec").(obj), "automountServiceAccountToken")
	if !reflect.DeepEqual(d, dOff) {
		t.Error("the Deployment changes beyond automountServiceAccountToken")
	}

	// The ConfigMap change is only dataCollection.resourceMetrics, which the loader accepts.
	rm := cfg.Configuration.DataCollection.ResourceMetrics
	if !factory.BoolValue(rm.Enabled) || rm.ApiServer != "" || rm.Namespace != "" {
		t.Errorf("resourceMetrics %+v, want enabled with in-cluster defaults", rm)
	}
	var before, after obj
	if err := yaml.Unmarshal([]byte(str(off.get(t, objNWDAFConfigMap), "data", "nwdafcfg.yaml")), &before); err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal([]byte(content), &after); err != nil {
		t.Fatal(err)
	}
	if got := at(after, keyConfiguration, "dataCollection"); !reflect.DeepEqual(got, obj{"resourceMetrics": obj{keyEnabled: true}}) {
		t.Errorf("dataCollection %v, want only resourceMetrics.enabled", got)
	}
	delete(at(after, keyConfiguration).(obj), "dataCollection")
	if !reflect.DeepEqual(before, after) {
		t.Errorf("nwdafcfg.yaml changes beyond dataCollection.resourceMetrics:\nwithout: %v\nwith:    %v", before, after)
	}
}

// The adapter and its Role go together: the chart refuses a configuration that enables one
// without the other, and accepts an explicit setting that agrees.
func TestResourceMetricsMismatchFails(t *testing.T) {
	for _, tc := range []struct {
		chart, config bool
		fails         bool
	}{
		{chart: false, config: true, fails: true},
		{chart: true, config: false, fails: true},
		{chart: true, config: true},
		{chart: false, config: false},
	} {
		values := nwdafValues(obj{"dataCollection": obj{"resourceMetrics": obj{keyEnabled: tc.config}}})
		at(values, "config", nf).(obj)["resourceMetrics"] = obj{keyEnabled: tc.chart}
		r, err := renderErr(t, treePatched, namespace, "-f", valuesFile(t, values))
		if tc.fails {
			if err == nil || !strings.Contains(err.Error(), "resourceMetrics.enabled differs from config.nwdaf.resourceMetrics.enabled") {
				t.Errorf("chart %t config %t: err = %v, want the mismatch error", tc.chart, tc.config, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("chart %t config %t: %v", tc.chart, tc.config, err)
			continue
		}
		if _, ok := r.objs[objRMRole]; ok != tc.chart {
			t.Errorf("chart %t: Role rendered %t", tc.chart, ok)
		}
		noClusterScopedRBAC(t, r)
	}
}
