// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build helm

package helmchart

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"go.yaml.in/yaml/v4"
)

const (
	namespace = "aether-5gc" // the namespace OnRamp installs SD-Core into
	// metricsShutdownTimeout mirrors service.metricsShutdownTimeout: after the SBI drain
	// (bounded by shutdownGracePeriod, which also bounds NRF deregistration) the metrics
	// listener gets this long to stop.
	metricsShutdownTimeout = 2 * time.Second
	// defaultTerminationGrace is the Kubernetes default when the pod spec sets none.
	defaultTerminationGrace = 30 * time.Second
)

// The NF ConfigMaps that receive config.logger (configmap-<nf>.yaml) in the default values.
var nfsWithChartLogger = []string{
	"ConfigMap/amf", "ConfigMap/ausf", "ConfigMap/nrf", "ConfigMap/nssf", "ConfigMap/pcf",
	"ConfigMap/smf", "ConfigMap/udm", "ConfigMap/udr", "ConfigMap/webui",
}

const (
	setFlag = "--set"
	// nwdafOn also allows the shared MongoDB, which the chart otherwise refuses (N5): these
	// renders check the objects, not the store; n5_test.go checks the refusal.
	nwdafOn    = "config.nwdaf.deploy=true," + allowShared
	monitorsOn = "servicemonitor.enabled=true"
	// allowShared lets a render use the shared MongoDB (development only, N5).
	allowShared = "config.nwdaf.allowSharedMongodb=true"
)

// The objects the patch adds when config.nwdaf.deploy is true.
var nwdafObjects = []string{
	objNWDAFConfigMap, "Deployment/nwdaf", "Secret/nwdaf-certs", "Service/nwdaf", "ServiceAccount/nwdaf",
}

func TestLint(t *testing.T) {
	for _, tc := range []struct {
		tree string
		args []string
	}{
		{treeUpstream, nil},
		{treePatched, nil},
		{treePatched, []string{setFlag, nwdafOn}},
		{treePatched, []string{setFlag, nwdafOn, setFlag, monitorsOn}},
	} {
		args := append([]string{"lint", "--strict", chartDir(t, tc.tree), "--namespace", namespace}, tc.args...)
		if out, err := helm(t.Context(), args...); err != nil {
			t.Errorf("%v\n%s", err, out)
		}
	}
}

// With config.nwdaf.deploy false the patched chart renders the same objects as upstream.
// The one difference is the new logger entry, which every NF configuration receives
// with the rest of config.logger.
func TestDeployFalseMatchesUpstream(t *testing.T) {
	for _, args := range [][]string{nil, {setFlag, monitorsOn}} {
		up := renderChart(t, treeUpstream, namespace, args...)
		pa := renderChart(t, treePatched, namespace, args...)
		if !slices.Equal(up.keys(), pa.keys()) {
			t.Fatalf("%v: objects differ\nupstream: %v\npatched:  %v", args, up.keys(), pa.keys())
		}
		var withLogger []string
		for key, u := range up.objs {
			p := pa.objs[key]
			normalize(u)
			normalize(p)
			if dropAddedNWDAFLogger(t, key, u, p) {
				withLogger = append(withLogger, key)
			}
			if !reflect.DeepEqual(u, p) {
				t.Errorf("%v: %s differs from upstream:\nupstream: %v\npatched:  %v", args, key, u, p)
			}
		}
		slices.Sort(withLogger)
		if !slices.Equal(withLogger, nfsWithChartLogger) {
			t.Errorf("logger.NWDAF added to %v, want %v", withLogger, nfsWithChartLogger)
		}
		t.Logf("%v: %d objects identical to upstream; logger.NWDAF added to %v", args, len(up.objs), withLogger)
	}
}

// With config.nwdaf.deploy true, the NWDAF objects are added and nothing else changes.
func TestDeployTrueAddsOnlyNWDAF(t *testing.T) {
	for _, tc := range []struct {
		extra []string // values besides config.nwdaf.deploy
		added []string
	}{
		{nil, nwdafObjects},
		{[]string{setFlag, monitorsOn}, append(slices.Clone(nwdafObjects), "ServiceMonitor/nwdaf")},
	} {
		off := renderChart(t, treePatched, namespace, tc.extra...)
		on := renderChart(t, treePatched, namespace, append([]string{setFlag, nwdafOn}, tc.extra...)...)
		var added []string
		for _, key := range on.keys() {
			if _, ok := off.objs[key]; !ok {
				added = append(added, key)
				continue
			}
			o, n := off.objs[key], on.objs[key]
			normalize(o)
			normalize(n)
			if !reflect.DeepEqual(o, n) {
				t.Errorf("%v: %s changes when the NWDAF is deployed", tc.extra, key)
			}
		}
		slices.Sort(tc.added)
		if !slices.Equal(added, tc.added) || len(on.objs) != len(off.objs)+len(added) {
			t.Errorf("%v: added objects %v, want %v", tc.extra, added, tc.added)
		}
	}
}

// memstoreOverlay runs the NWDAF without MongoDB, with all state in memory.
var memstoreOverlay = filepath.Join(repoRoot, "deploy", "helm", "values-nwdaf-lab-memstore.yaml")

// The memory-store overlay changes only the NWDAF ConfigMap: its mongodb block, so no other
// network function's configuration and no other NWDAF object.
func TestLabMemstoreOverlayChangesOnlyNWDAFConfig(t *testing.T) {
	dev := subchartValues(t, filepath.Join(repoRoot, "deploy", "helm", "values-nwdaf-dev.yaml"))
	base := renderChart(t, treePatched, namespace, "-f", dev)
	mem := renderChart(t, treePatched, namespace, "-f", dev, "-f", subchartValues(t, memstoreOverlay))
	if !slices.Equal(base.keys(), mem.keys()) {
		t.Fatalf("objects differ\nwithout: %v\nwith:    %v", base.keys(), mem.keys())
	}
	var changed []string
	for key, b := range base.objs {
		m := mem.objs[key]
		normalize(b)
		normalize(m)
		if !reflect.DeepEqual(b, m) {
			changed = append(changed, key)
		}
	}
	if !slices.Equal(changed, []string{objNWDAFConfigMap}) {
		t.Fatalf("objects changed by the overlay: %v, want only ConfigMap/nwdaf", changed)
	}
	var before, after obj
	for doc, r := range map[*obj]rendering{&before: base, &after: mem} {
		if err := yaml.Unmarshal([]byte(str(r.get(t, objNWDAFConfigMap), "data", "nwdafcfg.yaml")), doc); err != nil {
			t.Fatal(err)
		}
	}
	if want := (obj{"enabled": false}); !reflect.DeepEqual(at(after, keyConfiguration, "mongodb"), want) {
		t.Errorf("mongodb with the overlay: %v, want %v", at(after, keyConfiguration, "mongodb"), want)
	}
	delete(at(before, keyConfiguration).(obj), "mongodb")
	delete(at(after, keyConfiguration).(obj), "mongodb")
	if !reflect.DeepEqual(before, after) {
		t.Errorf("the overlay changed nwdafcfg.yaml beyond mongodb:\nwithout: %v\nwith:    %v", before, after)
	}
}

type expect struct {
	fqdn      string // sbi.registerIPv4, also a certificate name
	image     string
	nrfURI    string
	logLevel  string // logger.NWDAF.debugLevel
	monitor   bool   // ServiceMonitor rendered
	resources bool   // container resources set
	memstore  bool   // mongodb.enabled false (values-nwdaf-lab-memstore.yaml)
}

func TestNWDAFDeployment(t *testing.T) {
	devOverlay := filepath.Join(repoRoot, "deploy", "helm", "values-nwdaf-dev.yaml")
	onrampSnippet := filepath.Join(repoRoot, "deploy", "onramp", "sdcore-5g-values-nwdaf.snippet.yaml")
	defaults := expect{
		fqdn:      "nwdaf.aether-5gc.svc.cluster.local",
		image:     "ghcr.io/omec-project/5gc-nwdaf:0.1.0-dev",
		nrfURI:    "https://nrf:29510",
		logLevel:  "info",
		resources: true,
	}
	with := func(f func(*expect)) expect { e := defaults; f(&e); return e }
	on := []string{setFlag, nwdafOn}

	for _, tc := range []struct {
		name, ns string
		args     func(t *testing.T) []string
		want     expect
	}{
		{"defaults", namespace, func(*testing.T) []string { return on }, defaults},
		{"other namespace and cluster domain", "lab-core", func(*testing.T) []string {
			return append(on, setFlag, "config.certs.clusterDomain=example.internal")
		}, with(func(e *expect) { e.fqdn = "nwdaf.lab-core.svc.example.internal" })},
		{"empty cluster domain", namespace, func(t *testing.T) []string {
			return append(on, "-f", valuesFile(t, obj{"config": obj{"certs": obj{"clusterDomain": ""}}}))
		}, with(func(e *expect) { e.fqdn = "nwdaf.aether-5gc.svc" })},
		{"service monitor", namespace, func(*testing.T) []string {
			return append(on, setFlag, monitorsOn)
		}, with(func(e *expect) { e.monitor = true })},
		{"image override", namespace, func(*testing.T) []string {
			return append(on, setFlag, "config.nwdaf.image=registry.example.org/lab/5gc-nwdaf:test")
		}, with(func(e *expect) { e.image = "registry.example.org/lab/5gc-nwdaf:test" })},
		{"dev overlay", namespace, func(t *testing.T) []string {
			return []string{"-f", subchartValues(t, devOverlay)}
		}, with(func(e *expect) { e.logLevel = "debug" })},
		{"lab memstore overlay", namespace, func(t *testing.T) []string {
			return []string{"-f", subchartValues(t, devOverlay), "-f", subchartValues(t, memstoreOverlay)}
		}, with(func(e *expect) { e.logLevel = "debug"; e.memstore = true })},
		{"OnRamp values", namespace, func(t *testing.T) []string {
			// OnRamp also turns resources off (sdcore-5g-values.yaml). The snippet alone is refused
			// without the NWDAF's own MongoDB (N5, n5_test.go); this case allows the shared one.
			return []string{"-f", subchartValues(t, onrampSnippet), setFlag, "resources.enabled=false", setFlag, allowShared}
		}, with(func(e *expect) { e.resources = false })},
		{"OnRamp IMS values (NRF over http)", namespace, func(t *testing.T) []string {
			ims := nwdafValues(obj{"nrfUri": "http://nrf:29510"})
			return []string{"-f", subchartValues(t, onrampSnippet), "-f", valuesFile(t, ims), setFlag, "resources.enabled=false", setFlag, allowShared}
		}, with(func(e *expect) { e.nrfURI = "http://nrf:29510"; e.resources = false })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := renderChart(t, treePatched, tc.ns, tc.args(t)...)
			checkNWDAF(t, r, tc.ns, tc.want)
		})
	}
}

func checkNWDAF(t *testing.T, r rendering, ns string, want expect) {
	for _, key := range nwdafObjects {
		r.get(t, key)
	}
	if _, ok := r.objs["ServiceMonitor/nwdaf"]; ok != want.monitor {
		t.Errorf("ServiceMonitor/nwdaf rendered: %t, want %t", ok, want.monitor)
	}
	labels := obj{"app": nf, "release": release}

	if v := at(r.get(t, "ServiceAccount/nwdaf"), "automountServiceAccountToken"); v != false {
		t.Errorf("ServiceAccount automountServiceAccountToken = %v, want false", v)
	}

	// Deployment.
	d := r.get(t, "Deployment/nwdaf")
	if s := str(d, "spec", "strategy", "type"); s != "Recreate" {
		t.Errorf("strategy %q, want Recreate", s)
	}
	if n := num(d, "spec", "replicas"); n != 1 {
		t.Errorf("replicas %d, want 1", n)
	}
	if !reflect.DeepEqual(at(d, "spec", "selector", "matchLabels"), labels) ||
		!reflect.DeepEqual(at(d, "spec", "template", "metadata", "labels"), labels) {
		t.Errorf("selector/pod labels %v / %v, want %v",
			at(d, "spec", "selector", "matchLabels"), at(d, "spec", "template", "metadata", "labels"), labels)
	}
	pod := at(d, "spec", "template", "spec")
	if str(pod, "serviceAccountName") != nf {
		t.Errorf("serviceAccountName %q", str(pod, "serviceAccountName"))
	}
	if num(pod, "securityContext", "runAsUser") != 1000 || at(pod, "securityContext", "runAsNonRoot") != true {
		t.Errorf("pod securityContext %v, want non-root UID 1000 (the image user)", at(pod, "securityContext"))
	}
	var inits []string
	for i := 0; at(pod, "initContainers", i) != nil; i++ {
		inits = append(inits, str(pod, "initContainers", i, "name"))
	}
	if !slices.Equal(inits, []string{"wait-nwdaf-module", "nwdaf-certs-init"}) {
		t.Errorf("init containers %v", inits)
	}
	c := find(pod, nf, "containers")
	if c == nil {
		t.Fatal("no container nwdaf")
	}
	if str(c, "image") != want.image {
		t.Errorf("image %q, want %q", str(c, "image"), want.image)
	}
	if cmd := at(c, "command"); !reflect.DeepEqual(cmd, []any{"/opt/nwdaf-run.sh"}) {
		t.Errorf("command %v", cmd)
	}
	if e := find(c, "SSL_CERT_FILE", "env"); str(e, "value") != "/etc/ssl/certs/ca-certificates.crt" {
		t.Errorf("SSL_CERT_FILE %v", e)
	}
	if (at(c, "resources") != nil) != want.resources {
		t.Errorf("resources %v, want set: %t", at(c, "resources"), want.resources)
	}

	// Service.
	svc := r.get(t, "Service/nwdaf")
	if !reflect.DeepEqual(at(svc, "spec", "selector"), labels) {
		t.Errorf("Service selector %v, want %v", at(svc, "spec", "selector"), labels)
	}
	sbiPort := num(find(svc, "sbi", "spec", "ports"), "port")
	metricsPort := num(find(svc, "prometheus-exporter", "spec", "ports"), "port")
	if sbiPort != 29520 || metricsPort != 9089 {
		t.Errorf("Service ports sbi=%d prometheus-exporter=%d, want 29520 and 9089", sbiPort, metricsPort)
	}

	// Probes: startup TCP on the SBI port, liveness /healthz and readiness /readyz on the
	// metrics port.
	if p := num(c, "startupProbe", "tcpSocket", "port"); p != sbiPort {
		t.Errorf("startupProbe port %d, want %d", p, sbiPort)
	}
	for probe, path := range map[string]string{"livenessProbe": "/healthz", "readinessProbe": "/readyz"} {
		if str(c, probe, "httpGet", "path") != path || num(c, probe, "httpGet", "port") != metricsPort {
			t.Errorf("%s %v, want GET %s on %d", probe, at(c, probe), path, metricsPort)
		}
		if num(c, probe, "periodSeconds") == 0 {
			t.Errorf("%s has no periodSeconds from .Values.probes", probe)
		}
	}

	// Volumes: configuration at /opt, certificates at /var/run/certs and the CA bundle
	// in the system trust store location.
	mounts := map[string]string{}
	for i := 0; at(c, "volumeMounts", i) != nil; i++ {
		m := at(c, "volumeMounts", i)
		mounts[str(m, "mountPath")] = str(m, "name") + ":" + str(m, "subPath")
	}
	for path, src := range map[string]string{
		"/opt":                               "nf-config:",
		"/var/run/certs":                     "certs:",
		"/etc/ssl/certs/ca-certificates.crt": "certs:ca-bundle.crt",
	} {
		if mounts[path] != src {
			t.Errorf("mount %s = %q, want %q", path, mounts[path], src)
		}
	}
	if v := find(pod, "nf-config", "volumes"); str(v, "configMap", "name") != nf || num(v, "configMap", "defaultMode") != 0o755 {
		t.Errorf("nf-config volume %v", v)
	}
	certsSrc := find(pod, "certs-src", "volumes")
	leafSecret := str(certsSrc, "projected", "sources", 0, "secret", "name")
	caSecret := str(certsSrc, "projected", "sources", 1, "secret", "name")
	if leafSecret != "nwdaf-certs" || caSecret == "" {
		t.Fatalf("certs-src projects %q and %q", leafSecret, caSecret)
	}

	// ConfigMap: run script and nwdafcfg.yaml.
	cm := r.get(t, objNWDAFConfigMap)
	checkRunScript(t, str(cm, "data", "nwdaf-run.sh"))
	cfg := loadRenderedConfig(t, r, str(cm, "data", "nwdafcfg.yaml"))
	conf := cfg.Configuration
	if conf.ResolvedRegisterAddr != want.fqdn || conf.Sbi.RegisterIPv4 != want.fqdn {
		t.Errorf("registerIPv4 %q (resolved %q), want %q", conf.Sbi.RegisterIPv4, conf.ResolvedRegisterAddr, want.fqdn)
	}
	if conf.Sbi.Scheme != "https" || conf.Sbi.Port != sbiPort || conf.MetricsPort != metricsPort {
		t.Errorf("sbi %s port %d, metricsPort %d; want https, %d, %d",
			conf.Sbi.Scheme, conf.Sbi.Port, conf.MetricsPort, sbiPort, metricsPort)
	}
	if conf.ResolvedBindingAddr != "0.0.0.0" {
		t.Errorf("binding address %q", conf.ResolvedBindingAddr)
	}
	if conf.Mongodb.Name != nf || conf.Mongodb.Url != "mongodb://mongodb-headless:27017/?replicaSet=rs0" {
		t.Errorf("mongodb %+v, want database nwdaf at the chart's config.mongodb.url", *conf.Mongodb)
	}
	if enabled := factory.BoolValue(conf.Mongodb.Enabled); enabled == want.memstore {
		t.Errorf("mongodb.enabled %t, want %t", enabled, !want.memstore)
	}
	if conf.NrfUri != want.nrfURI {
		t.Errorf("nrfUri %q, want %q", conf.NrfUri, want.nrfURI)
	}
	if !factory.BoolValue(conf.Readiness.RequireNrfRegistration) {
		t.Errorf("readiness.requireNrfRegistration is off")
	}
	// The chart sets nrf.statusSubscriptions: false itself, so the SD-Core deployment
	// follows producers by discovery only whatever the binary's default.
	var raw obj
	if err := yaml.Unmarshal([]byte(str(cm, "data", "nwdafcfg.yaml")), &raw); err != nil {
		t.Fatal(err)
	}
	if v, ok := at(raw, keyConfiguration, "nrf", "statusSubscriptions").(bool); !ok || v {
		t.Errorf("rendered configuration.nrf.statusSubscriptions is %v, want an explicit false",
			at(raw, keyConfiguration, "nrf", "statusSubscriptions"))
	}
	if factory.BoolValue(conf.Nrf.StatusSubscriptions) {
		t.Errorf("nrf.statusSubscriptions is on in the rendered configuration")
	}
	if cfg.Logger == nil || cfg.Logger.NWDAF == nil || cfg.Logger.NWDAF.DebugLevel != want.logLevel {
		t.Errorf("logger.NWDAF %+v, want debugLevel %s", cfg.Logger, want.logLevel)
	}

	// Shutdown: deregistration and the SBI drain share shutdownGracePeriod,
	// then the metrics listener stops; all of it must end before the kubelet kills the pod.
	grace := defaultTerminationGrace
	if s := num(pod, "terminationGracePeriodSeconds"); s != 0 {
		grace = time.Duration(s) * time.Second
	}
	if need := conf.ShutdownGracePeriod + metricsShutdownTimeout; need >= grace {
		t.Errorf("shutdown needs up to %s, terminationGracePeriod is %s", need, grace)
	}

	// TLS: the leaf certificate matches its key, covers the advertised name and the
	// Service short name, and chains to the shared CA the pod trusts.
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(secretData(t, r, caSecret, "ca.crt")) {
		t.Fatalf("Secret %s ca.crt is not a PEM certificate", caSecret)
	}
	pair, err := tls.X509KeyPair(secretData(t, r, "nwdaf-certs", "tls.crt"), secretData(t, r, "nwdaf-certs", "tls.key"))
	if err != nil {
		t.Fatalf("nwdaf-certs: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{conf.ResolvedRegisterAddr, nf, nf + "." + ns + ".svc"} {
		if _, err := leaf.Verify(x509.VerifyOptions{
			DNSName: name, Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}); err != nil {
			t.Errorf("nwdaf certificate for %q: %v (SANs %v)", name, err, leaf.DNSNames)
		}
	}
	// The NWDAF reaches the NRF at nrfUri; over https the NRF's certificate must cover
	// that host and chain to the same CA.
	if u, err := url.Parse(conf.NrfUri); err == nil && u.Scheme == "https" {
		nrf, err := x509.ParseCertificate(mustPair(t, r, "nrf-certs").Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := nrf.Verify(x509.VerifyOptions{DNSName: u.Hostname(), Roots: pool}); err != nil {
			t.Errorf("NRF certificate for %q: %v", u.Hostname(), err)
		}
	}

	if want.monitor {
		m := r.get(t, "ServiceMonitor/nwdaf")
		if str(m, "spec", "endpoints", 0, "port") != "prometheus-exporter" || str(m, "spec", "endpoints", 0, "path") != "/metrics" {
			t.Errorf("ServiceMonitor endpoints %v", at(m, "spec", "endpoints"))
		}
		if !reflect.DeepEqual(at(m, "spec", "selector", "matchLabels"), labels) {
			t.Errorf("ServiceMonitor selector %v", at(m, "spec", "selector"))
		}
	}
}

func mustPair(t *testing.T, r rendering, secret string) tls.Certificate {
	t.Helper()
	pair, err := tls.X509KeyPair(secretData(t, r, secret, "tls.crt"), secretData(t, r, secret, "tls.key"))
	if err != nil {
		t.Fatalf("%s: %v", secret, err)
	}
	return pair
}

func checkRunScript(t *testing.T, script string) {
	t.Helper()
	for _, line := range []string{
		"FILENAME=nwdafcfg.yaml",
		"cp /opt/$FILENAME $CFGPATH/$FILENAME",
		// exec: the NWDAF must be PID 1 of the container to receive SIGTERM.
		"exec env GOTRACEBACK=crash nwdaf -cfg $CFGPATH/$FILENAME",
	} {
		if !strings.Contains(script, "\n"+line+"\n") {
			t.Errorf("run script lacks %q:\n%s", line, script)
		}
	}
	cmd := exec.CommandContext(t.Context(), "sh", "-n")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("run script: sh -n: %v\n%s", err, out)
	}
}

// loadRenderedConfig runs the rendered nwdafcfg.yaml through the NWDAF's own loader. The
// TLS paths point into the pod (/var/run/certs), so the certificate and key from the
// rendered Secret are written to a temporary directory and the two paths replaced;
// nothing else in the file is changed.
func loadRenderedConfig(t *testing.T, r rendering, content string) *factory.Config {
	t.Helper()
	var doc obj
	if err := yaml.Unmarshal([]byte(content), &doc); err != nil {
		t.Fatalf("nwdafcfg.yaml: %v", err)
	}
	tlsCfg, _ := at(doc, keyConfiguration, keySbi, "tls").(obj)
	if tlsCfg["pem"] != "/var/run/certs/tls.crt" || tlsCfg["key"] != "/var/run/certs/tls.key" {
		t.Fatalf("sbi.tls %v, want the chart's /var/run/certs/tls.{crt,key}", tlsCfg)
	}
	dir := t.TempDir()
	for field, key := range map[string]string{"pem": "tls.crt", "key": "tls.key"} {
		path := filepath.Join(dir, key)
		if err := os.WriteFile(path, secretData(t, r, "nwdaf-certs", key), 0o600); err != nil {
			t.Fatal(err)
		}
		tlsCfg[field] = path
	}
	// The MongoDB URL file is mounted from a Secret in the pod; a file with a test URL stands in.
	if m, ok := at(doc, keyConfiguration, "mongodb").(obj); ok {
		if file, ok := m["urlFile"].(string); ok {
			if file != mongoURLFile {
				t.Fatalf("mongodb.urlFile %q, want the mount %s", file, mongoURLFile)
			}
			path := filepath.Join(dir, "mongodb-url")
			if err := os.WriteFile(path, []byte(testMongoURL), 0o600); err != nil {
				t.Fatal(err)
			}
			m["urlFile"] = path
		}
	}
	b, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NF_ID", "")
	cfg, err := factory.Parse(b, "rendered nwdafcfg.yaml")
	if err != nil {
		t.Fatalf("NWDAF configuration loader rejects the rendered file: %v\n%s", err, content)
	}
	return cfg
}

// The chart refuses ports in nwdafcfg.yaml that differ from the ones its Service and
// probes use.
func TestRenderRejectsPortMismatch(t *testing.T) {
	for _, tc := range []struct {
		configuration obj
		msg           string
	}{
		{obj{keySbi: obj{"port": 1234}}, "configuration.sbi.port differs from config.nwdaf.sbi.port"},
		{obj{"metricsPort": 9999}, "configuration.metricsPort differs from config.nwdaf.prometheus.port"},
	} {
		_, err := renderErr(t, treePatched, namespace, "-f", valuesFile(t, nwdafValues(tc.configuration)))
		if err == nil || !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("%v: err = %v, want %q", tc.configuration, err, tc.msg)
		}
	}
	// Equal values are accepted.
	values := nwdafValues(obj{keySbi: obj{"port": 29520}, "metricsPort": 9089})
	if _, err := renderErr(t, treePatched, namespace, "-f", valuesFile(t, values)); err != nil {
		t.Error(err)
	}
}

// TestRenderRejectsUrlSecretWithoutFile: a URL Secret that the NWDAF would not read, because
// mongodb.urlFile is not set, is refused at render time; otherwise the NWDAF would silently
// store its data at mongodb.url, by default the shared rs0.
func TestRenderRejectsUrlSecretWithoutFile(t *testing.T) {
	const urlSecret, keyURL = "nwdaf-mongodb-url", "url"
	for _, mongodb := range []any{nil, obj{keyURL: testMongoURL}} {
		values := nwdafValues(obj{})
		nwdaf := at(values, "config", nf).(obj)
		nwdaf["mongodbUrlSecret"] = urlSecret
		if mongodb != nil {
			at(nwdaf, "cfgFiles", "nwdafcfg.yaml", keyConfiguration).(obj)["mongodb"] = mongodb
		}
		_, err := renderErr(t, treePatched, namespace, "-f", valuesFile(t, values))
		if err == nil || !strings.Contains(err.Error(), "mongodbUrlSecret is set but nwdafcfg.yaml configuration.mongodb.urlFile is not") {
			t.Errorf("mongodb %v: err = %v, want the urlFile error", mongodb, err)
		}
	}
	// With urlFile, as in values-nwdaf-lab-dedicated-mongodb.yaml, it renders.
	values := nwdafValues(obj{"mongodb": obj{"urlFile": "/etc/nwdaf/mongodb/url"}})
	at(values, "config", nf).(obj)["mongodbUrlSecret"] = urlSecret
	if _, err := renderErr(t, treePatched, namespace, "-f", valuesFile(t, values)); err != nil {
		t.Error(err)
	}
}

// The loader check is not vacuous: a bare Service name in registerIPv4 renders, but the
// NWDAF refuses it (TS 29.571 Fqdn), so the chart must keep setting the full name.
func TestLoaderRejectsBareServiceName(t *testing.T) {
	values := nwdafValues(obj{keySbi: obj{"registerIPv4": nf}})
	r := renderChart(t, treePatched, namespace, "-f", valuesFile(t, values))
	content := str(r.get(t, objNWDAFConfigMap), "data", "nwdafcfg.yaml")
	if !strings.Contains(content, "registerIPv4: nwdaf\n") {
		t.Fatalf("override not rendered:\n%s", content)
	}
	var doc obj
	if err := yaml.Unmarshal([]byte(content), &doc); err != nil {
		t.Fatal(err)
	}
	at(doc, keyConfiguration, keySbi).(obj)["scheme"] = "http" // isolate the address check from the TLS files
	b, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NF_ID", "")
	if _, err := factory.Parse(b, "rendered"); err == nil || !strings.Contains(err.Error(), "fully qualified domain name") {
		t.Errorf("loader accepted registerIPv4 \"nwdaf\": %v", err)
	}
}

// Every rendered manifest is valid for the Kubernetes version OnRamp installs.
func TestKubeconform(t *testing.T) {
	cache := filepath.Join(workDir, "kubeconform-cache")
	if err := os.MkdirAll(cache, 0o755); err != nil {
		t.Fatal(err)
	}
	inputs := map[string][]byte{
		"nwdaf off":                    renderChart(t, treePatched, namespace).raw,
		"nwdaf on":                     renderChart(t, treePatched, namespace, setFlag, nwdafOn).raw,
		"nwdaf on, service monitors":   renderChart(t, treePatched, namespace, setFlag, nwdafOn, setFlag, monitorsOn).raw,
		"OnRamp ServiceMonitor (file)": mustRead(t, filepath.Join(repoRoot, "deploy", "onramp", "nwdaf-monitor.yaml")),
	}
	for _, name := range slices.Sorted(maps.Keys(inputs)) {
		cmd := exec.CommandContext(t.Context(), "kubeconform", "-strict", "-summary",
			"-kubernetes-version", upstream["KUBE_VERSION"],
			"-schema-location", upstream["KUBE_SCHEMA_LOCATION"],
			"-schema-location", upstream["CRD_SCHEMA_LOCATION"],
			"-cache", cache, "-")
		cmd.Stdin = bytes.NewReader(inputs[name])
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Errorf("%s: kubeconform: %v\n%s", name, err, out)
			continue
		}
		t.Logf("%s: %s", name, strings.TrimSpace(string(out)))
	}
}

// The OnRamp ServiceMonitor kept in deploy/onramp is the one the OnRamp patch adds, and it
// selects the chart's NWDAF Service and metrics port.
func TestOnRampFiles(t *testing.T) {
	monitorDir := filepath.Join(workDir, "onramp", "deps", "amp", "roles", "monitor-load", "templates", "5g-monitoring")
	file := mustRead(t, filepath.Join(repoRoot, "deploy", "onramp", "nwdaf-monitor.yaml"))
	if patched := mustRead(t, filepath.Join(monitorDir, "nwdaf-monitor.yaml")); !bytes.Equal(file, patched) {
		t.Errorf("deploy/onramp/nwdaf-monitor.yaml differs from the file the OnRamp patch adds")
	}
	if k := mustRead(t, filepath.Join(monitorDir, "kustomization.yaml")); !bytes.Contains(k, []byte("\n  - ./nwdaf-monitor.yaml\n")) {
		t.Errorf("kustomization.yaml does not list nwdaf-monitor.yaml")
	}
	var m obj
	if err := yaml.Unmarshal(file, &m); err != nil {
		t.Fatal(err)
	}
	svc := renderChart(t, treePatched, namespace, setFlag, nwdafOn).get(t, "Service/nwdaf")
	if str(m, "spec", "selector", "matchLabels", "app") != str(svc, "metadata", "labels", "app") ||
		find(svc, str(m, "spec", "endpoints", 0, "port"), "spec", "ports") == nil ||
		str(m, "spec", "namespaceSelector", "matchNames", 0) != namespace {
		t.Errorf("OnRamp ServiceMonitor %v does not select Service/nwdaf in %s", m["spec"], namespace)
	}
	for _, f := range []string{"sdcore-5g-values.yaml", "sdcore-5g-values-ims.yaml"} {
		v := mustRead(t, filepath.Join(workDir, "onramp", "deps", "5gc", "roles", "core", "templates", f))
		if !bytes.Contains(v, []byte("\n    nwdaf:\n      deploy: {{ core.get('nwdaf', {}).get('deploy', false) | bool | lower }}\n")) {
			t.Errorf("%s: NWDAF block missing", f)
		}
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// normalize masks what differs between two renders of the same chart: the chart creates a
// new CA and new leaf certificates on every offline render (lookup finds no Secret), and
// annotates Secrets and pods with their checksums.
func normalize(o obj) {
	if o["kind"] == "Secret" {
		if data, ok := o["data"].(obj); ok {
			for k := range data {
				data[k] = "<generated>"
			}
		}
	}
	for _, path := range [][]any{{"metadata", "annotations"}, {"spec", "template", "metadata", "annotations"}} {
		if ann, ok := at(o, path...).(obj); ok {
			for k := range ann {
				if strings.HasPrefix(k, "sdcore.omec-project.org/") || strings.HasPrefix(k, "checksum/") {
					ann[k] = "<generated>"
				}
			}
		}
	}
}

// dropAddedNWDAFLogger prepares NF configuration files for a structural comparison: both
// are replaced by their decoded form, and where the patched file has a logger.NWDAF entry
// that the upstream one lacks, the entry must be {debugLevel: info} and is removed.
// Reports whether such an entry was found.
func dropAddedNWDAFLogger(t *testing.T, key string, up, pa obj) bool {
	t.Helper()
	if up["kind"] != "ConfigMap" {
		return false
	}
	ud, _ := up["data"].(obj)
	pd, _ := pa["data"].(obj)
	found := false
	for file, uv := range ud {
		if !strings.HasSuffix(file, ".yaml") {
			continue
		}
		var u, p obj
		if yaml.Unmarshal([]byte(uv.(string)), &u) != nil || yaml.Unmarshal([]byte(pd[file].(string)), &p) != nil {
			continue
		}
		ul, _ := u["logger"].(obj)
		pl, _ := p["logger"].(obj)
		if ul != nil && ul["NWDAF"] == nil && pl != nil && pl["NWDAF"] != nil {
			if !reflect.DeepEqual(pl["NWDAF"], obj{"debugLevel": "info"}) {
				t.Errorf("%s %s: logger.NWDAF = %v, want {debugLevel: info}", key, file, pl["NWDAF"])
			}
			delete(pl, "NWDAF")
			found = true
		}
		ud[file], pd[file] = u, p
	}
	return found
}

// objNWDAFConfigMap is the NWDAF ConfigMap's key in a rendering.
const objNWDAFConfigMap = "ConfigMap/nwdaf"

// dedicatedMongoOverlay points the NWDAF at a dedicated, authenticated MongoDB.
var dedicatedMongoOverlay = filepath.Join(repoRoot, "deploy", "helm", "values-nwdaf-lab-dedicated-mongodb.yaml")

const (
	mongoURLFile = "/etc/nwdaf/mongodb/url"
	testMongoURL = "mongodb://nwdaf:test-password@nwdaf-mongodb-headless.nwdaf-store:27017/nwdaf?authSource=nwdaf&replicaSet=rsnwdaf"
)

// The dedicated-MongoDB overlay changes the NWDAF Deployment (the Secret, mounted read-only) and
// its ConfigMap (mongodb.urlFile), nothing else; the ConfigMap holds no URL and no credentials.
func TestLabDedicatedMongoOverlay(t *testing.T) {
	dev := subchartValues(t, filepath.Join(repoRoot, "deploy", "helm", "values-nwdaf-dev.yaml"))
	base := renderChart(t, treePatched, namespace, "-f", dev)
	ded := renderChart(t, treePatched, namespace, "-f", dev, "-f", subchartValues(t, dedicatedMongoOverlay))
	// Before the comparison below, which normalises the renderings in place (certificates).
	cm := ded.get(t, objNWDAFConfigMap)
	text := str(cm, "data", "nwdafcfg.yaml")
	if strings.Contains(text, "mongodb://") || strings.Contains(text, "password") {
		t.Errorf("the ConfigMap carries a MongoDB URL or credentials:\n%s", text)
	}
	conf := loadRenderedConfig(t, ded, text).Configuration
	if conf.Mongodb.Name != nf || conf.Mongodb.Url != testMongoURL || !factory.BoolValue(conf.Mongodb.Enabled) {
		t.Errorf("mongodb %+v, want database nwdaf at the URL of the file", *conf.Mongodb)
	}
	if !slices.Equal(base.keys(), ded.keys()) {
		t.Fatalf("objects differ\nwithout: %v\nwith:    %v", base.keys(), ded.keys())
	}
	var changed []string
	for key, b := range base.objs {
		d := ded.objs[key]
		normalize(b)
		normalize(d)
		if !reflect.DeepEqual(b, d) {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	if !slices.Equal(changed, []string{objNWDAFConfigMap, "Deployment/nwdaf"}) {
		t.Fatalf("objects changed by the overlay: %v", changed)
	}

	pod := at(ded.get(t, "Deployment/nwdaf"), "spec", "template", "spec")
	volume := find(pod, "mongodb-url", "volumes")
	if str(volume, "secret", "secretName") != "nwdaf-mongodb-url" || num(volume, "secret", "defaultMode") != 0o400 ||
		str(volume, "secret", "items", 0, "key") != "url" || str(volume, "secret", "items", 0, "path") != "url" {
		t.Errorf("mongodb-url volume %v", volume)
	}
	mount := find(pod, "mongodb-url", "containers", 0, "volumeMounts")
	if str(mount, "mountPath") != "/etc/nwdaf/mongodb" || at(mount, "readOnly") != true {
		t.Errorf("mongodb-url mount %v", mount)
	}
	if find(at(base.get(t, "Deployment/nwdaf"), "spec", "template", "spec"), "mongodb-url", "volumes") != nil {
		t.Error("the Secret volume is rendered without the overlay")
	}

	// The Secret file is root-owned 0400, and the NWDAF runs as UID/GID 1000: it reads the file
	// only with fsGroup 1000. Chart main defaults podSecurityContext.fsGroup to 1000 already, so
	// the overlay is also rendered without that default, as in sd-core 5.0.0, where only the
	// overlay sets it.
	if num(pod, "securityContext", "fsGroup") != 1000 {
		t.Errorf("pod securityContext %v, want fsGroup 1000", at(pod, "securityContext"))
	}
	noDefault := valuesFile(t, obj{"podSecurityContext": obj{"fsGroup": nil}})
	nwdafPod := func(r rendering) any { return at(r.get(t, "Deployment/nwdaf"), "spec", "template", "spec") }
	if v := at(nwdafPod(renderChart(t, treePatched, namespace, "-f", dev, "-f", noDefault)), "securityContext", "fsGroup"); v != nil {
		t.Errorf("without the chart default and the overlay, fsGroup is %v", v)
	}
	ded500 := renderChart(t, treePatched, namespace, "-f", dev, "-f", noDefault, "-f", subchartValues(t, dedicatedMongoOverlay))
	if num(nwdafPod(ded500), "securityContext", "fsGroup") != 1000 {
		t.Errorf("without the chart default, the overlay gives securityContext %v, want fsGroup 1000",
			at(nwdafPod(ded500), "securityContext"))
	}
}
