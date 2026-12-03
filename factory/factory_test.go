// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// minimal is the smallest valid configuration: everything else comes from defaults.
const minimal = `
info:
  version: 1.0.0
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: https://nrf:29510
  sbi:
    scheme: http
    registerIPv4: nwdaf.aether-5gc.svc.cluster.local
`

// cfgSection is where the validation cases insert extra keys; schemeHTTP is the SBI
// scheme line of the base configuration.
const (
	errListedTwice = "listed twice"
	cfgSection     = "configuration:\n"
	schemeHTTP     = "scheme: http\n"
)

func parse(t *testing.T, content string) (*Config, error) {
	t.Helper()
	t.Setenv(envNfID, "")
	return Parse([]byte(content), "test.yaml")
}

func mustParse(t *testing.T, content string) *Config {
	t.Helper()
	cfg, err := parse(t, content)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return cfg
}

func TestDefaults(t *testing.T) {
	c := mustParse(t, minimal).Configuration

	checks := []struct {
		name      string
		got, want any
	}{
		{"nwdafName", c.NwdafName, "NWDAF"},
		{"sbi.port", c.Sbi.Port, 29520},
		{"sbi.bindingIPv4", c.ResolvedBindingAddr, "0.0.0.0"},
		{"register address", c.ResolvedRegisterAddr, "nwdaf.aether-5gc.svc.cluster.local"},
		{"metricsPort", c.MetricsPort, 9089},
		{"mongodb.name", c.Mongodb.Name, "nwdaf"},
		{"mongodb.url", c.Mongodb.Url, "mongodb://mongodb-headless:27017/?replicaSet=rs0"},
		{"mongodb.enabled", BoolValue(c.Mongodb.Enabled), true},
		{"mongodb.operationTimeout", c.Mongodb.OperationTimeout, 10 * time.Second},
		{"mongodb.requestTimeout", c.Mongodb.RequestTimeout, 5 * time.Second},
		{"mongodb.serverSelectionTimeout", c.Mongodb.ServerSelectionTimeout, 5 * time.Second},
		{"mongoLossTolerance", c.Readiness.MongoLossTolerance, time.Minute},
		{"liveness.watchdogTimeout", c.Liveness.WatchdogTimeout, 5 * time.Minute},
		{"serviceNameList", strings.Join(c.ServiceNameList, ","), "nnwdaf-eventssubscription,nnwdaf-analyticsinfo"},
		{"servingNfTypeList", strings.Join(c.NwdafInfo.ServingNfTypeList, ","), "AMF,SMF"},
		{"statusSubscriptionNfTypes", strings.Join(c.Nrf.StatusSubscriptionNfTypes, ","), "AMF,SMF"},
		{"patchNwdafInfoAfterRegister", BoolValue(c.Nrf.PatchNwdafInfoAfterRegister), true},
		{"statusSubscriptions", BoolValue(c.Nrf.StatusSubscriptions), false},
		{"reconcileInterval", c.Nrf.ReconcileInterval, time.Minute},
		{"registrationRetry", c.Nrf.RegistrationRetry, 10 * time.Second},
		{"client timeout", c.SbiClient.Timeout, 10 * time.Second},
		{"h2c", BoolValue(c.SbiClient.H2c), true},
		{"startDelay", c.DataCollection.StartDelay, 5 * time.Second},
		{"retry.max", c.DataCollection.Retry.Max, 10 * time.Minute},
		{"renewBeforeFraction", c.DataCollection.RenewBeforeFraction, 0.1},
		{"amf trigger", c.DataCollection.Amf.Trigger, "CONTINUOUS"},
		{"amf events", len(c.DataCollection.Amf.Events), 2},
		// D-ALL-7 P1: UE_IP_CH (UE addresses) and UPF_INFO feed no approved aggregate.
		{"smf events", strings.Join(c.DataCollection.Smf.Events, ","), "PDU_SES_EST,PDU_SES_REL"},
		{"unsubscribeOnShutdown", BoolValue(c.DataCollection.UnsubscribeOnShutdown), true},
		{"requireNrfRegistration", BoolValue(c.Readiness.RequireNrfRegistration), true},
		{"nrfLossTolerance", c.Readiness.NrfLossTolerance, 3},
		{"maxRequestBodyBytes", c.Sbi.MaxRequestBodyBytes, int64(1 << 20)},
		{"shutdownGracePeriod", c.ShutdownGracePeriod, 10 * time.Second},
	}
	for _, ck := range checks {
		if ck.got != ck.want {
			t.Errorf("%s: got %v, want %v", ck.name, ck.got, ck.want)
		}
	}
}

func TestSampleConfigIsValid(t *testing.T) {
	t.Setenv(envNfID, "")
	cfg, err := Load(filepath.Join("..", "config", "nwdafcfg.yaml"))
	if err != nil {
		t.Fatalf("config/nwdafcfg.yaml: %v", err)
	}
	if BoolValue(cfg.Configuration.Nrf.StatusSubscriptions) {
		t.Error("the sample enables nrf.statusSubscriptions")
	}
}

// TestStatusSubscriptionsSwitch: nrf.statusSubscriptions is off
// unless set, an explicit value is kept, it does not change the followed NF types, and
// the effective configuration log states it.
func TestStatusSubscriptionsSwitch(t *testing.T) {
	for _, tc := range []struct {
		name, nrf string
		want      bool
	}{
		{"absent", "", false},
		{"nrf without the key", "  nrf: {reconcileInterval: 30s}\n", false},
		{"explicit false", "  nrf: {statusSubscriptions: false}\n", false},
		{"explicit true", "  nrf: {statusSubscriptions: true}\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := mustParse(t, strings.Replace(minimal, cfgSection, cfgSection+tc.nrf, 1))
			c := cfg.Configuration
			if got := BoolValue(c.Nrf.StatusSubscriptions); got != tc.want {
				t.Errorf("statusSubscriptions %t, want %t", got, tc.want)
			}
			if !slices.Equal(c.Nrf.StatusSubscriptionNfTypes, defaultCollectedTypes) {
				t.Errorf("statusSubscriptionNfTypes %v, want %v", c.Nrf.StatusSubscriptionNfTypes, defaultCollectedTypes)
			}

			core, logs := observer.New(zap.InfoLevel)
			saved := logger.CfgLog
			logger.CfgLog = zap.New(core).Sugar()
			t.Cleanup(func() { logger.CfgLog = saved })
			LogEffective(cfg)
			nrfLines := logs.FilterMessage("NRF configuration").FilterField(zap.String("nrf", "https://nrf:29510"))
			if n := nrfLines.FilterField(zap.Bool("status_subscriptions", tc.want)).Len(); n != 1 {
				t.Errorf("%d NRF log lines with status_subscriptions=%t, want 1: %v", n, tc.want, logs.All())
			}
		})
	}
}

func TestNfInstanceIdResolution(t *testing.T) {
	stable := uuid.NewSHA1(uuid.NameSpaceOID, []byte("NWDAF")).String()
	if got := mustParse(t, minimal).Configuration.ResolvedNfInstanceId; got != stable {
		t.Errorf("derived id: got %s, want %s (stable across restarts)", got, stable)
	}

	fromCfg := "11111111-2222-4333-8444-555555555555"
	withID := strings.Replace(minimal, cfgSection, "configuration:\n  nfInstanceId: "+fromCfg+"\n", 1)
	if got := mustParse(t, withID).Configuration.ResolvedNfInstanceId; got != fromCfg {
		t.Errorf("config id: got %s, want %s", got, fromCfg)
	}

	fromEnv := "99999999-8888-4777-8666-555555555555"
	t.Setenv(envNfID, fromEnv)
	cfg, err := Parse([]byte(withID), "test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Configuration.ResolvedNfInstanceId; got != fromEnv {
		t.Errorf("env id must win: got %s, want %s", got, fromEnv)
	}

	t.Setenv(envNfID, "not-a-uuid")
	if _, err := Parse([]byte(minimal), "test.yaml"); err == nil || !strings.Contains(err.Error(), envNfID) {
		t.Errorf("invalid %s must be rejected, got %v", envNfID, err)
	}
}

func TestRegisterAddressFromEnvironment(t *testing.T) {
	content := strings.Replace(minimal, "registerIPv4: nwdaf.aether-5gc.svc.cluster.local", "registerIPv4: POD_IP", 1)
	t.Setenv("POD_IP", "10.42.0.17")
	cfg, err := Parse([]byte(content), "test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Configuration.ResolvedRegisterAddr; got != "10.42.0.17" {
		t.Errorf("got %s, want the POD_IP value", got)
	}
}

func TestHTTPSRequiresExistingTLSFiles(t *testing.T) {
	dir := t.TempDir()
	pem, key := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	for _, f := range []string{pem, key} {
		if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ok := strings.Replace(minimal, schemeHTTP, "scheme: https\n    tls: {pem: "+pem+", key: "+key+"}\n", 1)
	mustParse(t, ok)

	missing := strings.Replace(ok, key, filepath.Join(dir, "absent.key"), 1)
	if _, err := parse(t, missing); err == nil || !strings.Contains(err.Error(), "absent.key") {
		t.Errorf("missing key file must be reported, got %v", err)
	}
}

// TestValidationErrors checks that each rule produces a readable error.
func TestValidationErrors(t *testing.T) {
	cases := []struct {
		name, old, new, wantErr string
	}{
		{"version", "version: 1.0.0", "version: 2.0.0", `info.version is "2.0.0"`},
		{"bare service name", "registerIPv4: nwdaf.aether-5gc.svc.cluster.local", "registerIPv4: nwdaf", "requires a dotted FQDN"},
		{"invalid fqdn", "registerIPv4: nwdaf.aether-5gc.svc.cluster.local", "registerIPv4: nw_daf.local", "nor a valid fully qualified"},
		{"body limit", schemeHTTP, "scheme: http\n    maxRequestBodyBytes: -1\n", "maxRequestBodyBytes"},
		{"grace period", cfgSection, "configuration:\n  shutdownGracePeriod: -1s\n", "shutdownGracePeriod"},
		{"watchdog timeout", cfgSection, "configuration:\n  liveness: {watchdogTimeout: -1s}\n", "liveness.watchdogTimeout"},
		{"short MCC", `mcc: "001"`, `mcc: "1"`, ".mcc"},
		{"short MNC", `mnc: "01"`, `mnc: "1"`, ".mnc"},
		{"no plmn", `  plmnList: [{mcc: "001", mnc: "01"}]` + "\n", "", "plmnList must contain"},
		{"nrf scheme", "nrfUri: https://nrf:29510", "nrfUri: ftp://nrf", "nrfUri"},
		{"nrf missing", "  nrfUri: https://nrf:29510\n", "", "nrfUri is required"},
		{"sbi scheme", schemeHTTP, "scheme: h2\n", "sbi.scheme"},
		{"https without tls", schemeHTTP, "scheme: https\n", "sbi.tls.pem and sbi.tls.key are required"},
		{"binding", "    registerIPv4:", "    bindingIPv4: localhost\n    registerIPv4:", "sbi.bindingIPv4"},
		{"service", cfgSection, "configuration:\n  serviceNameList: [nnwdaf-datamanagement]\n", "not served by this NWDAF"},
		{"duplicate service", cfgSection, "configuration:\n  serviceNameList: [nnwdaf-analyticsinfo, nnwdaf-analyticsinfo]\n", errListedTwice},
		{"nf type", cfgSection, "configuration:\n  nwdafInfo: {servingNfTypeList: [AMF, XYZ]}\n", "not a TS 29.510 NF type"},
		{"status subscriptions not a bool", cfgSection, "configuration:\n  nrf: {statusSubscriptions: maybe}\n", "`maybe` into bool"},
		{"status subscriptions misspelt", cfgSection, "configuration:\n  nrf: {statusSubscription: true}\n", "statusSubscription"},
		{"status subscription type", cfgSection, "configuration:\n  nrf: {statusSubscriptionNfTypes: [AMF, UDM]}\n", "\"UDM\" must be AMF or SMF"},
		{"amf event", cfgSection, "configuration:\n  dataCollection: {amf: {events: [{type: REGISTRATION}]}}\n", "not a TS 29.518 AmfEventType"},
		{"amf trigger", cfgSection, "configuration:\n  dataCollection: {amf: {trigger: SOMETIMES}}\n", "AmfEventTrigger"},
		{"smf event", cfgSection, "configuration:\n  dataCollection: {smf: {events: [PDU_SESSION_EST]}}\n", "not a TS 29.508 SmfEvent"},
		{"retry order", cfgSection, "configuration:\n  dataCollection: {retry: {initial: 20m, max: 1m}}\n", "must not exceed retry.max"},
		{"renew fraction", cfgSection, "configuration:\n  dataCollection: {renewBeforeFraction: 1.5}\n", "renewBeforeFraction"},
		{"static producer", cfgSection, "configuration:\n  dataCollection: {staticProducers: [{nfType: PCF, nfInstanceId: x, apiRoot: amf}]}\n", "must be AMF or SMF"},
		{"port clash", cfgSection, "configuration:\n  metricsPort: 29520\n", "both use port 29520"},
		{"port range", cfgSection, "configuration:\n  metricsPort: 70000\n", "not a valid port"},
		{"mongodb scheme", cfgSection, "configuration:\n  mongodb: {url: http://mongo}\n", "mongodb.url"},
		{"mongodb negative timeout", cfgSection, "configuration:\n  mongodb: {requestTimeout: -1s}\n", "mongodb.requestTimeout"},
		{"mongodb huge timeout", cfgSection, "configuration:\n  mongodb: {operationTimeout: 6m}\n", "mongodb.operationTimeout"},
		{"mongodb selection order", cfgSection, "configuration:\n  mongodb: {serverSelectionTimeout: 20s}\n", "must not exceed mongodb.operationTimeout"},
		// D-ALL-7 P1: raw notifications are not stored, so their two settings are refused.
		{"mongodb write concern", cfgSection, "configuration:\n  mongodb: {notificationWriteConcern: \"1\"}\n", "mongodb.notificationWriteConcern is no longer supported"},
		{"notification retention", cfgSection, "configuration:\n  dataCollection: {notificationRetention: 168h}\n", "dataCollection.notificationRetention is no longer supported"},
		{"mongodb loss tolerance", cfgSection, "configuration:\n  readiness: {mongoLossTolerance: 5s}\n", "readiness.mongoLossTolerance"},
		{"mongodb unknown key", cfgSection, "configuration:\n  mongodb: {writeConcern: majority}\n", "writeConcern"},
		{"log level", cfgSection, "logger: {NWDAF: {debugLevel: verbose}}\nconfiguration:\n", "not a log level"},
		{"unknown key", cfgSection, "configuration:\n  nrfURI: https://typo\n", "nrfURI"},
		{"nf instance id", cfgSection, "configuration:\n  nfInstanceId: abc\n", "nfInstanceId"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(minimal, tc.old) {
				t.Fatalf("test setup: %q not found in base config", tc.old)
			}
			_, err := parse(t, strings.Replace(minimal, tc.old, tc.new, 1))
			if err == nil {
				t.Fatalf("expected an error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not mention %q", err, tc.wantErr)
			}
		})
	}
}

// TestMongodbSettings checks that explicit MongoDB values are kept.
func TestMongodbSettings(t *testing.T) {
	c := mustParse(t, strings.Replace(minimal, cfgSection, `configuration:
  mongodb:
    enabled: false
    operationTimeout: 20s
    requestTimeout: 2s
    serverSelectionTimeout: 3s
  readiness:
    mongoLossTolerance: 2m
`, 1)).Configuration
	m := c.Mongodb
	if BoolValue(m.Enabled) || m.OperationTimeout != 20*time.Second || m.RequestTimeout != 2*time.Second ||
		m.ServerSelectionTimeout != 3*time.Second || c.Readiness.MongoLossTolerance != 2*time.Minute {
		t.Fatalf("settings not kept: %+v, mongoLossTolerance %s", *m, c.Readiness.MongoLossTolerance)
	}
}

// TestAllErrorsReportedTogether makes sure validation does not stop at the first problem.
func TestAllErrorsReportedTogether(t *testing.T) {
	bad := strings.NewReplacer(`mcc: "001"`, `mcc: "1"`, "version: 1.0.0", "version: 0.1",
		"registerIPv4: nwdaf.aether-5gc.svc.cluster.local", "registerIPv4: nwdaf").Replace(minimal)
	_, err := parse(t, bad)
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"plmnList[0].mcc", "info.version", "dotted FQDN"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %v", want, err)
		}
	}
}

func TestRedactURL(t *testing.T) {
	if got := redactURL("mongodb://user:secret@mongo:27017/db"); strings.Contains(got, "secret") {
		t.Errorf("password not redacted: %s", got)
	}
}

// TestDefaultRegisterAddress: with no sbi.registerIPv4 the NWDAF advertises the DNS name
// of Service "nwdaf" in namespace "aether-5gc" (the TossiCore OnRamp namespace).
func TestDefaultRegisterAddress(t *testing.T) {
	content := strings.Replace(minimal, "    registerIPv4: nwdaf.aether-5gc.svc.cluster.local\n", "", 1)
	if got := mustParse(t, content).Configuration.ResolvedRegisterAddr; got != "nwdaf.aether-5gc.svc.cluster.local" {
		t.Errorf("default register address = %q", got)
	}
}

// TestMongoURLFile: mongodb.urlFile supplies a URL with credentials from a file (a Secret in
// the chart), so the ConfigMap holds none.
func TestMongoURLFile(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "url")
	const url = "mongodb://nwdaf:s3cret@nwdaf-mongodb:27017/nwdaf?authSource=nwdaf&replicaSet=rsnwdaf"
	if err := os.WriteFile(file, []byte(url+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := mustParse(t, strings.Replace(minimal, cfgSection, cfgSection+"  mongodb: {urlFile: "+file+"}\n", 1))
	if got := cfg.Configuration.Mongodb.Url; got != url {
		t.Errorf("url %q, want the file's content without the newline", got)
	}
	if got := redactURL(cfg.Configuration.Mongodb.Url); strings.Contains(got, "s3cret") {
		t.Errorf("logged URL keeps the password: %s", got)
	}

	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ section, wantErr string }{
		"both":    {"  mongodb: {url: \"mongodb://m:27017\", urlFile: " + file + "}\n", "set one"},
		"missing": {"  mongodb: {urlFile: " + filepath.Join(dir, "none") + "}\n", "mongodb.urlFile"},
		"empty":   {"  mongodb: {urlFile: " + empty + "}\n", "is empty"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parse(t, strings.Replace(minimal, cfgSection, cfgSection+tc.section, 1))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

// Resource metrics are off by default, with defaults that read the
// TossiCore chart's NF Deployments through the in-cluster API.
func TestResourceMetricsDefaultsAndValidation(t *testing.T) {
	rm := mustParse(t, minimal).Configuration.DataCollection.ResourceMetrics
	if BoolValue(rm.Enabled) {
		t.Error("resourceMetrics enabled by default")
	}
	if rm.Interval != 30*time.Second || rm.Timeout != 10*time.Second || rm.Retention != time.Hour ||
		rm.StaleAfter != 90*time.Second || rm.LabelKey != "app" || rm.ApiServer != "" || rm.Namespace != "" ||
		rm.TokenFile != "/var/run/secrets/kubernetes.io/serviceaccount/token" ||
		rm.CaFile != "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt" {
		t.Errorf("defaults %+v", rm)
	}
	var apps []string
	for _, w := range rm.Workloads {
		apps = append(apps, w.App+"="+w.NfType)
	}
	want := []string{"amf=AMF", "smf=SMF", "nrf=NRF", "ausf=AUSF", "udm=UDM", "udr=UDR", "pcf=PCF", "nssf=NSSF", "upf=UPF", "nwdaf=NWDAF"}
	if !slices.Equal(apps, want) {
		t.Errorf("default workloads %v, want %v", apps, want)
	}

	explicit := mustParse(t, strings.Replace(minimal, cfgSection, cfgSection+`  dataCollection:
    resourceMetrics:
      enabled: true
      apiServer: https://10.43.0.1:443
      namespace: aether-5gc
      labelKey: app.kubernetes.io/name
      interval: 20s
      timeout: 5s
      retention: 2h
      staleAfter: 1m
      workloads: [{app: amf, nfType: AMF, service: amf}]
`, 1)).Configuration.DataCollection.ResourceMetrics
	if !BoolValue(explicit.Enabled) || explicit.Interval != 20*time.Second || explicit.LabelKey != "app.kubernetes.io/name" ||
		len(explicit.Workloads) != 1 || explicit.Workloads[0].Service != "amf" {
		t.Errorf("explicit settings not kept: %+v", explicit)
	}

	rmKey := func(body string) string {
		return "configuration:\n  dataCollection:\n    resourceMetrics: {" + body + "}\n"
	}
	for _, tc := range []struct{ name, body, wantErr string }{
		{"interval too short", "interval: 5s", "resourceMetrics.interval 5s must be at least 10s"},
		{"timeout not below interval", "interval: 20s, timeout: 20s", "resourceMetrics.timeout"},
		{"timeout negative", "timeout: -1s", "resourceMetrics.timeout"},
		{"retention below interval", "retention: 10s", "resourceMetrics.retention"},
		{"stale below interval", "staleAfter: 10s", "resourceMetrics.staleAfter"},
		{"api server scheme", "apiServer: http://10.43.0.1", "resourceMetrics.apiServer"},
		{"namespace", "namespace: Aether_5GC", "resourceMetrics.namespace"},
		{"label key", "labelKey: 'a b'", "resourceMetrics.labelKey"},
		{"label key prefix", "labelKey: /app", "resourceMetrics.labelKey"},
		{"workload app", "workloads: [{app: AMF!, nfType: AMF}]", "workloads[0].app"},
		{"workload twice", "workloads: [{app: amf, nfType: AMF}, {app: amf, nfType: SMF}]", errListedTwice},
		{"workload type", "workloads: [{app: amf, nfType: XYZ}]", "not a TS 29.510 NFType"},
		{"workload service", "workloads: [{app: amf, nfType: AMF, service: amf.svc}]", "workloads[0].service"},
		{"unknown key", "intervall: 30s", "intervall"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parse(t, strings.Replace(minimal, cfgSection, rmKey(tc.body), 1))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %v, want one mentioning %q", err, tc.wantErr)
			}
		})
	}
}

// The NRF-reported load is kept by default (no extra NRF
// traffic), for an hour.
func TestNrfLoadDefaultsAndValidation(t *testing.T) {
	nl := mustParse(t, minimal).Configuration.DataCollection.NrfLoad
	if !BoolValue(nl.Enabled) || nl.Retention != time.Hour {
		t.Errorf("defaults %+v, want enabled for 1h", nl)
	}
	off := mustParse(t, strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection: {nrfLoad: {enabled: false, retention: 2h}}\n", 1))
	if nl := off.Configuration.DataCollection.NrfLoad; BoolValue(nl.Enabled) || nl.Retention != 2*time.Hour {
		t.Errorf("explicit settings not kept: %+v", nl)
	}
	_, err := parse(t, strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection: {nrfLoad: {retention: 30s}}\n", 1))
	if err == nil || !strings.Contains(err.Error(), "nrfLoad.retention") {
		t.Errorf("error %v, want the nrfLoad.retention error", err)
	}
}

func TestNrfLoadNfTypes(t *testing.T) {
	with := func(v string) string {
		return strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection: {nrfLoad: "+v+"}\n", 1)
	}
	if got := mustParse(t, minimal).Configuration.DataCollection.NrfLoad.NfTypes; len(got) != 0 {
		t.Errorf("default nfTypes %v, want none", got)
	}
	all := mustParse(t, with("{nfTypes: [AUSF, UDM, UDR, PCF, NSSF, UPF]}")).Configuration.DataCollection.NrfLoad.NfTypes
	if !slices.Equal(all, LoadOnlyNfTypes) {
		t.Errorf("nfTypes %v, want %v", all, LoadOnlyNfTypes)
	}
	for _, c := range []struct{ name, value, wantErr string }{
		{"not an NF type", "{nfTypes: [AUSF, XYZ]}", "not a TS 29.510 NF type"},
		{"an Event Exposure producer", "{nfTypes: [SMF]}", "already followed through nrf.statusSubscriptionNfTypes"},
		{"the NRF", "{nfTypes: [NRF]}", `"NRF" must be one of`},
		{"the NWDAF", "{nfTypes: [NWDAF]}", `"NWDAF" must be one of`},
		{"listed twice", "{nfTypes: [UDM, UDM]}", errListedTwice},
		{"with the store off", "{enabled: false, nfTypes: [PCF]}", "nfTypes needs dataCollection.nrfLoad.enabled"},
	} {
		_, err := parse(t, with(c.value))
		if err == nil || !strings.Contains(err.Error(), c.wantErr) {
			t.Errorf("%s: error %v, want %q", c.name, err, c.wantErr)
		}
	}
}

func TestWarnings(t *testing.T) {
	const budget = "  analytics: {nfLoad: {assigned: [{nfType: %s, cpu: \"1\"}]}}\n"
	cfg := func(extra string) *Configuration {
		return mustParse(t, strings.Replace(minimal, cfgSection, cfgSection+extra, 1)).Configuration
	}
	for _, c := range []struct{ name, extra, want string }{
		{"budget, resource metrics off", fmt.Sprintf(budget, "AMF"), "resourceMetrics is disabled"},
		{"budget for a type not followed", fmt.Sprintf(budget, "UDM"), "no instance of this NF type is followed"},
		{"budget, no workload for the type", fmt.Sprintf(budget, "AMF") +
			"  dataCollection: {resourceMetrics: {enabled: true, workloads: [{app: smf, nfType: SMF}]}}\n", "no dataCollection.resourceMetrics.workloads entry"},
	} {
		w := Warnings(cfg(c.extra))
		if len(w) != 1 || !strings.Contains(w[0], c.want) {
			t.Errorf("%s: warnings %q, want one with %q", c.name, w, c.want)
		}
	}
	for _, extra := range []string{
		"",
		fmt.Sprintf(budget, "AMF") + "  dataCollection: {resourceMetrics: {enabled: true}}\n",
		fmt.Sprintf(budget, "UDM") + "  dataCollection: {nrfLoad: {nfTypes: [UDM]}, resourceMetrics: {enabled: true}}\n",
	} {
		if w := Warnings(cfg(extra)); len(w) != 0 {
			t.Errorf("configuration %q: warnings %q, want none", extra, w)
		}
	}
}

func TestAnalyticsDefaultsAndValidation(t *testing.T) {
	a := mustParse(t, minimal).Configuration.Analytics
	if len(a.Engines) != 0 {
		t.Errorf("engines %v: analytics must be off unless configured", a.Engines)
	}
	if a.DefaultWindow != 5*time.Minute || a.InstantTolerance != 2*time.Minute || a.EvaluationInterval != 30*time.Second ||
		a.MinRepetitionPeriod != 10*time.Second || a.Notification.Attempts != 3 || a.Notification.MaxConsecutiveFailures != 5 ||
		a.SliceLoad.RequestedExpiry != time.Hour || a.SliceLoad.SampleInterval != 10*time.Second {
		t.Errorf("defaults %+v %+v %+v", *a, *a.Notification, *a.SliceLoad)
	}

	on := mustParse(t, strings.Replace(minimal, cfgSection, cfgSection+`  analytics:
    engines: [NF_LOAD, SLICE_LOAD_LEVEL]
    nfLoad: {assigned: [{nfType: AMF, cpu: 500m, memory: 512Mi}, {nfType: SMF, cpu: "1"}]}
    sliceLoad: {slices: [{sst: 1, sd: "010203", capacity: 100}, {sst: 1, capacity: 50}]}
`, 1)).Configuration.Analytics
	if len(on.Engines) != 2 || len(on.NfLoad.Assigned) != 2 || len(on.SliceLoad.Slices) != 2 {
		t.Errorf("explicit settings not kept: %+v", *on)
	}

	for _, c := range []struct{ yaml, want string }{
		{`{engines: [UE_MOBILITY]}`, "is not an analytics this NWDAF provides"},
		{`{engines: [NF_LOAD, NF_LOAD]}`, errListedTwice},
		{`{engines: [SLICE_LOAD_LEVEL]}`, "needs at least one analytics.sliceLoad.slices"},
		{`{defaultWindow: 30s}`, "analytics.defaultWindow"},
		{`{notification: {attempts: 9}}`, "attempts 9 must be between 1 and 5"},
		{`{nfLoad: {assigned: [{nfType: AMFX, cpu: "1"}]}}`, "not a TS 29.510 NFType"},
		{`{nfLoad: {assigned: [{nfType: AMF}]}}`, "neither cpu nor memory"},
		{`{nfLoad: {assigned: [{nfType: AMF, cpu: "-1"}]}}`, "not a positive Kubernetes quantity"},
		{`{nfLoad: {assigned: [{nfType: AMF, memory: "0"}]}}`, "not a positive Kubernetes quantity"},
		{`{sliceLoad: {slices: [{sst: 256, capacity: 1}]}}`, "sst 256"},
		{`{sliceLoad: {slices: [{sst: 1, sd: "12345", capacity: 1}]}}`, "6 hexadecimal digits"},
		{`{sliceLoad: {slices: [{sst: 1, capacity: 0}]}}`, "capacity must be at least 1"},
		{`{sliceLoad: {slices: [{sst: 1, sd: "ABCDEF", capacity: 1}, {sst: 1, sd: "abcdef", capacity: 2}]}}`, errListedTwice},
	} {
		_, err := parse(t, strings.Replace(minimal, cfgSection, cfgSection+"  analytics: "+c.yaml+"\n", 1))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want %q", c.yaml, err, c.want)
		}
	}
	_, err := parse(t, strings.Replace(minimal, cfgSection, cfgSection+"  nrf: {statusSubscriptionNfTypes: [AMF]}\n"+
		"  analytics: {engines: [SLICE_LOAD_LEVEL], sliceLoad: {slices: [{sst: 1, capacity: 10}]}}\n", 1))
	if err == nil || !strings.Contains(err.Error(), "needs SMF in nrf.statusSubscriptionNfTypes") {
		t.Errorf("SLICE_LOAD_LEVEL without following SMFs: %v", err)
	}
	_, err = parse(t, strings.Replace(minimal, cfgSection, cfgSection+"  dataCollection: {nrfLoad: {enabled: false}}\n  analytics: {engines: [NF_LOAD]}\n", 1))
	if err == nil || !strings.Contains(err.Error(), "needs dataCollection.nrfLoad.enabled") {
		t.Errorf("NF_LOAD without the NRF load input: %v", err)
	}
}

// TestUpfCollection: dataCollection.upf is off by default; enabled, it needs the UPF followed
// and a reporting period of whole seconds, at least 10 s; the UPF cannot also be load-only.
func TestUpfCollection(t *testing.T) {
	with := func(v string) string { return strings.Replace(minimal, cfgSection, cfgSection+v, 1) }
	u := mustParse(t, minimal).Configuration.DataCollection.Upf
	if BoolValue(u.Enabled) || u.ReportingPeriod != 30*time.Second || u.RequestedExpiry != 24*time.Hour {
		t.Errorf("defaults %+v, want off, 30s, 24h", u)
	}
	followed := "  nrf: {statusSubscriptionNfTypes: [AMF, SMF, UPF]}\n"
	on := mustParse(t, with(followed+"  dataCollection: {upf: {enabled: true, reportingPeriod: 15s}}\n")).Configuration.DataCollection.Upf
	if !BoolValue(on.Enabled) || on.ReportingPeriod != 15*time.Second {
		t.Errorf("enabled: %+v", on)
	}
	for _, c := range []struct{ name, value, wantErr string }{
		{"UPF not followed", "  dataCollection: {upf: {enabled: true}}\n", "needs UPF in nrf.statusSubscriptionNfTypes"},
		{"short period", followed + "  dataCollection: {upf: {enabled: true, reportingPeriod: 5s}}\n", "reportingPeriod 5s must be whole seconds, at least 10s"},
		{"fractional period", followed + "  dataCollection: {upf: {enabled: true, reportingPeriod: 10500ms}}\n", "must be whole seconds"},
		{"load-only as well", followed + "  dataCollection: {upf: {enabled: true}, nrfLoad: {nfTypes: [UPF]}}\n", "already followed through nrf.statusSubscriptionNfTypes"},
	} {
		_, err := parse(t, with(c.value))
		if err == nil || !strings.Contains(err.Error(), c.wantErr) {
			t.Errorf("%s: error %v, want %q", c.name, err, c.wantErr)
		}
	}
}
