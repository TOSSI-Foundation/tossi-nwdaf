// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

/*
 * NWDAF Configuration Factory
 */

package factory

import (
	"bytes"
	"errors"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"os"
	"slices"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/google/uuid"
	"go.yaml.in/yaml/v4"
)

// NwdafConfig is the loaded configuration, as in the other TossiCore network functions.
var NwdafConfig Config

// Defaults. Ports and the MongoDB URL follow the TossiCore chart conventions.
const (
	defaultNwdafName             = "NWDAF"
	defaultSbiScheme             = "https"
	defaultBindingIPv4           = "0.0.0.0"
	defaultSbiPort               = 29520
	defaultRegisterAddr          = "nwdaf.aether-5gc.svc.cluster.local" // Service "nwdaf" in namespace aether-5gc
	defaultMaxRequestBodyBytes   = 1 << 20
	defaultShutdownGracePeriod   = 10 * time.Second
	defaultMetricsPort           = 9089
	defaultMongoName             = "nwdaf"
	defaultMongoURL              = "mongodb://mongodb-headless:27017/?replicaSet=rs0"
	defaultMongoOperationTimeout = 10 * time.Second
	defaultMongoRequestTimeout   = 5 * time.Second
	defaultMongoServerSelection  = 5 * time.Second
	defaultMongoLossTolerance    = 60 * time.Second
	defaultClientTimeout         = 10 * time.Second
	defaultReconcileInterval     = 60 * time.Second
	defaultRegistrationRetry     = 10 * time.Second
	defaultStartDelay            = 5 * time.Second
	defaultRetryInitial          = 10 * time.Second
	defaultRetryMax              = 10 * time.Minute
	defaultUnsupportedRetry      = 30 * time.Minute
	defaultRenewBeforeFraction   = 0.1
	defaultRequestedExpiry       = 24 * time.Hour
	defaultAmfTrigger            = "CONTINUOUS"
	defaultNrfLossTolerance      = 3
	defaultWatchdogTimeout       = 5 * time.Minute
	defaultRMLabelKey            = "app"
	defaultRMInterval            = 30 * time.Second
	defaultRMTimeout             = 10 * time.Second
	defaultRMRetention           = time.Hour
	defaultRMStaleAfter          = 90 * time.Second
	defaultNrfLoadRetention      = time.Hour
	defaultUesInAreaRetention    = time.Hour
	defaultUpfReportingPeriod    = 30 * time.Second
	minUpfReportingPeriod        = 10 * time.Second
	defaultAnalyticsWindow       = 5 * time.Minute
	defaultInstantTolerance      = 2 * time.Minute
	defaultEvaluationInterval    = 30 * time.Second
	defaultThresholdWindow       = 2 * time.Minute
	defaultImmediateWindow       = 2 * time.Minute
	defaultMinRepetitionPeriod   = 10 * time.Second
	defaultNotifyTimeout         = 5 * time.Second
	defaultNotifyAttempts        = 3
	defaultNotifyMaxFailures     = 5
	defaultSliceRequestedExpiry  = time.Hour
	defaultSliceSampleInterval   = 10 * time.Second
	defaultRMTokenFile           = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	defaultRMCaFile              = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

	// envNfID overrides the NF instance ID, as for the TossiCore AMF (amf/util/init_context.go).
	envNfID = "NF_ID"
)

var (
	defaultServiceNameList = []string{"nnwdaf-eventssubscription", "nnwdaf-analyticsinfo"}
	// defaultCollectedTypes stays a literal, not internal/eekind's list: a producer kind added
	// later is opt-in, never collected by default.
	defaultCollectedTypes = []string{"AMF", "SMF"}
	defaultAmfEvents      = []AmfEvent{
		{Type: "REGISTRATION_STATE_REPORT", ImmediateFlag: true},
		{Type: "CONNECTIVITY_STATE_REPORT", ImmediateFlag: true},
	}
	// UE_IP_CH (UE addresses) and UPF_INFO are not subscribed to by default: no approved
	// aggregate uses them (D-ALL-7 P1: UE-level data is processed only where an approved
	// aggregate needs it). They can be configured.
	defaultSmfEvents = []string{"PDU_SES_EST", "PDU_SES_REL"}
	// The TossiCore chart's NF Deployments (label app=<name>, Service <name>).
	defaultRMWorkloads = []Workload{
		{App: "amf", NfType: string(gen.NFTypeAMF)},
		{App: "smf", NfType: string(gen.NFTypeSMF)},
		{App: "nrf", NfType: string(gen.NFTypeNRF)},
		{App: "ausf", NfType: string(gen.NFTypeAUSF)},
		{App: "udm", NfType: string(gen.NFTypeUDM)},
		{App: "udr", NfType: string(gen.NFTypeUDR)},
		{App: "pcf", NfType: string(gen.NFTypePCF)},
		{App: "nssf", NfType: string(gen.NFTypeNSSF)},
		{App: "upf", NfType: string(gen.NFTypeUPF)},
		{App: "nwdaf", NfType: string(gen.NFTypeNWDAF)},
	}
)

// InitConfigFactory loads, completes and validates the configuration file at path and
// stores it in NwdafConfig. All validation problems are returned together.
func InitConfigFactory(path string) error {
	cfg, err := Load(path)
	if err != nil {
		return err
	}
	NwdafConfig = *cfg
	return nil
}

// Load reads a configuration file without touching NwdafConfig.
func Load(path string) (*Config, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(content, path)
}

// Parse decodes, completes and validates configuration content. Unknown keys are
// rejected so that typos are not silently ignored.
func Parse(content []byte, location string) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(content))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	cfg.CfgLocation = location
	if cfg.Configuration == nil {
		return nil, fmt.Errorf("%s: missing \"configuration\" section", location)
	}

	applyDefaults(cfg.Configuration)

	var errs []error
	errs = append(errs, resolve(cfg.Configuration)...)
	errs = append(errs, validate(&cfg)...)
	if len(errs) > 0 {
		return nil, fmt.Errorf("%s: invalid configuration:\n%w", location, errors.Join(errs...))
	}
	return &cfg, nil
}

func boolPtr(v bool) *bool { return &v }

// BoolValue returns *b, or false when b is nil (after defaults it is never nil).
func BoolValue(b *bool) bool { return b != nil && *b }

func applyDefaults(c *Configuration) {
	if c.NwdafName == "" {
		c.NwdafName = defaultNwdafName
	}
	if c.Sbi == nil {
		c.Sbi = &Sbi{}
	}
	if c.Sbi.Scheme == "" {
		c.Sbi.Scheme = defaultSbiScheme
	}
	if c.Sbi.BindingIPv4 == "" {
		c.Sbi.BindingIPv4 = defaultBindingIPv4
	}
	if c.Sbi.Port == 0 {
		c.Sbi.Port = defaultSbiPort
	}
	if c.Sbi.RegisterIPv4 == "" {
		c.Sbi.RegisterIPv4 = defaultRegisterAddr
	}
	if c.Sbi.MaxRequestBodyBytes == 0 {
		c.Sbi.MaxRequestBodyBytes = defaultMaxRequestBodyBytes
	}
	if c.SbiClient == nil {
		c.SbiClient = &SbiClient{}
	}
	if c.SbiClient.Timeout == 0 {
		c.SbiClient.Timeout = defaultClientTimeout
	}
	if c.SbiClient.H2c == nil {
		c.SbiClient.H2c = boolPtr(true)
	}
	if len(c.ServiceNameList) == 0 {
		c.ServiceNameList = append([]string(nil), defaultServiceNameList...)
	}
	if c.NwdafInfo == nil {
		c.NwdafInfo = &NwdafInfo{}
	}
	if len(c.NwdafInfo.ServingNfTypeList) == 0 {
		c.NwdafInfo.ServingNfTypeList = append([]string(nil), defaultCollectedTypes...)
	}
	applyNrfDefaults(c)
	applyMongodbDefaults(c)
	applyDataCollectionDefaults(c)
	applyAnalyticsDefaults(c)
	if c.Readiness == nil {
		c.Readiness = &Readiness{}
	}
	if c.Readiness.RequireNrfRegistration == nil {
		c.Readiness.RequireNrfRegistration = boolPtr(true)
	}
	if c.Readiness.NrfLossTolerance == 0 {
		c.Readiness.NrfLossTolerance = defaultNrfLossTolerance
	}
	if c.Readiness.MongoLossTolerance == 0 {
		c.Readiness.MongoLossTolerance = defaultMongoLossTolerance
	}
	if c.Liveness == nil {
		c.Liveness = &Liveness{}
	}
	if c.Liveness.WatchdogTimeout == 0 {
		c.Liveness.WatchdogTimeout = defaultWatchdogTimeout
	}
	if c.MetricsPort == 0 {
		c.MetricsPort = defaultMetricsPort
	}
	if c.ShutdownGracePeriod == 0 {
		c.ShutdownGracePeriod = defaultShutdownGracePeriod
	}
}

func applyNrfDefaults(c *Configuration) {
	if c.Nrf == nil {
		c.Nrf = &Nrf{}
	}
	if c.Nrf.PatchNwdafInfoAfterRegister == nil {
		c.Nrf.PatchNwdafInfoAfterRegister = boolPtr(true)
	}
	// Off unless configured (see Nrf.StatusSubscriptions): the chart's ConfigMap sets no
	// nrf keys.
	if c.Nrf.StatusSubscriptions == nil {
		c.Nrf.StatusSubscriptions = boolPtr(false)
	}
	if len(c.Nrf.StatusSubscriptionNfTypes) == 0 {
		c.Nrf.StatusSubscriptionNfTypes = append([]string(nil), defaultCollectedTypes...)
	}
	if c.Nrf.ReconcileInterval == 0 {
		c.Nrf.ReconcileInterval = defaultReconcileInterval
	}
	if c.Nrf.RegistrationRetry == 0 {
		c.Nrf.RegistrationRetry = defaultRegistrationRetry
	}
}

func applyMongodbDefaults(c *Configuration) {
	if c.Mongodb == nil {
		c.Mongodb = &Mongodb{}
	}
	m := c.Mongodb
	if m.Name == "" {
		m.Name = defaultMongoName
	}
	if m.Url == "" && m.UrlFile == "" {
		m.Url = defaultMongoURL
	}
	if m.Enabled == nil {
		m.Enabled = boolPtr(true)
	}
	if m.OperationTimeout == 0 {
		m.OperationTimeout = defaultMongoOperationTimeout
	}
	if m.RequestTimeout == 0 {
		m.RequestTimeout = defaultMongoRequestTimeout
	}
	if m.ServerSelectionTimeout == 0 {
		m.ServerSelectionTimeout = defaultMongoServerSelection
	}
}

func applyDataCollectionDefaults(c *Configuration) {
	if c.DataCollection == nil {
		c.DataCollection = &DataCollection{}
	}
	d := c.DataCollection
	if d.StartDelay == 0 {
		d.StartDelay = defaultStartDelay
	}
	if d.UnsubscribeOnShutdown == nil {
		d.UnsubscribeOnShutdown = boolPtr(true)
	}
	if d.Retry == nil {
		d.Retry = &Retry{}
	}
	if d.Retry.Initial == 0 {
		d.Retry.Initial = defaultRetryInitial
	}
	if d.Retry.Max == 0 {
		d.Retry.Max = defaultRetryMax
	}
	if d.Retry.UnsupportedRetry == 0 {
		d.Retry.UnsupportedRetry = defaultUnsupportedRetry
	}
	if d.RenewBeforeFraction == 0 {
		d.RenewBeforeFraction = defaultRenewBeforeFraction
	}
	if d.Amf == nil {
		d.Amf = &AmfCollection{}
	}
	if d.Amf.Enabled == nil {
		d.Amf.Enabled = boolPtr(true)
	}
	if len(d.Amf.Events) == 0 {
		d.Amf.Events = append([]AmfEvent(nil), defaultAmfEvents...)
	}
	if d.Amf.AnyUe == nil {
		d.Amf.AnyUe = boolPtr(true)
	}
	if d.Amf.Trigger == "" {
		d.Amf.Trigger = defaultAmfTrigger
	}
	if d.Amf.RequestedExpiry == 0 {
		d.Amf.RequestedExpiry = defaultRequestedExpiry
	}
	if d.Amf.UesInAreaRetention == 0 {
		d.Amf.UesInAreaRetention = defaultUesInAreaRetention
	}
	if d.Smf == nil {
		d.Smf = &SmfCollection{}
	}
	if d.Smf.Enabled == nil {
		d.Smf.Enabled = boolPtr(true)
	}
	if len(d.Smf.Events) == 0 {
		d.Smf.Events = append([]string(nil), defaultSmfEvents...)
	}
	if d.Smf.AnyUe == nil {
		d.Smf.AnyUe = boolPtr(true)
	}
	if d.Smf.RequestedExpiry == 0 {
		d.Smf.RequestedExpiry = defaultRequestedExpiry
	}
	if d.Upf == nil {
		d.Upf = &UpfCollection{}
	}
	if d.Upf.Enabled == nil {
		d.Upf.Enabled = boolPtr(false)
	}
	if d.Upf.ReportingPeriod == 0 {
		d.Upf.ReportingPeriod = defaultUpfReportingPeriod
	}
	if d.Upf.RequestedExpiry == 0 {
		d.Upf.RequestedExpiry = defaultRequestedExpiry
	}
	applyResourceMetricsDefaults(d)
	if d.NrfLoad == nil {
		d.NrfLoad = &NrfLoad{}
	}
	if d.NrfLoad.Enabled == nil {
		d.NrfLoad.Enabled = boolPtr(true)
	}
	if d.NrfLoad.Retention == 0 {
		d.NrfLoad.Retention = defaultNrfLoadRetention
	}
}

func applyAnalyticsDefaults(c *Configuration) {
	if c.Analytics == nil {
		c.Analytics = &Analytics{}
	}
	a := c.Analytics
	for _, d := range []struct {
		v   *time.Duration
		def time.Duration
	}{
		{&a.DefaultWindow, defaultAnalyticsWindow},
		{&a.InstantTolerance, defaultInstantTolerance},
		{&a.EvaluationInterval, defaultEvaluationInterval},
		{&a.ThresholdWindow, defaultThresholdWindow},
		{&a.ImmediateWindow, defaultImmediateWindow},
		{&a.MinRepetitionPeriod, defaultMinRepetitionPeriod},
	} {
		if *d.v == 0 {
			*d.v = d.def
		}
	}
	if a.Notification == nil {
		a.Notification = &AnalyticsNotification{}
	}
	if a.Notification.Timeout == 0 {
		a.Notification.Timeout = defaultNotifyTimeout
	}
	if a.Notification.Attempts == 0 {
		a.Notification.Attempts = defaultNotifyAttempts
	}
	if a.Notification.MaxConsecutiveFailures == 0 {
		a.Notification.MaxConsecutiveFailures = defaultNotifyMaxFailures
	}
	if a.NfLoad == nil {
		a.NfLoad = &NfLoadAnalytics{}
	}
	if a.SliceLoad == nil {
		a.SliceLoad = &SliceLoadAnalytics{}
	}
	if a.SliceLoad.RequestedExpiry == 0 {
		a.SliceLoad.RequestedExpiry = defaultSliceRequestedExpiry
	}
	if a.SliceLoad.SampleInterval == 0 {
		a.SliceLoad.SampleInterval = defaultSliceSampleInterval
	}
}

func applyResourceMetricsDefaults(d *DataCollection) {
	if d.ResourceMetrics == nil {
		d.ResourceMetrics = &ResourceMetrics{}
	}
	r := d.ResourceMetrics
	if r.Enabled == nil {
		r.Enabled = boolPtr(false)
	}
	if r.TokenFile == "" {
		r.TokenFile = defaultRMTokenFile
	}
	if r.CaFile == "" {
		r.CaFile = defaultRMCaFile
	}
	if r.LabelKey == "" {
		r.LabelKey = defaultRMLabelKey
	}
	if r.Interval == 0 {
		r.Interval = defaultRMInterval
	}
	if r.Timeout == 0 {
		r.Timeout = defaultRMTimeout
	}
	if r.Retention == 0 {
		r.Retention = defaultRMRetention
	}
	if r.StaleAfter == 0 {
		r.StaleAfter = defaultRMStaleAfter
	}
	if len(r.Workloads) == 0 {
		r.Workloads = append([]Workload(nil), defaultRMWorkloads...)
	}
}

// resolve fills the Resolved* fields: the stable NF instance ID and the SBI addresses.
func resolve(c *Configuration) []error {
	var errs []error

	switch id := os.Getenv(envNfID); {
	case id != "":
		if _, err := uuid.Parse(id); err != nil {
			errs = append(errs, fmt.Errorf("environment variable %s=%q is not a UUID", envNfID, id))
		}
		c.ResolvedNfInstanceId = id
	case c.NfInstanceId != "":
		c.ResolvedNfInstanceId = c.NfInstanceId
	default:
		// Same derivation as the TossiCore AMF: stable across restarts for a given name.
		c.ResolvedNfInstanceId = uuid.NewSHA1(uuid.NameSpaceOID, []byte(c.NwdafName)).String()
	}

	errs = append(errs, resolveMongoURLFile(c.Mongodb)...)

	register, err := resolveRegisterAddr(c.Sbi.RegisterIPv4)
	if err != nil {
		errs = append(errs, err)
	}
	c.ResolvedRegisterAddr = register

	binding, err := resolveBindingAddr(c.Sbi.BindingIPv4)
	if err != nil {
		errs = append(errs, err)
	}
	c.ResolvedBindingAddr = binding
	return errs
}

// LogEffective writes the effective configuration (after defaults) to the CFG log.
// It contains no secrets: TLS keys are file paths, and the password of a MongoDB URL (from
// mongodb.url or mongodb.urlFile) is redacted.
func LogEffective(cfg *Config) {
	c := cfg.Configuration
	logger.CfgLog.Infow("Configuration loaded", "file", cfg.CfgLocation, "version", cfg.GetVersion())
	logger.CfgLog.Infow("NF instance", "name", c.NwdafName, "nf_instance", c.ResolvedNfInstanceId)
	logger.CfgLog.Infow("SBI configuration", "scheme", c.Sbi.Scheme, "register_addr", c.ResolvedRegisterAddr, "port", c.Sbi.Port, "bind_addr", c.ResolvedBindingAddr, "services", c.ServiceNameList)
	logger.CfgLog.Infow("NRF configuration", "nrf", c.NrfUri, "producers", c.Nrf.StatusSubscriptionNfTypes, "discovery_every", c.Nrf.ReconcileInterval, "status_subscriptions", BoolValue(c.Nrf.StatusSubscriptions))
	logger.CfgLog.Infow("MongoDB configuration: raw notifications are not stored",
		"enabled", BoolValue(c.Mongodb.Enabled), "url", redactURL(c.Mongodb.Url), "database", c.Mongodb.Name,
		"request_timeout", c.Mongodb.RequestTimeout, "operation_timeout", c.Mongodb.OperationTimeout,
		"server_selection_timeout", c.Mongodb.ServerSelectionTimeout, "loss_tolerated_for", c.Readiness.MongoLossTolerance)
	logger.CfgLog.Infow("Data collection configuration", "amf_enabled", BoolValue(c.DataCollection.Amf.Enabled), "amf_events", c.DataCollection.Amf.Events, "smf_enabled", BoolValue(c.DataCollection.Smf.Enabled), "smf_events", c.DataCollection.Smf.Events, "static_producers", len(c.DataCollection.StaticProducers))
	logger.CfgLog.Infow("NRF-reported load configuration", "enabled", BoolValue(c.DataCollection.NrfLoad.Enabled), "retention", c.DataCollection.NrfLoad.Retention, "nf_types", c.DataCollection.NrfLoad.NfTypes)
	if rm := c.DataCollection.ResourceMetrics; BoolValue(rm.Enabled) {
		logger.CfgLog.Infow("Resource metrics configuration: read from metrics.k8s.io", "every", rm.Interval, "timeout", rm.Timeout, "retention", rm.Retention, "stale_after", rm.StaleAfter, "workloads", len(rm.Workloads), "label", rm.LabelKey)
	} else {
		logger.CfgLog.Infow("Resource metrics off")
	}
	logger.CfgLog.Infow("Metrics and health port", "port", c.MetricsPort)
	for _, w := range Warnings(c) {
		logger.CfgLog.Warnw("Log effective failed", "w", tossilog.Text(w))
	}
}

// Warnings returns the configuration choices that are valid but cannot have the effect they
// seem to ask for. They are logged at start-up and do not stop the NWDAF.
func Warnings(c *Configuration) []string {
	var out []string
	if c.Analytics == nil || c.Analytics.NfLoad == nil {
		return nil
	}
	rm := c.DataCollection.ResourceMetrics
	for i, a := range c.Analytics.NfLoad.Assigned {
		key := fmt.Sprintf("analytics.nfLoad.assigned[%d] (%s)", i, a.NfType)
		followed := slices.Contains(c.Nrf.StatusSubscriptionNfTypes, a.NfType) ||
			(BoolValue(c.DataCollection.NrfLoad.Enabled) && slices.Contains(c.DataCollection.NrfLoad.NfTypes, a.NfType))
		switch {
		case !followed:
			out = append(out, key+": no instance of this NF type is followed (nrf.statusSubscriptionNfTypes, dataCollection.nrfLoad.nfTypes); the budget is never used")
		case rm == nil || !BoolValue(rm.Enabled):
			out = append(out, key+": dataCollection.resourceMetrics is disabled; nfCpuUsage and nfMemoryUsage stay out of the results")
		case !slices.ContainsFunc(rm.Workloads, func(w Workload) bool { return w.NfType == a.NfType }):
			out = append(out, key+": no dataCollection.resourceMetrics.workloads entry maps pods to this NF type; nfCpuUsage and nfMemoryUsage stay out of the results")
		}
	}
	return out
}
