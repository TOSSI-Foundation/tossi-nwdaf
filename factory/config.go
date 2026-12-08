// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

/*
 * NWDAF Configuration Factory
 */

package factory

import (
	"time"

	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
)

const NWDAF_EXPECTED_CONFIG_VERSION = "1.0.0"

// Config is the content of nwdafcfg.yaml. The top-level layout (info / configuration /
// logger) is the one every TossiCore network function uses.
type Config struct {
	Info          *Info              `yaml:"info"`
	Configuration *Configuration     `yaml:"configuration"`
	Logger        *utilLogger.Logger `yaml:"logger"`
	CfgLocation   string             `yaml:"-"`
}

type Info struct {
	Version     string `yaml:"version,omitempty"`
	Description string `yaml:"description,omitempty"`
}

type Configuration struct {
	NwdafName        string          `yaml:"nwdafName,omitempty"`
	NfInstanceId     string          `yaml:"nfInstanceId,omitempty"`
	PlmnList         []PlmnId        `yaml:"plmnList,omitempty"`
	NrfUri           string          `yaml:"nrfUri,omitempty"`
	Sbi              *Sbi            `yaml:"sbi,omitempty"`
	SbiClient        *SbiClient      `yaml:"sbiClient,omitempty"`
	ServiceNameList  []string        `yaml:"serviceNameList,omitempty"`
	NwdafInfo        *NwdafInfo      `yaml:"nwdafInfo,omitempty"`
	Nrf              *Nrf            `yaml:"nrf,omitempty"`
	Mongodb          *Mongodb        `yaml:"mongodb,omitempty"`
	DataCollection   *DataCollection `yaml:"dataCollection,omitempty"`
	Readiness        *Readiness      `yaml:"readiness,omitempty"`
	Liveness         *Liveness       `yaml:"liveness,omitempty"`
	Analytics        *Analytics      `yaml:"analytics,omitempty"`
	MetricsPort      int             `yaml:"metricsPort,omitempty"`
	DebugProfilePort int             `yaml:"debugProfilePort,omitempty"`
	// ShutdownGracePeriod bounds how long in-flight SBI requests may run after SIGTERM.
	ShutdownGracePeriod time.Duration `yaml:"shutdownGracePeriod,omitempty"`

	// Resolved at load time; not configuration keys.
	ResolvedNfInstanceId string `yaml:"-"`
	ResolvedRegisterAddr string `yaml:"-"`
	ResolvedBindingAddr  string `yaml:"-"`
}

type PlmnId struct {
	Mcc string `yaml:"mcc"`
	Mnc string `yaml:"mnc"`
}

// Sbi describes the NWDAF's own SBI server. The key names are the TossiCore ones
// (e.g. omec-project/amf/factory). registerIPv4 may hold an IPv4 address, a fully
// qualified domain name, or the name of an environment variable holding either.
type Sbi struct {
	Scheme       string `yaml:"scheme"`
	BindingIPv4  string `yaml:"bindingIPv4,omitempty"`
	RegisterIPv4 string `yaml:"registerIPv4,omitempty"`
	Port         int    `yaml:"port,omitempty"`
	TLS          *TLS   `yaml:"tls,omitempty"`
	// MaxRequestBodyBytes caps request bodies; larger ones get 413 (TS 29.500 §5.2.7.2).
	MaxRequestBodyBytes int64 `yaml:"maxRequestBodyBytes,omitempty"`
}

type TLS struct {
	PEM string `yaml:"pem,omitempty"`
	Key string `yaml:"key,omitempty"`
}

// SbiClient configures the NWDAF's outbound SBI requests.
type SbiClient struct {
	Timeout time.Duration `yaml:"timeout,omitempty"`
	H2c     *bool         `yaml:"h2c,omitempty"`
	CaFile  string        `yaml:"caFile,omitempty"`
	// CertFile and KeyFile (PEM, both or neither): the client certificate for mutual TLS with the
	// MTLF (an MTLF started with --tls-client-ca). It is presented only on https connections to
	// the authority of analytics.prediction.mtlf.apiRoot (which must then be https) and to
	// ClientCertHosts, never to another peer. Unset: no client certificate (the default).
	CertFile string `yaml:"certFile,omitempty"`
	KeyFile  string `yaml:"keyFile,omitempty"`
	// ClientCertHosts are further "host:port" authorities of the MTLF that receive the client
	// certificate, e.g. the FQDN of its model URLs when it differs from the apiRoot's host.
	ClientCertHosts []string `yaml:"clientCertHosts,omitempty"`
}

type NwdafInfo struct {
	ServingNfTypeList []string `yaml:"servingNfTypeList,omitempty"`
}

type Nrf struct {
	PatchNwdafInfoAfterRegister *bool `yaml:"patchNwdafInfoAfterRegister,omitempty"`
	// StatusSubscriptions enables NRF status subscriptions (NFStatusSubscribe). Default
	// false: the TossiCore NRF v3.1.2 never expires them and fails the NFRegister of every
	// matching NF while their callback is unreachable. Producers are then followed by
	// discovery alone. Enable it only for an NRF whose behaviour has been verified.
	StatusSubscriptions *bool `yaml:"statusSubscriptions,omitempty"`
	// StatusSubscriptionNfTypes are the producer NF types followed, by discovery and, when
	// enabled, by status subscriptions.
	StatusSubscriptionNfTypes []string      `yaml:"statusSubscriptionNfTypes,omitempty"`
	ReconcileInterval         time.Duration `yaml:"reconcileInterval,omitempty"`
	RegistrationRetry         time.Duration `yaml:"registrationRetry,omitempty"`
}

type Mongodb struct {
	Name string `yaml:"name,omitempty"`
	Url  string `yaml:"url,omitempty"`
	// UrlFile names a file holding the URL, for a URL with credentials: mounted from a
	// Secret, it keeps them out of the ConfigMap. Exclusive with Url.
	UrlFile string `yaml:"urlFile,omitempty"`
	// Enabled false keeps all state in memory: for development and tests only, nothing
	// survives a restart.
	Enabled *bool `yaml:"enabled,omitempty"`
	// OperationTimeout bounds one store operation in a background loop, RequestTimeout one
	// on a request path such as a callback.
	OperationTimeout       time.Duration `yaml:"operationTimeout,omitempty"`
	RequestTimeout         time.Duration `yaml:"requestTimeout,omitempty"`
	ServerSelectionTimeout time.Duration `yaml:"serverSelectionTimeout,omitempty"`
	// NotificationWriteConcern is no longer supported (raw notifications are not stored; privacy
	// rule: aggregates only, no UE identifier); it is read only to refuse a configuration that
	// still sets it.
	NotificationWriteConcern string `yaml:"notificationWriteConcern,omitempty"`
}

type DataCollection struct {
	StartDelay            time.Duration `yaml:"startDelay,omitempty"`
	UnsubscribeOnShutdown *bool         `yaml:"unsubscribeOnShutdown,omitempty"`
	// NotificationRetention is no longer supported (raw notifications are not stored; privacy
	// rule: aggregates only, no UE identifier); it is read only to refuse a configuration that
	// still sets it.
	NotificationRetention time.Duration    `yaml:"notificationRetention,omitempty"`
	Retry                 *Retry           `yaml:"retry,omitempty"`
	RenewBeforeFraction   float64          `yaml:"renewBeforeFraction,omitempty"`
	Amf                   *AmfCollection   `yaml:"amf,omitempty"`
	Smf                   *SmfCollection   `yaml:"smf,omitempty"`
	Upf                   *UpfCollection   `yaml:"upf,omitempty"`
	StaticProducers       []StaticProducer `yaml:"staticProducers,omitempty"`
	ResourceMetrics       *ResourceMetrics `yaml:"resourceMetrics,omitempty"`
	NrfLoad               *NrfLoad         `yaml:"nrfLoad,omitempty"`
	CoreKpi               *CoreKpi         `yaml:"coreKpi,omitempty"`
	RanPm                 *RanPm           `yaml:"ranPm,omitempty"`
}

// CoreKpi configures the Core KPI collector: it scrapes the Prometheus endpoints of the
// TossiCore NFs, keeps an allow-list of aggregate families (UE-level families are discarded whole
// before parsing) and writes one-minute aggregates to the history (analytics.history must be
// enabled). Off by default.
type CoreKpi struct {
	Enabled  *bool           `yaml:"enabled,omitempty"`
	Interval time.Duration   `yaml:"interval,omitempty"` // between scrapes (default 15s)
	Timeout  time.Duration   `yaml:"timeout,omitempty"`  // of one scrape (default 5s)
	Targets  []CoreKpiTarget `yaml:"targets,omitempty"`
}

// RanPm configures the NWDAF OAM collector for RAN PM: it polls the RAN PM adapter
// (cmd/ran-pm-adapter, per-cell one-minute PM with UE identifiers removed) and writes the
// ran_cell history series. Needs analytics.history. Off by default.
type RanPm struct {
	Enabled  *bool         `yaml:"enabled,omitempty"`
	Url      string        `yaml:"url,omitempty"`      // adapter base URL, e.g. http://ran-pm-adapter:9095
	Interval time.Duration `yaml:"interval,omitempty"` // between polls (default 30s)
}

// CoreKpiTarget is one NF /metrics endpoint. Name ("amf") is written to the history; NfType is
// one of AMF, SMF, UPF, NRF, AUSF, UDM, UDR, PCF, NSSF, METRICFUNC and selects the KPI
// definitions.
type CoreKpiTarget struct {
	Name   string `yaml:"name"`
	NfType string `yaml:"nfType"`
	Url    string `yaml:"url"`
}

// NrfLoad keeps the load producers report to the NRF (TS 29.510 NFProfile.load), read
// from the NRF discovery the NWDAF runs anyway. On by default: it adds no NRF
// traffic. Values are kept in memory only, for retention.
//
// NfTypes adds NF types followed for status and load only (NF_LOAD), besides the Event
// Exposure producers of nrf.statusSubscriptionNfTypes: each is discovered every
// nrf.reconcileInterval, without a service filter, and never subscribed to. One of AUSF,
// UDM, UDR, PCF and NSSF; empty by default.
type NrfLoad struct {
	Enabled   *bool         `yaml:"enabled,omitempty"`
	Retention time.Duration `yaml:"retention,omitempty"`
	NfTypes   []string      `yaml:"nfTypes,omitempty"`
}

// ResourceMetrics configures the resource-metrics adapter:
// NF CPU and memory from the Kubernetes resource metrics API (metrics.k8s.io PodMetrics in
// the NWDAF's own namespace), an OAM substitute for TS 28.552 §5.7. Off by default; it
// needs a namespaced Role (get, list on pods.metrics.k8s.io) and a ServiceAccount token.
// Values are kept in memory only, for retention.
type ResourceMetrics struct {
	Enabled *bool `yaml:"enabled,omitempty"`
	// ApiServer is https://host:port of the Kubernetes API; empty: the in-cluster address.
	ApiServer string `yaml:"apiServer,omitempty"`
	// Namespace read; empty: the pod's own (ServiceAccount mount).
	Namespace string `yaml:"namespace,omitempty"`
	TokenFile string `yaml:"tokenFile,omitempty"`
	CaFile    string `yaml:"caFile,omitempty"`
	// LabelKey is the pod label that names the workload ("app" in the TossiCore chart).
	LabelKey   string        `yaml:"labelKey,omitempty"`
	Interval   time.Duration `yaml:"interval,omitempty"`
	Timeout    time.Duration `yaml:"timeout,omitempty"`
	Retention  time.Duration `yaml:"retention,omitempty"`
	StaleAfter time.Duration `yaml:"staleAfter,omitempty"`
	Workloads  []Workload    `yaml:"workloads,omitempty"`
}

// Analytics configures the analytics. Engines lists the analytics provided (NF_LOAD,
// SLICE_LOAD_LEVEL); empty, the default, provides none: every analytics request is
// rejected.
type Analytics struct {
	Engines []string `yaml:"engines,omitempty"`
	// DefaultWindow is the analytics target period of an AnalyticsInfo request without startTs
	// and endTs (the most recent DefaultWindow); InstantTolerance serves a request for one
	// instant (startTs == endTs).
	DefaultWindow    time.Duration `yaml:"defaultWindow,omitempty"`
	InstantTolerance time.Duration `yaml:"instantTolerance,omitempty"`
	// Subscriptions: thresholds are evaluated every EvaluationInterval over the last
	// ThresholdWindow; an immediate report covers the last ImmediateWindow;
	// repetitionPeriod below MinRepetitionPeriod is rejected.
	EvaluationInterval  time.Duration          `yaml:"evaluationInterval,omitempty"`
	ThresholdWindow     time.Duration          `yaml:"thresholdWindow,omitempty"`
	ImmediateWindow     time.Duration          `yaml:"immediateWindow,omitempty"`
	MinRepetitionPeriod time.Duration          `yaml:"minRepetitionPeriod,omitempty"`
	Notification        *AnalyticsNotification `yaml:"notification,omitempty"`
	NfLoad              *NfLoadAnalytics       `yaml:"nfLoad,omitempty"`
	SliceLoad           *SliceLoadAnalytics    `yaml:"sliceLoad,omitempty"`
	History             *History               `yaml:"history,omitempty"`
	Prediction          *Prediction            `yaml:"prediction,omitempty"`
	Anomaly             *Anomaly               `yaml:"anomaly,omitempty"`
	NetworkPerformance  *NetworkPerformance    `yaml:"networkPerformance,omitempty"`
	// Abnormal configures ABNORMAL_BEHAVIOUR (PING_PONG_ACROSS_CELLS, aggregate any-UE form).
	Abnormal *AbnormalAnalytics `yaml:"abnormal,omitempty"`
}

// Prediction is analytics.prediction: predictions for a future analytics target period of the
// engines that support them (NF_LOAD, NSI_LOAD_LEVEL), from the history (analytics.history must
// be enabled). Off by default; without it a future period is answered as before.
type Prediction struct {
	Enabled *bool `yaml:"enabled,omitempty"`
	// MaxHorizon bounds how far ahead predictions are made (default 24h): the validity period
	// of a prediction ends there at the latest.
	MaxHorizon time.Duration `yaml:"maxHorizon,omitempty"`
	// Lookback is the history read for one prediction (default 192h: seven daily seasons and a day).
	Lookback time.Duration `yaml:"lookback,omitempty"`
	// Tolerance is how far (in the series' unit: load percent, sessions, UEs) the observed mean
	// may be from a prediction without an interval for the accuracy monitor to count it correct
	// (default 5).
	Tolerance float64 `yaml:"tolerance,omitempty"`
	// MinEvaluated is how many evaluated predictions of a model and horizon are needed before
	// predictions carry a confidence other than 0 (default 30).
	MinEvaluated int `yaml:"minEvaluated,omitempty"`
	// DisableBelow (percent, 0..100, default 50) is the coverage floor of this AnLF's own check of
	// an MTLF model (accuracy.Assess, service.localJudge): the share of the model's judged
	// predictions whose observed period mean fell inside the served 10..90 % interval. Once an
	// hour, over the last 48 h of one model of one series, the model is SUSPENDED (the baseline
	// answers; the artefact is kept and judged in shadow) when the upper bound of that coverage
	// is below DisableBelow, or when its intervals score worse than the baseline's; each signal
	// needs at least accuracy.KMin batches of at least accuracy.BatchMin judged predictions
	// (dependency-aware batch means). Only an operator approval with fresh shadow evidence
	// (coverage lower bound at or above DisableBelow, not worse than the baseline) reinstates it
	// (mlmodel lifecycle). 0 removes the coverage floor only: the comparison with the baseline
	// still suspends, and there is no setting that turns suspension off. Project-specific (TS
	// 23.288 leaves the AnLF's use of a model to the implementation).
	DisableBelow *int `yaml:"disableBelow,omitempty"`
	// Mtlf is the NWDAF containing MTLF that provides trained models (Nnwdaf_MLModelProvision,
	// locally configured as TS 23.288 clause 6.2A.0 allows). Without it the baseline is used.
	Mtlf *Mtlf `yaml:"mtlf,omitempty"`
}

// DefaultDisableBelow is analytics.prediction.disableBelow when unset.
const DefaultDisableBelow = 50

// DisableBelowPercent is DisableBelow with its default.
func (p *Prediction) DisableBelowPercent() int {
	if p == nil || p.DisableBelow == nil {
		return DefaultDisableBelow
	}
	return *p.DisableBelow
}

// Mtlf is analytics.prediction.mtlf.
type Mtlf struct {
	// ApiRoot is the MTLF's API root, e.g. http://nwdaf-mtlf:8080.
	ApiRoot string `yaml:"apiRoot,omitempty"`
	// Resubscribe is how often the subscription is created again (default 30m).
	Resubscribe time.Duration `yaml:"resubscribe,omitempty"`
}

// NetworkPerformance is analytics.networkPerformance: the gNBs whose RAN PM (the ran_cell
// history of dataCollection.ranPm) serves the RAN-based NETWORK_PERFORMANCE types
// (GNB_ACTIVE_RATIO, HO_SUCC_RATIO), each with its tracking area. The RAN PM records carry no
// TAC, so the mapping is configured.
type NetworkPerformance struct {
	RanNodes []RanNode `yaml:"ranNodes,omitempty"`
}

// RanNode is one gNB: its tracking area, the ran_cell subjects of its cells ("pci-1") and of its
// CU-CP ("cucp").
type RanNode struct {
	Name  string   `yaml:"name"`
	Tai   EventTai `yaml:"tai"`
	Cells []string `yaml:"cells"`
	Cucp  string   `yaml:"cucp,omitempty"`
}

// Anomaly is analytics.anomaly: aggregate anomaly detection over the history, a
// NON-STANDARD extension. Scores are exposed only as Prometheus gauges (nwdaf_anomaly_score,
// nwdaf_anomaly_flag) and log lines, never through an Nnwdaf service. Needs analytics.history.
// Off by default.
type Anomaly struct {
	Enabled *bool `yaml:"enabled,omitempty"`
	// Series scored (default core_kpi, core_slice_kpi, core_cause).
	Series []string `yaml:"series,omitempty"`
	// Window of recent values a value is compared with (default 6h).
	Window time.Duration `yaml:"window,omitempty"`
	// MinPoints in the window before a value can be flagged (default 30).
	MinPoints int `yaml:"minPoints,omitempty"`
	// Threshold of the robust z-score (default 6).
	Threshold float64 `yaml:"threshold,omitempty"`
	// MinScale is the smallest scale (default 1: a counter that is always 0 must move by at
	// least Threshold to be flagged).
	MinScale float64 `yaml:"minScale,omitempty"`
	// Values, when set, limits the scored value names.
	Values []string `yaml:"values,omitempty"`
	// Mode: "window" (default; robust z-score over Window) or "seasonal" (compared with the
	// same time of the earlier days; see analytics/anomaly).
	Mode string `yaml:"mode,omitempty"`
	// RelScale is the smallest scale: relative to the median in window mode (default 0.05);
	// in seasonal mode in asinh(value/minScale) units, roughly a relative change (default
	// 0.15).
	RelScale float64 `yaml:"relScale,omitempty"`
	// SeasonDays of history the seasonal mode compares with (default 7, 1 to 14).
	SeasonDays int `yaml:"seasonDays,omitempty"`
	// MinSeasons: earlier days needed before a value can be flagged (default 1).
	MinSeasons int `yaml:"minSeasons,omitempty"`
	// PhaseTolerance in buckets either side of the same time of day (default 1, 0 to 5).
	PhaseTolerance *int `yaml:"phaseTolerance,omitempty"`
}

// History is analytics.history: the historical aggregates of the ML analytics, one point per NF
// instance, slice, UPF and event type every Interval, kept for Retention in the store (collection
// agg_series; a TTL index removes older points). Aggregates only, no UE identifier (privacy
// rule). Off by default.
type History struct {
	Enabled *bool `yaml:"enabled,omitempty"`
	// Interval is the aggregation bucket (default 1m, 10s to 1h, dividing one hour).
	Interval time.Duration `yaml:"interval,omitempty"`
	// Retention is how long points are kept (default 840h, 35 days; at least 1h).
	Retention time.Duration `yaml:"retention,omitempty"`
	// Delay is how long after a bucket ends its points are written (default 10s), so that
	// reports for the bucket that arrive just after it are still counted.
	Delay time.Duration `yaml:"delay,omitempty"`
}

// AnalyticsNotification bounds Nnwdaf_EventsSubscription_Notify: Attempts per notification,
// each within Timeout; a consumer failing MaxConsecutiveFailures notifications is dropped.
type AnalyticsNotification struct {
	Timeout                time.Duration `yaml:"timeout,omitempty"`
	Attempts               int           `yaml:"attempts,omitempty"`
	MaxConsecutiveFailures int           `yaml:"maxConsecutiveFailures,omitempty"`
}

// NfLoadAnalytics configures NF_LOAD. Assigned gives the CPU and memory assigned to each
// instance of an NF type (Kubernetes quantities); without it nfCpuUsage/nfMemoryUsage are
// not provided (TS 23.288: "usage of assigned resources"). It is a budget the operator
// declares, standing in for the TS 28.552 assigned virtual resources, which TossiCore does not
// expose; a value above it is reported as is, above 100.
type NfLoadAnalytics struct {
	Assigned []AssignedResources `yaml:"assigned,omitempty"`
}

// AssignedResources are the resources assigned to each instance of NfType.
type AssignedResources struct {
	NfType string `yaml:"nfType"`
	Cpu    string `yaml:"cpu,omitempty"`
	Memory string `yaml:"memory,omitempty"`
}

// SliceLoadAnalytics configures SLICE_LOAD_LEVEL: the slices served and the capacity (PDU
// sessions) that is load level 100 (TS 23.288 defines no scale). The NWDAF
// subscribes at each SMF once per slice (PDU_SES_EST/REL filtered by S-NSSAI, with an
// immediate report), with RequestedExpiry, renewed before it ends; the active-session count
// is sampled every SampleInterval.
type SliceLoadAnalytics struct {
	Slices          []SliceCapacity `yaml:"slices,omitempty"`
	RequestedExpiry time.Duration   `yaml:"requestedExpiry,omitempty"`
	SampleInterval  time.Duration   `yaml:"sampleInterval,omitempty"`
}

// SliceCapacity is one slice served by SLICE_LOAD_LEVEL.
type SliceCapacity struct {
	Sst      int    `yaml:"sst"`
	Sd       string `yaml:"sd,omitempty"`
	Capacity int    `yaml:"capacity"`
}

// Workload maps the pods whose labelKey label is App to an NF type. Service is the name the
// NF registers in the NRF (App when empty), used to find its NF instance ID.
type Workload struct {
	App     string `yaml:"app"`
	NfType  string `yaml:"nfType"`
	Service string `yaml:"service,omitempty"`
}

type Retry struct {
	Initial          time.Duration `yaml:"initial,omitempty"`
	Max              time.Duration `yaml:"max,omitempty"`
	UnsupportedRetry time.Duration `yaml:"unsupportedRetry,omitempty"`
}

type AmfEvent struct {
	Type          string `yaml:"type"`
	ImmediateFlag bool   `yaml:"immediateFlag,omitempty"`
	// Snssai is the area of a UES_IN_AREA_REPORT event, which it requires: the number of UEs
	// registered on that slice (counts only, no UE identifier). Not allowed for other events.
	Snssai *EventSnssai `yaml:"snssai,omitempty"`
	// Tai, instead of Snssai, makes the area a tracking area list of that one TAI: the number of
	// UEs registered in the tracking area (NETWORK_PERFORMANCE NUM_OF_UE; counts only).
	Tai *EventTai `yaml:"tai,omitempty"`
	// LocationFilters is the locationFilterList of a LOCATION_REPORT event (TS 29.518
	// LocationFilter): the granularity of the location changes reported. Only [CELL_ID] is
	// accepted: ABNORMAL_BEHAVIOUR (ping-pong across cells) needs the cell and nothing more.
	LocationFilters []string `yaml:"locationFilters,omitempty"`
}

// EventTai is a TAI (TS 29.571 Tai): MCC (3 digits), MNC (2 or 3), TAC (4 or 6 hexadecimal).
type EventTai struct {
	Mcc string `yaml:"mcc"`
	Mnc string `yaml:"mnc"`
	Tac string `yaml:"tac"`
}

// EventSnssai is an S-NSSAI (TS 29.571 Snssai).
type EventSnssai struct {
	Sst int    `yaml:"sst"`
	Sd  string `yaml:"sd,omitempty"`
}

type AmfCollection struct {
	Enabled         *bool         `yaml:"enabled,omitempty"`
	Events          []AmfEvent    `yaml:"events,omitempty"`
	AnyUe           *bool         `yaml:"anyUe,omitempty"`
	Trigger         string        `yaml:"trigger,omitempty"`
	RequestedExpiry time.Duration `yaml:"requestedExpiry,omitempty"`
	// UesInAreaRetention is how long the per-slice UE counts of UES_IN_AREA_REPORT are kept in
	// memory (aggregates only; default one hour, like the other in-memory sample windows).
	UesInAreaRetention time.Duration `yaml:"uesInAreaRetention,omitempty"`
}

type SmfCollection struct {
	Enabled         *bool         `yaml:"enabled,omitempty"`
	Events          []string      `yaml:"events,omitempty"`
	AnyUe           *bool         `yaml:"anyUe,omitempty"`
	ImmediateReport bool          `yaml:"immediateReport,omitempty"`
	RequestedExpiry time.Duration `yaml:"requestedExpiry,omitempty"`
}

// UpfCollection is dataCollection.upf: the user-plane usage of the UPFs that offer
// Nupf_EventExposure (nupf-ee; the UPF fork), USER_DATA_USAGE_MEASURES per PDU session, any UE,
// every reportingPeriod, aggregated per S-NSSAI in memory (analytics/upusage). Off by default;
// it needs UPF in nrf.statusSubscriptionNfTypes.
type UpfCollection struct {
	Enabled *bool `yaml:"enabled,omitempty"`
	// ReportingPeriod is the repPeriod of the PERIODIC reports (default 30s, at least 10s, whole
	// seconds).
	ReportingPeriod time.Duration `yaml:"reportingPeriod,omitempty"`
	RequestedExpiry time.Duration `yaml:"requestedExpiry,omitempty"`
}

// StaticProducer lets tests point the NWDAF at an event exposure producer (for example
// a test double of the AMF or SMF) without registering that producer in a shared NRF.
type StaticProducer struct {
	NfType       string `yaml:"nfType"`
	NfInstanceId string `yaml:"nfInstanceId"`
	ApiRoot      string `yaml:"apiRoot"`
}

// Liveness configures the /healthz watchdog.
type Liveness struct {
	// WatchdogTimeout is the floor of a loop's silence limit: a process loop that has not
	// beaten for max(watchdogTimeout, 3 × the wait it announced) makes /healthz fail.
	WatchdogTimeout time.Duration `yaml:"watchdogTimeout,omitempty"`
}

type Readiness struct {
	RequireNrfRegistration *bool `yaml:"requireNrfRegistration,omitempty"`
	NrfLossTolerance       int   `yaml:"nrfLossTolerance,omitempty"`
	// MongoLossTolerance is how long readiness stays true without a successful MongoDB
	// round trip, so that a replica-set election does not take the NWDAF out of service.
	MongoLossTolerance time.Duration `yaml:"mongoLossTolerance,omitempty"`
}

func (c *Config) GetVersion() string {
	if c.Info != nil {
		return c.Info.Version
	}
	return ""
}

// MLModelMonitorProvided reports whether the NWDAF provides Nnwdaf_MLModelMonitor: analytics
// with predictions from an MTLF. The router serves it and the NRF profile advertises it under the
// same condition (TS 23.288 V18.13.0 clause 6.2E.3.3: the NWDAF containing AnLF is the producer,
// the NWDAF containing MTLF its consumer).
func MLModelMonitorProvided(c *Configuration) bool {
	if c == nil || c.Analytics == nil {
		return false
	}
	a := c.Analytics
	p := a.Prediction
	return len(a.Engines) > 0 && p != nil && BoolValue(p.Enabled) && p.Mtlf != nil && p.Mtlf.ApiRoot != ""
}

// AbnormalAnalytics configures ABNORMAL_BEHAVIOUR (analytics/abnormal, analytics/ueprivate):
// Window is the length of the fixed, aligned windows a UE is followed in (default 15m, at least
// 5m, at most 1h: the lifetime of a pseudonym); PingPongReturns is the number
// of changes back to the previous cell within one window that makes a UE ping-pong (default 2,
// at least 2). Both are configuration, never request parameters.
type AbnormalAnalytics struct {
	Window          time.Duration `yaml:"window,omitempty"`
	PingPongReturns int           `yaml:"pingPongReturns,omitempty"`
	// TooFrequent enables the limited TOO_FREQUENT_SERVICE_ACCESS (successful PDU session
	// establishments per DNN against the consumer's periodicTime; subscriptions only). Off by
	// default; no feature names it. It releases nothing until both release checks pass (the SMF
	// reconciliation is unverified, so today nothing is released), and even then it reports
	// nothing: the mandatory traffic volume has no valid source.
	TooFrequent *TooFrequentAnalytics `yaml:"tooFrequent,omitempty"`
}

// TooFrequentAnalytics configures it: Grace is how long after its end a window still accepts late
// establishments (default 2m, below the window length); Tolerance is the fraction below the
// periodicTime that makes two establishments "too close" (default 0: closer than periodicTime);
// both are configuration, never request parameters.
type TooFrequentAnalytics struct {
	Enabled   *bool         `yaml:"enabled,omitempty"`
	Grace     time.Duration `yaml:"grace,omitempty"`
	Tolerance float64       `yaml:"tolerance,omitempty"`
}
