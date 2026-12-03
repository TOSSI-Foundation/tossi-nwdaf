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
// (e.g. the AMF's factory package). registerIPv4 may hold an IPv4 address, a fully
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
	// NotificationWriteConcern is no longer supported (raw notifications are not stored,
	// D-ALL-7 P1); it is read only to refuse a configuration that still sets it.
	NotificationWriteConcern string `yaml:"notificationWriteConcern,omitempty"`
}

type DataCollection struct {
	StartDelay            time.Duration `yaml:"startDelay,omitempty"`
	UnsubscribeOnShutdown *bool         `yaml:"unsubscribeOnShutdown,omitempty"`
	// NotificationRetention is no longer supported (raw notifications are not stored,
	// D-ALL-7 P1); it is read only to refuse a configuration that still sets it.
	NotificationRetention time.Duration    `yaml:"notificationRetention,omitempty"`
	Retry                 *Retry           `yaml:"retry,omitempty"`
	RenewBeforeFraction   float64          `yaml:"renewBeforeFraction,omitempty"`
	Amf                   *AmfCollection   `yaml:"amf,omitempty"`
	Smf                   *SmfCollection   `yaml:"smf,omitempty"`
	Upf                   *UpfCollection   `yaml:"upf,omitempty"`
	StaticProducers       []StaticProducer `yaml:"staticProducers,omitempty"`
	ResourceMetrics       *ResourceMetrics `yaml:"resourceMetrics,omitempty"`
	NrfLoad               *NrfLoad         `yaml:"nrfLoad,omitempty"`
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
	// registered on that slice (stage 4; counts only, D-ALL-7 P1). Not allowed for other events.
	Snssai *EventSnssai `yaml:"snssai,omitempty"`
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
