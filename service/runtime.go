// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package service

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/abnormal"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/anomaly"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/netperf"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/nfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/series"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sessionrecon"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/upusage"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/callback"
	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/corekpi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/kubemetrics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/ranpm"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	storemongo "github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/mongo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/tossi-nwdaf/metrics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodel"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodelmonitor"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfregistration"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfstatus"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/gin-gonic/gin"
	"github.com/TOSSI-Foundation/Tossi-libs/util/http2_util"
	dto "github.com/prometheus/client_model/go"
)

const (
	// upusageGrace is added to two reporting periods before a UPF's usage period stops counting
	// in the per-slice rates; upusageSweep is how often stale periods are dropped.
	upusageGrace = 10 * time.Second
	upusageSweep = 10 * time.Second
	// readHeaderTimeout bounds slow request headers; util/http2_util sets none.
	readHeaderTimeout = 10 * time.Second
	// metricsShutdownTimeout bounds the metrics listener's shutdown, which runs after the
	// SBI drain so that /readyz keeps answering 503 while requests finish.
	metricsShutdownTimeout = 2 * time.Second
	// apiVersion is the URI version of both Nnwdaf APIs served (TS 29.520: v1).
	apiVersion = "v1"
	// deregisterTimeout bounds NFDeregister during shutdown (it also stays within the
	// shutdown grace period).
	deregisterTimeout = 5 * time.Second
	// storeCloseTimeout bounds closing the store during shutdown.
	storeCloseTimeout = storemongo.DefaultShutdownTimeout
	// unsubscribeTimeout bounds deleting the NRF status subscriptions during shutdown.
	unsubscribeTimeout = 5 * time.Second
	// readyPoll is how often the start of data collection checks for the first readiness.
	readyPoll = 200 * time.Millisecond
)

// The loops the liveness watchdog follows.
const (
	loopRegistration   = "nrf-registration"
	loopNFStatus       = "nf-status"
	loopDataCollection = "data-collection"
	loopResourceMetric = "resource-metrics"
	loopAnalytics      = "analytics-subscriptions"
	loopSliceLoad      = "slice-load"
)

// Runtime owns the NWDAF's listeners: the SBI server, with the Nnwdaf and callback routes,
// and the metrics/health server (plus the optional profiling server).
type Runtime struct {
	cfg     *factory.Configuration
	Metrics *metrics.Metrics
	Health  *metrics.Health
	engine  *gin.Engine

	sbiSrv, metricsSrv, debugSrv *http.Server
	sbiLn, metricsLn, debugLn    net.Listener
	serving                      atomic.Bool
	errs                         chan error

	registrar     *nfregistration.Registrar
	stopRegistrar context.CancelFunc

	// Inventory holds the producer NF instances; nfStatus keeps it current.
	Inventory *nfctx.Inventory
	nfStatus  *nfstatus.Manager
	// DataCollection keeps the AMF and SMF Event Exposure subscriptions.
	DataCollection *datacollection.Manager
	// UeCounts keeps the number of UEs per slice from AMF UES_IN_AREA_REPORTs; nil when no
	// such event is configured (dataCollection.amf.events with snssai).
	UeCounts *uecount.Counter
	// UeFrequency holds the per-window establishment state of the limited
	// TOO_FREQUENT_SERVICE_ACCESS (analytics.abnormal.tooFrequent), nil when it is off.
	UeFrequency *ueprivate.Frequency
	// SessionRecon reconciles UeFrequency's windows with the SMF's PDU_SES_EST event counter
	// (release check 2), read from the core KPI scrapes; nil when UeFrequency is.
	SessionRecon *sessionrecon.Reconciler
	// UeWindows joins the cell changes of one UE within a window under a per-window pseudonym
	// (ABNORMAL_BEHAVIOUR); nil without a LOCATION_REPORT event.
	UeWindows *ueprivate.Windows
	// History writes the one-minute historical aggregates (analytics.history); nil when off.
	History *series.Aggregator
	// Predictor makes the predictions from the history (analytics.prediction); nil when off.
	Predictor *forecast.Predictor
	// Accuracy judges the predictions and gives their confidence; nil when predictions are off.
	Accuracy *accuracy.Monitor
	// Models are the models the MTLF provisions (analytics.prediction.mtlf); nil without one.
	Models *mlmodel.Client
	// MLMonitor is Nnwdaf_MLModelMonitor (the accuracy of the provisioned models); nil without
	// an MTLF.
	MLMonitor *mlmodelmonitor.Service
	// UserPlane aggregates the UPFs' user-plane usage per slice; nil unless dataCollection.upf
	// is enabled.
	UserPlane      *upusage.Aggregator
	stopCollection context.CancelFunc
	collecting     chan struct{} // closed when data collection has stopped (or never started)

	// ResourceMetrics samples NF CPU and memory from metrics.k8s.io; nil when
	// dataCollection.resourceMetrics.enabled is false.
	ResourceMetrics *kubemetrics.Sampler
	// Anomaly scores the history points (non-standard extension); nil when disabled.
	Anomaly *anomaly.Detector
	// RanPM polls the RAN PM adapter; nil when disabled.
	RanPM *ranpm.Collector
	// CoreKPI scrapes the TossiCore NF Prometheus endpoints; nil when disabled.
	CoreKPI *corekpi.Collector
	// NRFLoad keeps the load producers report to the NRF; nil when
	// dataCollection.nrfLoad.enabled is false.
	NRFLoad *nrfload.Store

	// Engines and AnalyticsSubs are the analytics (analytics.engines); nil when none
	// is configured.
	Engines       *analytics.Set
	AnalyticsSubs *subscriptions.Manager
	stopAnalytics context.CancelFunc
	producer      *producer.Producer
	// SliceLoad is the SLICE_LOAD_LEVEL collector; nil unless that engine is configured.
	SliceLoad *sliceload.Collector

	// Store is the NWDAF's persistent state (MongoDB, or memory when mongodb.enabled is
	// false); mongoStore is set for MongoDB, for readiness.
	Store      store.Store
	mongoStore *storemongo.Store

	shutdownOnce sync.Once
	shutdownErr  error
}

// NewRuntime prepares the servers for a validated configuration without listening yet.
func NewRuntime(cfg *factory.Configuration, version string) (*Runtime, error) {
	if os.Getenv(gin.EnvGinMode) == "" {
		gin.SetMode(gin.ReleaseMode)
	}
	r := &Runtime{
		cfg:     cfg,
		Metrics: metrics.New(version),
		Health:  metrics.NewHealth(),
		errs:    make(chan error, 3),
	}
	if cfg.Liveness != nil {
		r.Health.SetWatchdog(cfg.Liveness.WatchdogTimeout, nil)
	}

	apis := make([]sbi.API, 0, len(cfg.ServiceNameList)+1)
	for _, name := range cfg.ServiceNameList {
		apis = append(apis, sbi.API{Name: name, Versions: []string{apiVersion}})
	}
	// The NWDAF-chosen callback API.
	apis = append(apis, sbi.API{Name: callback.API, Versions: []string{callback.Version}})
	if mlMonitorProvided(cfg) {
		apis = append(apis, sbi.API{Name: mlmodelmonitor.API, Versions: []string{mlmodelmonitor.Version}})
	}
	r.engine = sbi.NewEngine(sbi.Options{
		APIs:                apis,
		MaxRequestBodyBytes: cfg.Sbi.MaxRequestBodyBytes,
		Recorder:            r.Metrics,
	})

	// SSLKEYLOGFILE is honoured as in the TossiCore NFs (a debugging aid, off by default).
	sslKeyLog := os.Getenv("SSLKEYLOGFILE")
	srv, err := http2_util.NewServer(net.JoinHostPort(cfg.ResolvedBindingAddr, strconv.Itoa(cfg.Sbi.Port)), sslKeyLog, r.engine)
	if srv == nil {
		return nil, fmt.Errorf("create SBI server: %w", err)
	}
	if err != nil {
		logger.InitLog.Warnf("SBI server: %v", err)
	}
	srv.ReadHeaderTimeout = readHeaderTimeout
	if cfg.Sbi.Scheme == "https" {
		if srv.TLSConfig == nil {
			srv.TLSConfig = &tls.Config{}
		}
		srv.TLSConfig.MinVersion = tls.VersionTLS12
		if srv.TLSConfig.KeyLogWriter != nil {
			logger.InitLog.Warnf("TLS key logging is enabled (SSLKEYLOGFILE=%s): SBI traffic is "+
				"decryptable by anyone who can read this file", sslKeyLog)
		}
	}
	r.sbiSrv = srv

	r.metricsSrv = &http.Server{
		Addr:              ":" + strconv.Itoa(cfg.MetricsPort),
		Handler:           metrics.NewMux(r.Metrics, r.Health),
		ReadHeaderTimeout: readHeaderTimeout,
	}
	if cfg.DebugProfilePort != 0 {
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		// Loopback only: reach it with "kubectl port-forward".
		r.debugSrv = &http.Server{
			Addr:              net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.DebugProfilePort)),
			Handler:           mux,
			ReadHeaderTimeout: readHeaderTimeout,
		}
	}

	r.Health.AddReadinessCheck("sbi", func() (bool, string) {
		if r.serving.Load() {
			return true, ""
		}
		return false, "SBI listener not started"
	})

	// NRF registration.
	sbiClient, err := client.New(client.Options{
		Timeout:   cfg.SbiClient.Timeout,
		H2C:       factory.BoolValue(cfg.SbiClient.H2c),
		CAFile:    cfg.SbiClient.CaFile,
		CertFile:  cfg.SbiClient.CertFile,
		KeyFile:   cfg.SbiClient.KeyFile,
		CertHosts: clientCertHosts(cfg),
		Recorder:  r.Metrics,
	})
	if err != nil {
		return nil, err
	}
	r.registrar = nfregistration.New(consumer.NewNRF(cfg.NrfUri, sbiClient), nfregistration.Options{
		Profile:             consumer.BuildNFProfile(cfg),
		PatchNwdafInfo:      factory.BoolValue(cfg.Nrf.PatchNwdafInfoAfterRegister),
		RetryInterval:       cfg.Nrf.RegistrationRetry,
		LossTolerance:       cfg.Readiness.NrfLossTolerance,
		RequireRegistration: factory.BoolValue(cfg.Readiness.RequireNrfRegistration),
		Observer:            r.Metrics,
		Deviations:          r.Metrics,
		Heartbeat:           func(d time.Duration) { r.Health.Beat(loopRegistration, d) },
	})
	r.Health.AddReadinessCheck("nrf", r.registrar.Ready)

	// Producer inventory: discovery, NFStatusNotify and, only if
	// nrf.statusSubscriptions is true, NRF status subscriptions. The
	// callback route is registered in both modes: it costs nothing, and it answers a
	// notification sent to a subscription left by an earlier NWDAF on the same address.
	r.Inventory = nfctx.NewInventory()
	var loadObserver func(gen.NrfDiscNFProfile)
	var discoveryObserver func(string, []gen.NrfDiscNFProfile)
	var loadNfTypes []gen.NFType
	if nl := cfg.DataCollection.NrfLoad; factory.BoolValue(nl.Enabled) {
		r.NRFLoad = nrfload.New(nl.Retention, nil, r.Metrics)
		loadObserver, discoveryObserver = r.NRFLoad.Observe, r.NRFLoad.ObserveDiscovery
		loadNfTypes = nfTypes(nl.NfTypes)
	}
	r.nfStatus = nfstatus.New(nfstatus.Options{
		NRF:                  consumer.NewNRF(cfg.NrfUri, sbiClient),
		Inventory:            r.Inventory,
		NfTypes:              nfTypes(cfg.Nrf.StatusSubscriptionNfTypes),
		LoadNfTypes:          loadNfTypes,
		StatusSubscriptions:  factory.BoolValue(cfg.Nrf.StatusSubscriptions),
		NotifyURI:            callbackURI(cfg, cfg.Sbi.Port, callback.NFStatusNotifyPath),
		NfInstanceID:         cfg.ResolvedNfInstanceId,
		ReconcileInterval:    cfg.Nrf.ReconcileInterval,
		RetryInterval:        cfg.Nrf.RegistrationRetry,
		Static:               staticProducers(cfg),
		SubscriptionValidity: nfstatus.DefaultSubscriptionValidity,
		Deviations:           r.Metrics,
		Heartbeat:            func(d time.Duration) { r.Health.Beat(loopNFStatus, d) },
		LoadObserver:         loadObserver,
		DiscoveryObserver:    discoveryObserver,
	})
	sbi.Group(r.engine, callback.API, callback.Version).POST(callback.NFStatusNotifyPath, callback.NFStatusNotify(r.nfStatus))
	r.collecting = make(chan struct{})

	// The store last: Open starts its connection manager, which Shutdown stops.
	if r.Store, r.mongoStore, err = openStore(cfg, r.Metrics); err != nil {
		return nil, err
	}
	r.Health.AddReadinessCheck("store", r.storeReady)

	// Southbound Event Exposure: one subscription at every AMF and SMF of the inventory,
	// notifications on the NWDAF-chosen callbacks, one route per producer kind of the catalogue
	// (internal/eekind).
	if h := cfg.Analytics.History; h != nil && factory.BoolValue(h.Enabled) {
		r.History = series.New(series.Options{
			Store: r.Store.History(), Interval: h.Interval, Delay: h.Delay,
			NRF: nrfSource(r.NRFLoad), Recorder: r.Metrics,
		})
	}
	r.DataCollection = datacollection.New(dataCollectionOptions(cfg, r, sbiClient))
	cb := sbi.Group(r.engine, callback.API, callback.Version)
	callback.RegisterEventExposure(cb, r.DataCollection)

	if rm := cfg.DataCollection.ResourceMetrics; factory.BoolValue(rm.Enabled) {
		if r.ResourceMetrics, err = newResourceMetrics(rm, r); err != nil {
			return nil, err
		}
	}

	if ck := cfg.DataCollection.CoreKpi; factory.BoolValue(ck.Enabled) {
		if r.History == nil {
			logger.InitLog.Warnf("core KPI: dataCollection.coreKpi needs analytics.history; not started")
		} else {
			targets := make([]corekpi.Target, 0, len(ck.Targets))
			for _, t := range ck.Targets {
				targets = append(targets, corekpi.Target{Name: t.Name, NFType: t.NfType, URL: t.Url})
			}
			var tap func(corekpi.Target, time.Time, map[string]*dto.MetricFamily, bool)
			if r.UeFrequency != nil {
				r.SessionRecon = sessionrecon.New(sessionrecon.Options{Grace: r.UeFrequency.Grace()})
				tap = smfEventsTap(r.SessionRecon)
			}
			if r.CoreKPI, err = corekpi.New(corekpi.Options{
				Targets: targets, Interval: ck.Interval, Timeout: ck.Timeout,
				Bucket: cfg.Analytics.History.Interval, Recorder: r.Metrics, Tap: tap,
			}); err != nil {
				return nil, err
			}
			r.History.AddPointSource(r.CoreKPI)
		}
	}

	if rp := cfg.DataCollection.RanPm; rp != nil && factory.BoolValue(rp.Enabled) {
		if r.History == nil {
			logger.InitLog.Warnf("RAN PM: dataCollection.ranPm needs analytics.history; not started")
		} else {
			if r.RanPM, err = ranpm.NewCollector(ranpm.CollectorOptions{URL: rp.Url, Interval: rp.Interval}); err != nil {
				return nil, err
			}
			r.History.AddPointSource(r.RanPM)
			if r.Metrics != nil {
				col := r.RanPM
				r.Metrics.WatchRANPM(func() metrics.RANPMStats {
					s := col.Stats()
					return metrics.RANPMStats{
						Polls: s.Polls, PollFailures: s.PollFailures, Points: s.Points,
						Invalid: s.Invalid, UnknownValues: s.UnknownValues, GuardDropped: s.GuardDropped,
					}
				})
			}
			logger.InitLog.Infof("RAN PM: polling %s (series %s)", rp.Url, store.SeriesRANCell)
		}
	}
	if an := cfg.Analytics.Anomaly; an != nil && factory.BoolValue(an.Enabled) && r.History != nil {
		series := an.Series
		if len(series) == 0 {
			series = []string{store.SeriesCoreKPI, store.SeriesCoreSliceKPI, store.SeriesCoreCause}
		}
		tolerance := anomaly.DefaultPhaseTolerance
		if an.PhaseTolerance != nil {
			tolerance = *an.PhaseTolerance
		}
		r.Anomaly = anomaly.New(anomaly.Options{
			Series: series, Window: an.Window, MinPoints: an.MinPoints,
			Threshold: an.Threshold, MinScale: an.MinScale, RelScale: an.RelScale, Values: an.Values,
			Mode: an.Mode, SeasonDays: an.SeasonDays, MinSeasons: an.MinSeasons, PhaseTolerance: tolerance,
			Publisher: r.Metrics, Store: r.Store.History(),
		})
		r.History.AddWriteObserver(r.Anomaly)
		mode := an.Mode
		if mode == "" {
			mode = anomaly.ModeWindow
		}
		logger.InitLog.Infof("anomaly (non-standard): scoring %v (mode %s); scores on /metrics and in the log only", series, mode)
	}

	// The Nnwdaf services in serviceNameList. Without analytics engines
	// (analytics.engines empty) they validate requests and reject them; with engines they
	// serve those analytics.
	if r.producer, err = r.newProducer(cfg, sbiClient); err != nil {
		return nil, err
	}
	if r.Models != nil {
		sbi.Group(r.engine, callback.API, callback.Version).POST(callback.MLModelNotifyPath, callback.MLModelNotify(r.Models))
	}
	if r.Models != nil && r.Accuracy != nil && mlMonitorProvided(cfg) {
		// Nnwdaf_MLModelMonitor: the MTLF subscribes to the accuracy of the models it provided.
		r.MLMonitor = mlmodelmonitor.New(mlmodelmonitor.Options{
			Models: r.Models, Accuracy: r.Accuracy, Notifier: mlmodelmonitor.HTTPNotifier{Client: sbiClient},
			MinEvaluated: cfg.Analytics.Prediction.MinEvaluated,
			Root: cfg.Sbi.Scheme + "://" + net.JoinHostPort(cfg.ResolvedRegisterAddr, strconv.Itoa(cfg.Sbi.Port)) + "/" +
				mlmodelmonitor.API + "/" + mlmodelmonitor.Version,
		})
		mlmodelmonitor.AddRoutes(sbi.Group(r.engine, mlmodelmonitor.API, mlmodelmonitor.Version), r.MLMonitor)
		logger.InitLog.Infof("ML model monitoring (Nnwdaf_MLModelMonitor) provided to the MTLF")
	}
	if r.History != nil {
		r.History.SetSources(r.historySources())
		if r.UeCounts != nil {
			var keys []string
			for _, t := range configuredTAIs(cfg) {
				keys = append(keys, uecount.TAIKey(t))
			}
			r.History.SetTASources(r.UeCounts, keys)
		}
		logger.InitLog.Infof("history: %s aggregates kept %s (collection agg_series)", cfg.Analytics.History.Interval, cfg.Analytics.History.Retention)
	}
	var sliceSink callback.SliceSink // a nil *Collector must not become a non-nil interface
	if r.SliceLoad != nil {
		sliceSink = r.SliceLoad
	}
	cb.POST(callback.SMFSliceEventsPath, callback.SMFSliceEventNotify(sliceSink))
	for _, api := range apis {
		g := sbi.Group(r.engine, api.Name, apiVersion)
		switch api.Name {
		case eventssubscription.API:
			eventssubscription.AddRoutes(g, r.producer)
		case analyticsinfo.API:
			analyticsinfo.AddRoutes(g, r.producer)
		}
	}
	return r, nil
}

// clientCertHosts are the authorities that receive the SBI client certificate: the MTLF's https
// apiRoot and sbiClient.clientCertHosts; none without a client certificate. (The configuration
// check refuses a certificate without an https MTLF apiRoot.)
func clientCertHosts(cfg *factory.Configuration) []string {
	if cfg.SbiClient == nil || cfg.SbiClient.CertFile == "" {
		return nil
	}
	var hosts []string
	if a := cfg.Analytics; a != nil && a.Prediction != nil && a.Prediction.Mtlf != nil {
		if h, err := client.HTTPSAuthority(a.Prediction.Mtlf.ApiRoot); err == nil {
			hosts = append(hosts, h)
		}
	}
	return append(hosts, cfg.SbiClient.ClientCertHosts...)
}

// registerAt is the MTLF at which the installed models are registered
// (Nnwdaf_MLModelMonitor_Register): its apiRoot when this NWDAF serves Nnwdaf_MLModelMonitor
// (it then monitors the models' accuracy), else none.
func registerAt(cfg *factory.Configuration) string {
	if !mlMonitorProvided(cfg) {
		return ""
	}
	return cfg.Analytics.Prediction.Mtlf.ApiRoot
}

// localJudge is the AnLF's own suspension rule for MTLF models: accuracy.Assess over the last
// LookWindow of the model's judged predictions (dependency-aware batch means), looked at once per
// LookEvery per model (the study's hourly looks: more looks would raise the false-alarm rate);
// prediction.disableBelow is the coverage floor (0: no coverage floor; the paired comparison with
// the baseline stays). A suspension is not permanent (mlmodel lifecycle: SUSPENDED).
func localJudge(acc *accuracy.Monitor, p *factory.Prediction, now func() time.Time) func(key, modelID string) (bool, string) {
	if acc == nil {
		return nil
	}
	floor := float64(p.DisableBelowPercent()) / 100
	var mu sync.Mutex
	last := map[string]time.Time{}
	return func(key, modelID string) (bool, string) {
		t := now()
		mu.Lock()
		if l, ok := last[key+"|"+modelID]; ok && t.Sub(l) < LookEvery {
			mu.Unlock()
			return false, ""
		}
		last[key+"|"+modelID] = t
		mu.Unlock()
		a := acc.Assess(key, modelID, t.Add(-LookWindow), t, floor)
		if !a.Suspend() {
			return false, ""
		}
		return true, describe(a, floor)
	}
}

// localReinstatable: the fresh shadow evidence since the suspension must show coverage at or
// above the floor and intervals not worse than the baseline's (both bounds, accuracy.Assess).
func localReinstatable(acc *accuracy.Monitor, p *factory.Prediction, now func() time.Time) func(key, modelID string, since time.Time) (bool, string) {
	if acc == nil {
		return nil
	}
	floor := float64(p.DisableBelowPercent()) / 100
	return func(key, modelID string, since time.Time) (bool, string) {
		a := acc.Assess(key, modelID, since, now(), floor)
		return a.Reinstatable(), describe(a, floor)
	}
}

// LookEvery and LookWindow: how often and over how much of the history a model is assessed.
const (
	LookEvery  = time.Hour
	LookWindow = 48 * time.Hour
)

func describe(a accuracy.Assessment, floor float64) string {
	return fmt.Sprintf("coverage %.2f (bounds %.2f..%.2f, floor %.2f), paired interval score %+.4f (bounds %+.4f..%+.4f), "+
		"%d judged, %d paired, %d batches of %d", a.Coverage, a.CoverageLo, a.CoverageHi, floor, a.DIS, a.DISLo, a.DISHi,
		a.N, a.PairedN, a.Batches, a.BatchLen)
}

// newProducer builds the Nnwdaf producer with the configured engines (analytics.engines)
// and, if any, the subscription manager.
func (r *Runtime) newProducer(cfg *factory.Configuration, c *client.Client) (*producer.Producer, error) {
	a := cfg.Analytics
	if len(a.Engines) == 0 {
		return producer.New(analytics.None{}), nil
	}
	if p := a.Prediction; factory.BoolValue(p.Enabled) {
		r.Accuracy = accuracy.New(accuracy.Options{
			History: r.Store.History(), Step: a.History.Interval, Tolerance: p.Tolerance, MinEvaluated: p.MinEvaluated,
			Settle: a.History.Interval + a.History.Delay + time.Minute, Recorder: r.Metrics, Store: r.Store.Accuracy(),
			Pending: r.Store.PendingPredictions(),
		})
		var models forecast.Models
		if p.Mtlf != nil && p.Mtlf.ApiRoot != "" {
			r.Models = mlmodel.New(mlmodel.Options{
				APIRoot: p.Mtlf.ApiRoot, HTTP: c, NotifURI: callbackURI(cfg, cfg.Sbi.Port, "/ml-model-notify/"+cfg.ResolvedNfInstanceId),
				CorrID: cfg.ResolvedNfInstanceId, NFTypes: predictionNFTypes(cfg), Slices: configuredSlices(a), TAIs: netPerfTAIs(cfg),
				Resubscribe: p.Mtlf.Resubscribe, Recorder: r.Metrics, Judge: localJudge(r.Accuracy, p, time.Now),
				Reinstatable: localReinstatable(r.Accuracy, p, time.Now), States: r.Store.ModelStates(),
				// TS 23.288 clause 6.2E.3.2: an AnLF able to monitor a model's accuracy registers
				// it at its MTLF while it uses it.
				RegisterAt: registerAt(cfg), ConsumerID: cfg.ResolvedNfInstanceId,
			})
			models = r.Models
			logger.InitLog.Infof("ML models from the MTLF at %s", p.Mtlf.ApiRoot)
		}
		r.Predictor = forecast.New(forecast.Options{
			History: r.Store.History(), Step: a.History.Interval, Lookback: p.Lookback, MaxHorizon: p.MaxHorizon,
			Confidence: r.Accuracy, Log: r.Accuracy, Models: models,
		})
		logger.InitLog.Infof("predictions: up to %s ahead, from %s of history", p.MaxHorizon, p.Lookback)
	}
	var engines []analytics.Engine
	for _, name := range a.Engines {
		switch name {
		case factory.EngineNFLoad:
			assigned := map[string]nfload.Assigned{}
			for _, x := range a.NfLoad.Assigned {
				var as nfload.Assigned
				for _, q := range []struct {
					v    string
					into *float64
				}{{x.Cpu, &as.CPUCores}, {x.Memory, &as.MemoryBytes}} {
					if q.v == "" {
						continue
					}
					v, err := factory.ParseQuantity(q.v) // validated at load; checked again
					if err != nil {
						return nil, fmt.Errorf("analytics.nfLoad.assigned %s: %w", x.NfType, err)
					}
					*q.into = v
				}
				assigned[x.NfType] = as
			}
			var res nfload.ResourceSource
			if r.ResourceMetrics != nil { // a nil *Sampler must not become a non-nil interface
				res = r.ResourceMetrics
			}
			e := nfload.New(r.NRFLoad, res, assigned)
			if r.Predictor != nil {
				e.WithPredictor(r.Predictor, time.Now)
			}
			engines = append(engines, e)
		case factory.EngineSliceLoad, factory.EngineNsiLoad:
			// One slice collector serves both slice analytics.
			if r.SliceLoad == nil {
				var slices []sliceload.Slice
				for _, s := range a.SliceLoad.Slices {
					snssai := gen.Snssai{Sst: s.Sst}
					if s.Sd != "" {
						sd := strings.ToLower(s.Sd)
						snssai.Sd = &sd
					}
					slices = append(slices, sliceload.Slice{Snssai: snssai, Capacity: s.Capacity})
				}
				r.SliceLoad = sliceload.New(sliceload.Options{
					Slices: slices, Producers: r.Inventory, SMF: consumer.NewEventExposure(c),
					NfInstanceID: cfg.ResolvedNfInstanceId, CallbackRoot: callbackURI(cfg, cfg.Sbi.Port, ""),
					RequestedExpiry: a.SliceLoad.RequestedExpiry, SampleInterval: a.SliceLoad.SampleInterval,
					Recorder: r.Metrics, Heartbeat: func(d time.Duration) { r.Health.Beat(loopSliceLoad, d) },
				})
			}
			if name == factory.EngineSliceLoad {
				e := sliceload.NewEngine(r.SliceLoad)
				if r.Predictor != nil {
					e.WithPredictor(r.Predictor) // the NSI_LOAD_LEVEL session model (sliceload/predict.go)
				}
				engines = append(engines, e)
			} else {
				e := sliceload.NewNsiEngine(r.SliceLoad)
				if r.UeCounts != nil {
					e.WithUEs(ueSamples{r.UeCounts})
				}
				if r.Predictor != nil {
					e.WithPredictor(r.Predictor)
				}
				engines = append(engines, e)
			}
		}
	}
	if slices.Contains(a.Engines, factory.EngineNetworkPerformance) {
		var src netperf.Source
		if r.UeCounts != nil {
			src = r.UeCounts
		}
		e := netperf.New(src, configuredTAIs(cfg))
		if r.Predictor != nil {
			e.WithPredictor(r.Predictor)
		}
		if np := a.NetworkPerformance; np != nil && len(np.RanNodes) > 0 && r.RanPM != nil {
			var nodes []netperf.RANNode
			for _, n := range np.RanNodes {
				nodes = append(nodes, netperf.RANNode{Name: n.Name, Tai: taiOf(n.Tai), Cells: n.Cells, CUCP: n.Cucp})
			}
			e.WithRAN(r.Store.History(), nodes)
			logger.InitLog.Infof("NETWORK_PERFORMANCE: RAN types for %d gNBs (ran_cell history)", len(nodes))
		}
		engines = append(engines, e)
	}
	if slices.Contains(a.Engines, factory.EngineAbnormal) && r.UeWindows != nil {
		e := abnormal.New(r.UeWindows)
		logger.InitLog.Infof("ABNORMAL_BEHAVIOUR: PING_PONG_ACROSS_CELLS, any UE, %s windows, k=%d", r.UeWindows.Step(), ueprivate.K)
		if r.UeFrequency != nil {
			e.WithFrequency(r.UeFrequency)
			logger.InitLog.Infof("ABNORMAL_BEHAVIOUR: TOO_FREQUENT_SERVICE_ACCESS, limited (PDU session establishments per DNN, "+
				"subscriptions only), %s windows, k=%d; nothing is released while the reconciliation is unverified, "+
				"and nothing is reported without a volume source", r.UeFrequency.Step(), ueprivate.K)
		}
		engines = append(engines, e)
	}
	r.Engines = analytics.NewSet(engines...)
	var tally accuracy.Tallier // nil without the accuracy monitor (no typed nil)
	if r.Accuracy != nil {
		tally = r.Accuracy
	}
	r.AnalyticsSubs = subscriptions.New(subscriptions.Options{
		Store: r.Store.NBSubscriptions(), Engines: r.Engines, Notifier: subscriptions.HTTPNotifier{Client: c},
		EvaluationInterval: a.EvaluationInterval, ThresholdWindow: a.ThresholdWindow, ImmediateWindow: a.ImmediateWindow,
		MinPeriod: a.MinRepetitionPeriod, NotifyTimeout: a.Notification.Timeout, NotifyAttempts: a.Notification.Attempts,
		MaxConsecutiveFailures: a.Notification.MaxConsecutiveFailures, StoreTimeout: cfg.Mongodb.OperationTimeout,
		Recorder: r.Metrics, Heartbeat: func(d time.Duration) { r.Health.Beat(loopAnalytics, d) }, Accuracy: tally,
	})
	logger.InitLog.Infof("analytics provided: %v (events %v, event-ids %v)", a.Engines, r.Engines.Events(), r.Engines.EventIDs())
	return producer.NewWithEngines(producer.Options{
		Engines: r.Engines, Subscriptions: r.AnalyticsSubs, Recorder: r.Metrics,
		SubscriptionsURI: subscriptionsURI(cfg, cfg.Sbi.Port),
		DefaultWindow:    a.DefaultWindow, InstantTolerance: a.InstantTolerance, Accuracy: tally,
	}), nil
}

// subscriptionsURI is the absolute URI of the Nnwdaf_EventsSubscription collection.
func subscriptionsURI(cfg *factory.Configuration, port int) string {
	authority := net.JoinHostPort(cfg.ResolvedRegisterAddr, strconv.Itoa(port))
	return cfg.Sbi.Scheme + "://" + authority + "/" + eventssubscription.API + "/" + eventssubscription.Version +
		eventssubscription.SubscriptionsPath
}

// newResourceMetrics builds the metrics.k8s.io sampler. The API server and the namespace
// default to the pod's own (in-cluster) ones.
func newResourceMetrics(rm *factory.ResourceMetrics, r *Runtime) (*kubemetrics.Sampler, error) {
	server, namespace := rm.ApiServer, rm.Namespace
	var err error
	if server == "" {
		if server, err = kubemetrics.InClusterServer(); err != nil {
			return nil, fmt.Errorf("dataCollection.resourceMetrics: %w (set apiServer outside a pod)", err)
		}
	}
	if namespace == "" {
		if namespace, err = kubemetrics.InClusterNamespace(kubemetrics.DefaultNamespaceFile); err != nil {
			return nil, fmt.Errorf("dataCollection.resourceMetrics: %w (set namespace outside a pod)", err)
		}
	}
	c, err := kubemetrics.NewClient(kubemetrics.ClientOptions{
		Server: server, Namespace: namespace, TokenFile: rm.TokenFile, CAFile: rm.CaFile, Timeout: rm.Timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("dataCollection.resourceMetrics: %w", err)
	}
	workloads := make([]kubemetrics.Workload, 0, len(rm.Workloads))
	for _, w := range rm.Workloads {
		workloads = append(workloads, kubemetrics.Workload{App: w.App, NFType: w.NfType, Service: w.Service})
	}
	return kubemetrics.New(kubemetrics.Options{
		Lister: c, Resolver: r.Inventory, Workloads: workloads, LabelKey: rm.LabelKey,
		Interval: rm.Interval, Timeout: rm.Timeout, Retention: rm.Retention, StaleAfter: rm.StaleAfter,
		Recorder:  r.Metrics,
		Heartbeat: func(d time.Duration) { r.Health.Beat(loopResourceMetric, d) },
	}), nil
}

// dataCollectionOptions maps dataCollection to the manager's options.
func dataCollectionOptions(cfg *factory.Configuration, r *Runtime, c *client.Client) datacollection.Options {
	d := cfg.DataCollection
	o := datacollection.Options{
		Store:                 r.Store,
		Inventory:             r.Inventory,
		AwaitDiscovery:        true,
		EE:                    consumer.NewEventExposure(c),
		NfInstanceID:          cfg.ResolvedNfInstanceId,
		CallbackRoot:          callbackURI(cfg, cfg.Sbi.Port, ""),
		RenewBeforeFraction:   d.RenewBeforeFraction,
		UnsubscribeOnShutdown: factory.BoolValue(d.UnsubscribeOnShutdown),
		Recorder:              r.Metrics,
		Heartbeat:             func(d time.Duration) { r.Health.Beat(loopDataCollection, d) },
	}
	if r.History != nil {
		o.Recorder = historyRecorder{r.Metrics, r.History}
	}
	if d.Retry != nil {
		o.RetryInitial, o.RetryMax, o.RetryUnsupported = d.Retry.Initial, d.Retry.Max, d.Retry.UnsupportedRetry
	}
	if a := d.Amf; a != nil {
		o.AMF = datacollection.AMFConfig{
			Enabled: factory.BoolValue(a.Enabled), AnyUE: factory.BoolValue(a.AnyUe),
			Trigger: gen.AmfEventTrigger(a.Trigger), RequestedExpiry: a.RequestedExpiry,
		}
		for _, ev := range a.Events {
			flag := ev.ImmediateFlag
			event := gen.AmfEvent{Type: gen.AmfEventType(ev.Type), ImmediateFlag: &flag}
			if ev.Snssai != nil {
				// The UES_IN_AREA_REPORT area: one S-NSSAI (TS 29.518 AmfEventArea sNssai).
				slice := gen.Snssai{Sst: ev.Snssai.Sst}
				if ev.Snssai.Sd != "" {
					sd := ev.Snssai.Sd
					slice.Sd = &sd
				}
				event.AreaList = &[]gen.AmfEventArea{{SNssai: &slice}}
				if r.UeCounts == nil {
					r.UeCounts = uecount.New(a.UesInAreaRetention, nil, r.Metrics)
				}
			}
			if ev.Tai != nil {
				// The UES_IN_AREA_REPORT area: a tracking area list of one TAI (AmfEventArea
				// presenceInfo.trackingAreaList).
				tais := []gen.Tai{taiOf(*ev.Tai)}
				event.AreaList = &[]gen.AmfEventArea{{PresenceInfo: &gen.PresenceInfo{TrackingAreaList: &tais}}}
				if r.UeCounts == nil {
					r.UeCounts = uecount.New(a.UesInAreaRetention, nil, r.Metrics)
				}
			}
			if gen.AmfEventType(ev.Type) == gen.LOCATIONREPORT {
				// Cell changes only (validated: locationFilters [CELL_ID], any UE, no immediate
				// report), into the per-window pseudonymised store.
				filters := make([]gen.LocationFilter, 0, len(ev.LocationFilters))
				for _, f := range ev.LocationFilters {
					filters = append(filters, gen.LocationFilter(f))
				}
				event.LocationFilterList = &filters
				if r.UeWindows == nil {
					r.UeWindows = newUeWindows(cfg)
				}
			}
			o.AMF.Events = append(o.AMF.Events, event)
		}
		if r.UeCounts != nil {
			o.UesInArea = r.UeCounts
		}
		if r.UeWindows != nil {
			o.UeCells = ueCells{r.UeWindows}
			// Ping-pong windows are covered only while AMF collection is complete:
			// an AMF outage answers UNAVAILABLE_DATA, not "no exception".
			o.AMFCollection = r.UeWindows
		}
	}
	if u := d.Upf; u != nil && factory.BoolValue(u.Enabled) {
		o.UPF = datacollection.UPFConfig{Enabled: true, Period: u.ReportingPeriod, RequestedExpiry: u.RequestedExpiry}
		// A UPF's period stops counting two periods after its end: a UPF without sessions
		// sends no reports.
		r.UserPlane = upusage.New(2*u.ReportingPeriod+upusageGrace, nil, r.Metrics)
		o.UserPlane = r.UserPlane
		if r.History != nil {
			o.UserPlane = userPlaneFanout{r.UserPlane, r.History}
		}
	}
	if s := d.Smf; s != nil {
		o.SMF = datacollection.SMFConfig{
			Enabled: factory.BoolValue(s.Enabled), AnyUE: factory.BoolValue(s.AnyUe),
			ImmediateReport: s.ImmediateReport, RequestedExpiry: s.RequestedExpiry,
		}
		for _, ev := range s.Events {
			o.SMF.Events = append(o.SMF.Events, gen.SmfEvent(ev))
		}
		if f := newUeFrequency(cfg); f != nil && o.SMF.Enabled {
			r.UeFrequency = f
			o.UeSessions = ueSessions{f}
			// Release check 1: the SMF collection state. Release check 2 (reconciliation with
			// the SMF's PDU_SES_EST event counter, smf patch 0007) is fed by the core KPI tap
			// (SessionRecon); it stays untrusted, so no window is released (fail-closed).
			o.SMFCollection = f
		}
	}
	return o
}

// newUeFrequency builds the establishment windows of the limited TOO_FREQUENT_SERVICE_ACCESS
// from analytics.abnormal (the same window length as ping-pong), nil when it is not enabled.
func newUeFrequency(cfg *factory.Configuration) *ueprivate.Frequency {
	if cfg.Analytics == nil || cfg.Analytics.Abnormal == nil || cfg.Analytics.Abnormal.TooFrequent == nil ||
		!factory.BoolValue(cfg.Analytics.Abnormal.TooFrequent.Enabled) {
		return nil
	}
	ab := cfg.Analytics.Abnormal
	window := 15 * time.Minute
	if ab.Window > 0 {
		window = ab.Window
	}
	return ueprivate.NewFrequency(ueprivate.FrequencyOptions{
		Window: window, Grace: ab.TooFrequent.Grace, Tolerance: ab.TooFrequent.Tolerance,
		PastSkew: reconExpPastSkew, // 0 (off) except in the tfsa_vm_recon_exp build
	})
}

// mlMonitorProvided: Nnwdaf_MLModelMonitor is served when models come from an MTLF (the same
// conditions as the provisioning client, and as the NF profile advertises it).
func mlMonitorProvided(cfg *factory.Configuration) bool { return factory.MLModelMonitorProvided(cfg) }

// callbackURI is the absolute URI of an NWDAF callback, on the address the NWDAF
// registers in its NF profile.
func callbackURI(cfg *factory.Configuration, port int, path string) string {
	host := cfg.ResolvedRegisterAddr
	authority := net.JoinHostPort(host, strconv.Itoa(port))
	return cfg.Sbi.Scheme + "://" + authority + "/" + callback.API + "/" + callback.Version + path
}

func nfTypes(names []string) []gen.NFType {
	out := make([]gen.NFType, 0, len(names))
	for _, n := range names {
		out = append(out, gen.NFType(n))
	}
	return out
}

func staticProducers(cfg *factory.Configuration) []nfctx.Producer {
	if cfg.DataCollection == nil {
		return nil
	}
	out := make([]nfctx.Producer, 0, len(cfg.DataCollection.StaticProducers))
	for _, p := range cfg.DataCollection.StaticProducers {
		out = append(out, nfctx.Producer{NfInstanceID: p.NfInstanceId, NfType: p.NfType, APIRoot: p.ApiRoot})
	}
	return out
}

// openStore opens the MongoDB store, or the in-memory store when mongodb.enabled is
// false (development and tests only: nothing survives a restart).
func openStore(cfg *factory.Configuration, m *metrics.Metrics) (store.Store, *storemongo.Store, error) {
	if !factory.BoolValue(cfg.Mongodb.Enabled) {
		logger.InitLog.Warnln("mongodb.enabled is false: state is kept in memory only and lost at restart")
		return memory.New(memory.Options{HistoryRetention: cfg.Analytics.History.Retention}), nil, nil
	}
	ms, err := storemongo.Open(storemongo.Options{
		URL:                    cfg.Mongodb.Url,
		Database:               cfg.Mongodb.Name,
		OperationTimeout:       cfg.Mongodb.OperationTimeout,
		ServerSelectionTimeout: cfg.Mongodb.ServerSelectionTimeout,
		HistoryRetention:       cfg.Analytics.History.Retention,
		Observer:               m,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("open the MongoDB store: %w", err)
	}
	return ms, ms, nil
}

// storeReady is the readiness check "store": false until the
// store is first connected with its indexes, then false only after no MongoDB round trip
// has succeeded for readiness.mongoLossTolerance, so that an election does not take the
// NWDAF out of service. The in-memory store is always ready.
func (r *Runtime) storeReady() (bool, string) {
	if r.mongoStore == nil {
		return true, ""
	}
	if !r.mongoStore.Initialised() {
		_, last := r.mongoStore.Status()
		return false, fmt.Sprintf("MongoDB store not initialised yet (%v)", last)
	}
	tolerance := r.cfg.Readiness.MongoLossTolerance
	if gap := time.Since(r.mongoStore.LastContact()); gap > tolerance {
		return false, fmt.Sprintf("no MongoDB round trip for %s (tolerance %s)", gap.Round(time.Second), tolerance)
	}
	return true, ""
}

// StoreLastContact returns when the MongoDB store last reached a usable primary, the time
// the readiness check "store" counts from; zero with the in-memory store or before the
// first contact.
func (r *Runtime) StoreLastContact() time.Time {
	if r.mongoStore == nil {
		return time.Time{}
	}
	return r.mongoStore.LastContact()
}

// Engine returns the SBI router, for mounting service routes.
func (r *Runtime) Engine() *gin.Engine { return r.engine }

// Start opens the listeners and serves in the background. Server failures are reported
// on Errors().
func (r *Runtime) Start() error {
	var err error
	var lc net.ListenConfig
	listen := func(addr string) (net.Listener, error) { return lc.Listen(context.Background(), "tcp", addr) }
	if r.metricsLn, err = listen(r.metricsSrv.Addr); err != nil {
		return fmt.Errorf("metrics listener: %w", err)
	}
	go r.serve("metrics", func() error { return r.metricsSrv.Serve(r.metricsLn) })

	if r.debugSrv != nil {
		if r.debugLn, err = listen(r.debugSrv.Addr); err != nil {
			return fmt.Errorf("profiling listener: %w", err)
		}
		go r.serve("profiling", func() error { return r.debugSrv.Serve(r.debugLn) })
	}

	if r.sbiLn, err = listen(r.sbiSrv.Addr); err != nil {
		return fmt.Errorf("SBI listener: %w", err)
	}
	switch r.cfg.Sbi.Scheme {
	case "https":
		go r.serve("SBI", func() error { return r.sbiSrv.ServeTLS(r.sbiLn, r.cfg.Sbi.TLS.PEM, r.cfg.Sbi.TLS.Key) })
	default:
		// HTTP/1.1 and h2c (prior knowledge) on the same listener (util/http2_util).
		go r.serve("SBI", func() error { return r.sbiSrv.Serve(r.sbiLn) })
	}
	r.serving.Store(true)
	logger.InitLog.Infof("SBI server listening on %s (%s); metrics and health on %s",
		r.sbiLn.Addr(), r.cfg.Sbi.Scheme, r.metricsLn.Addr())

	// Register only once the SBI listener is up, so the NRF never advertises an NWDAF
	// that cannot answer.
	var regCtx context.Context
	regCtx, r.stopRegistrar = context.WithCancel(context.Background())
	go func() {
		r.registrar.Run(regCtx)
		r.Health.StopLoop(loopRegistration)
	}()

	// Data collection starts after the first readiness and dataCollection.startDelay, so
	// that the Service has endpoints before any producer calls back.
	if r.cfg.Sbi.Port == 0 {
		// Port chosen at bind time (tests): advertise the real one in the callback URI.
		port := r.sbiLn.Addr().(*net.TCPAddr).Port
		r.nfStatus.SetNotifyURI(callbackURI(r.cfg, port, callback.NFStatusNotifyPath))
		r.DataCollection.SetCallbackRoot(callbackURI(r.cfg, port, ""))
		if r.SliceLoad != nil {
			r.SliceLoad.SetCallbackRoot(callbackURI(r.cfg, port, ""))
		}
	}
	var dcCtx context.Context
	dcCtx, r.stopCollection = context.WithCancel(context.Background())
	go r.collect(dcCtx)

	if r.AnalyticsSubs != nil {
		if r.cfg.Sbi.Port == 0 {
			r.producer.SetSubscriptionsURI(subscriptionsURI(r.cfg, r.sbiLn.Addr().(*net.TCPAddr).Port))
		}
		var aCtx context.Context
		aCtx, r.stopAnalytics = context.WithCancel(context.Background())
		go func() {
			r.AnalyticsSubs.Run(aCtx)
			r.Health.StopLoop(loopAnalytics)
		}()
	}
	return nil
}

// collect waits for readiness and the start delay, then runs the NF status manager until
// ctx ends.
func (r *Runtime) collect(ctx context.Context) {
	defer close(r.collecting)
	for {
		if ok, _ := r.Health.Ready(); ok {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(readyPoll):
		}
	}
	var delay time.Duration
	if r.cfg.DataCollection != nil {
		delay = r.cfg.DataCollection.StartDelay
	}
	select {
	case <-ctx.Done():
		return
	case <-time.After(delay):
	}
	logger.InitLog.Infof("following producers %v (NRF discovery every %s; status subscriptions %t)",
		r.cfg.Nrf.StatusSubscriptionNfTypes, r.cfg.Nrf.ReconcileInterval, factory.BoolValue(r.cfg.Nrf.StatusSubscriptions))
	if nl := r.cfg.DataCollection.NrfLoad; factory.BoolValue(nl.Enabled) && len(nl.NfTypes) > 0 {
		logger.InitLog.Infof("following %v for status and load only (NRF discovery every %s)", nl.NfTypes, r.cfg.Nrf.ReconcileInterval)
	}
	go func() {
		r.DataCollection.Run(ctx)
		r.Health.StopLoop(loopDataCollection)
	}()
	if r.SessionRecon != nil {
		go reconcileLoop(ctx, r.SessionRecon, r.UeFrequency, r.DataCollection.Subscriptions)
	}
	if r.UeWindows != nil || r.UeFrequency != nil {
		go windowLoop(ctx, r.UeWindows, r.UeFrequency)
	}
	rmDone := make(chan struct{})
	if r.ResourceMetrics != nil {
		go func() {
			defer close(rmDone)
			r.ResourceMetrics.Run(ctx)
			r.Health.StopLoop(loopResourceMetric)
		}()
	} else {
		close(rmDone)
	}
	slDone := make(chan struct{})
	if r.SliceLoad != nil {
		// Started with data collection: its callbacks need the Service's endpoints too.
		go func() {
			defer close(slDone)
			r.SliceLoad.Run(ctx)
			r.Health.StopLoop(loopSliceLoad)
		}()
	} else {
		close(slDone)
	}
	if r.UserPlane != nil {
		go r.UserPlane.Run(ctx, upusageSweep)
	}
	if r.History != nil {
		go r.History.Run(ctx)
	}
	if r.CoreKPI != nil {
		go r.CoreKPI.Run(ctx)
	}
	if r.RanPM != nil {
		go r.RanPM.Run(ctx)
	}
	if r.Anomaly != nil {
		go func() {
			wctx, cancel := context.WithTimeout(ctx, time.Minute)
			r.Anomaly.Warm(wctx, time.Now())
			cancel()
			r.Anomaly.Run(ctx)
		}()
	}
	if r.Accuracy != nil {
		go func() {
			// The accuracy kept before a restart. MTLF models are used only once it is restored:
			// a model this AnLF disabled before the restart is then refused at install from the
			// restored outcomes, before it answers once. While the store cannot be read, the
			// restore is retried every 30 s and the baseline answers (fail-safe).
			for attempt := 1; ; attempt++ {
				lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				err := r.Accuracy.Load(lctx)
				cancel()
				if err == nil {
					logger.InitLog.Infof("accuracy: %d model groups restored", len(r.Accuracy.Accuracy()))
					break
				}
				logger.InitLog.Warnf("accuracy: restore (attempt %d): %v; MTLF models wait for it, retrying in 30s", attempt, err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(30 * time.Second):
				}
			}
			if r.Models != nil {
				go r.Models.Run(ctx)
			}
			r.Accuracy.Run(ctx)
		}()
	}
	if r.Models != nil {
		go r.Models.RunEnforce(ctx, time.Minute)
		if r.Accuracy == nil {
			go r.Models.Run(ctx)
		}
	}
	if r.MLMonitor != nil {
		go r.MLMonitor.Run(ctx)
	}
	r.nfStatus.Run(ctx)
	r.Health.StopLoop(loopNFStatus)
	<-r.DataCollection.Done()
	<-rmDone
	<-slDone
}

func (r *Runtime) serve(name string, fn func() error) {
	if err := fn(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		r.serving.Store(false)
		r.errs <- fmt.Errorf("%s server: %w", name, err)
	}
}

// Errors reports servers that stopped unexpectedly.
func (r *Runtime) Errors() <-chan error { return r.errs }

// SBIAddr and MetricsAddr return the bound addresses (useful with port 0 in tests).
func (r *Runtime) SBIAddr() net.Addr     { return r.sbiLn.Addr() }
func (r *Runtime) MetricsAddr() net.Addr { return r.metricsLn.Addr() }

// Shutdown stops the NWDAF gracefully: readiness turns false at once, data collection
// stops (deleting its subscriptions as configured), the NWDAF deregisters from the NRF
// (bounded by deregisterTimeout), the SBI server stops accepting connections and waits for
// in-flight requests until ctx ends, the store closes (bounded by storeCloseTimeout), then
// the metrics and profiling servers stop. Calling it again returns the first call's result.
func (r *Runtime) Shutdown(ctx context.Context) error {
	r.shutdownOnce.Do(func() { r.shutdownErr = r.shutdown(ctx) })
	return r.shutdownErr
}

func (r *Runtime) shutdown(ctx context.Context) error {
	r.Health.SetShuttingDown()
	var errs []error

	// Stop data collection, delete the Event Exposure subscriptions, then the NRF status
	// subscriptions.
	if r.stopCollection != nil {
		r.stopCollection()
		<-r.collecting
		ectx, ecancel := context.WithTimeout(ctx, unsubscribeTimeout)
		if err := r.DataCollection.Unsubscribe(ectx); err != nil {
			logger.InitLog.Warnf("Event Exposure unsubscription: %v", err)
			errs = append(errs, err)
		}
		ecancel()
		uctx, cancel := context.WithTimeout(ctx, unsubscribeTimeout)
		if err := r.nfStatus.Unsubscribe(uctx); err != nil {
			logger.InitLog.Warnf("%v", err)
			errs = append(errs, err)
		}
		cancel()
	}

	// Deregister next, so the NRF stops advertising this NWDAF while requests drain.
	if r.stopRegistrar != nil {
		r.stopRegistrar()
		dctx, cancel := context.WithTimeout(ctx, deregisterTimeout)
		if err := r.registrar.Deregister(dctx); err != nil {
			logger.InitLog.Warnf("%v", err)
			errs = append(errs, err)
		}
		cancel()
	}

	if err := r.sbiSrv.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("SBI server shutdown: %w", err))
		if closeErr := r.sbiSrv.Close(); closeErr != nil {
			errs = append(errs, closeErr)
		}
	}
	r.serving.Store(false)

	// The analytics scheduler stops before the store closes (it writes report counts).
	if r.stopAnalytics != nil {
		r.stopAnalytics()
		<-r.AnalyticsSubs.Done()
	}

	// The store closes after the NRF has stopped advertising this NWDAF and requests have
	// drained, so no request needs it any more.
	if r.Store != nil {
		cctx, cancel := context.WithTimeout(context.Background(), storeCloseTimeout)
		if err := r.Store.Close(cctx); err != nil {
			errs = append(errs, fmt.Errorf("store close: %w", err))
		}
		cancel()
	}

	mctx, cancel := context.WithTimeout(context.Background(), metricsShutdownTimeout)
	defer cancel()
	for _, srv := range []*http.Server{r.debugSrv, r.metricsSrv} {
		if srv != nil {
			if err := srv.Shutdown(mctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Run starts the servers and blocks until ctx is cancelled (SIGTERM / SIGINT in main) or
// a server fails, then shuts down within the configured grace period.
func (r *Runtime) Run(ctx context.Context) error {
	if err := r.Start(); err != nil {
		return err
	}
	var runErr error
	select {
	case <-ctx.Done():
		logger.InitLog.Infoln("terminating NWDAF")
	case runErr = <-r.errs:
		logger.InitLog.Errorf("%v; terminating NWDAF", runErr)
	}
	sctx, cancel := context.WithTimeout(context.Background(), r.cfg.ShutdownGracePeriod)
	defer cancel()
	err := errors.Join(runErr, r.Shutdown(sctx))
	if err == nil {
		logger.InitLog.Infoln("NWDAF terminated")
	}
	return err
}

// ueCells hands the cell of an AMF LOCATION_REPORT to the pseudonymised windows, with the TAI in
// the key form the engines query by (uecount.TAIKey).
type ueCells struct{ w *ueprivate.Windows }

func (u ueCells) ObserveCell(supi string, tai gen.Tai, cell string) {
	u.w.ObserveCell(supi, uecount.TAIKey(tai), cell)
}

// newUeWindows builds the windows of ABNORMAL_BEHAVIOUR from analytics.abnormal (defaults: 15 min
// windows, 2 returns).
func newUeWindows(cfg *factory.Configuration) *ueprivate.Windows {
	window, returns := 15*time.Minute, 2
	if cfg.Analytics != nil && cfg.Analytics.Abnormal != nil {
		if w := cfg.Analytics.Abnormal.Window; w > 0 {
			window = w
		}
		if n := cfg.Analytics.Abnormal.PingPongReturns; n > 0 {
			returns = n
		}
	}
	return ueprivate.New(ueprivate.Options{
		Window:      window,
		Classifiers: map[string]ueprivate.Classifier{abnormal.ExceptionPingPong: ueprivate.PingPong(returns)},
	})
}

// smfEventsTap passes the SMF's PDU_SES_EST event counter, per SMF instance (id) and DNN, from
// each SMF scrape to the reconciler; nothing else of the scrape.
func smfEventsTap(rec *sessionrecon.Reconciler) func(corekpi.Target, time.Time, map[string]*dto.MetricFamily, bool) {
	return func(t corekpi.Target, at time.Time, families map[string]*dto.MetricFamily, ok bool) {
		if t.NFType != corekpi.NFSMF {
			return
		}
		var ss []sessionrecon.Sample
		for _, s := range corekpi.CounterSamples(families, corekpi.FamilySMFEstablishedEvents, "id", "dnn") {
			ss = append(ss, sessionrecon.Sample{SMF: s.Labels["id"], DNN: s.Labels["dnn"], Value: s.Value})
		}
		rec.ObserveScrape(at, ok, ss)
	}
}

// frequencyTarget adapts ueprivate.Frequency to sessionrecon.Target.
type frequencyTarget struct{ f *ueprivate.Frequency }

func (a frequencyTarget) PendingReconciliation() []sessionrecon.Pending {
	var out []sessionrecon.Pending
	for _, p := range a.f.PendingReconciliation() {
		out = append(out, sessionrecon.Pending{DNN: p.DNN, Start: p.Start, End: p.End})
	}
	return out
}

func (a frequencyTarget) Reconcile(dnn string, start time.Time, n int) bool {
	return a.f.Reconcile(dnn, start, n)
}

// windowLoop closes the ueprivate windows whose time is over every 30 s until ctx ends, so their
// HMAC keys and per-UE records go with the window even while no event or query arrives.
func windowLoop(ctx context.Context, w *ueprivate.Windows, f *ueprivate.Frequency) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if w != nil {
				w.Tick()
			}
			if f != nil {
				f.Tick()
			}
		}
	}
}

// reconcileLoop reconciles the pending windows every 30 s until ctx ends.
func reconcileLoop(ctx context.Context, rec *sessionrecon.Reconciler, f *ueprivate.Frequency, subs func() []store.Subscription) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			reportSMFProducers(f, subs, now) // no-op except in the tfsa_vm_recon_exp build
			rec.Tick(now, reconTargetOf(f))
		}
	}
}

// ueSessions passes the data collection's PDU_SES_EST events to ueprivate.Frequency.
type ueSessions struct{ f *ueprivate.Frequency }

func (u ueSessions) ObserveEstablishment(e datacollection.SessionEstablishment) {
	u.f.ObserveEstablishment(ueprivate.Establishment{
		Subscription: e.Subscription, Producer: e.Producer, SUPI: e.SUPI, DNN: e.DNN, PDUSessionID: e.PDUSessionID, At: e.At,
	})
}
