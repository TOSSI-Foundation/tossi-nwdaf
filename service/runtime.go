// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/nfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/subscriptions"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/upusage"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/callback"
	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	nfctx "github.com/TOSSI-Foundation/tossi-nwdaf/context"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/kubemetrics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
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
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfregistration"
	"github.com/TOSSI-Foundation/tossi-nwdaf/nfstatus"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
	"github.com/TOSSI-Foundation/Tossi-libs/util/http2_util"
	"github.com/gin-gonic/gin"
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
	// UserPlane aggregates the UPFs' user-plane usage per slice; nil unless dataCollection.upf
	// is enabled.
	UserPlane      *upusage.Aggregator
	stopCollection context.CancelFunc
	collecting     chan struct{} // closed when data collection has stopped (or never started)

	// ResourceMetrics samples NF CPU and memory from metrics.k8s.io; nil when
	// dataCollection.resourceMetrics.enabled is false.
	ResourceMetrics *kubemetrics.Sampler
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
		logger.InitLog.Warnw("SBI server stopped with an error", "error", err)
	}
	srv.ReadHeaderTimeout = readHeaderTimeout
	if cfg.Sbi.Scheme == "https" {
		if srv.TLSConfig == nil {
			srv.TLSConfig = &tls.Config{}
		}
		srv.TLSConfig.MinVersion = tls.VersionTLS12
		if srv.TLSConfig.KeyLogWriter != nil {
			logger.InitLog.Warnw("TLS key logging is on: SBI traffic is decryptable by anyone who can read this file",
				"file", sslKeyLog)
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
		Timeout:  cfg.SbiClient.Timeout,
		H2C:      factory.BoolValue(cfg.SbiClient.H2c),
		CAFile:   cfg.SbiClient.CaFile,
		Recorder: r.Metrics,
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
	r.DataCollection = datacollection.New(dataCollectionOptions(cfg, r, sbiClient))
	cb := sbi.Group(r.engine, callback.API, callback.Version)
	callback.RegisterEventExposure(cb, r.DataCollection)

	if rm := cfg.DataCollection.ResourceMetrics; factory.BoolValue(rm.Enabled) {
		if r.ResourceMetrics, err = newResourceMetrics(rm, r); err != nil {
			return nil, err
		}
	}

	// The Nnwdaf services in serviceNameList. Without analytics engines
	// (analytics.engines empty) they validate requests and reject them; with engines they
	// serve those analytics.
	if r.producer, err = r.newProducer(cfg, sbiClient); err != nil {
		return nil, err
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

// newProducer builds the Nnwdaf producer with the configured engines (analytics.engines)
// and, if any, the subscription manager.
func (r *Runtime) newProducer(cfg *factory.Configuration, c *client.Client) (*producer.Producer, error) {
	a := cfg.Analytics
	if len(a.Engines) == 0 {
		return producer.New(analytics.None{}), nil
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
			engines = append(engines, nfload.New(r.NRFLoad, res, assigned))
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
				engines = append(engines, sliceload.NewEngine(r.SliceLoad))
			} else {
				engines = append(engines, sliceload.NewNsiEngine(r.SliceLoad))
			}
		}
	}
	r.Engines = analytics.NewSet(engines...)
	r.AnalyticsSubs = subscriptions.New(subscriptions.Options{
		Store: r.Store.NBSubscriptions(), Engines: r.Engines, Notifier: subscriptions.HTTPNotifier{Client: c},
		EvaluationInterval: a.EvaluationInterval, ThresholdWindow: a.ThresholdWindow, ImmediateWindow: a.ImmediateWindow,
		MinPeriod: a.MinRepetitionPeriod, NotifyTimeout: a.Notification.Timeout, NotifyAttempts: a.Notification.Attempts,
		MaxConsecutiveFailures: a.Notification.MaxConsecutiveFailures, StoreTimeout: cfg.Mongodb.OperationTimeout,
		Recorder: r.Metrics, Heartbeat: func(d time.Duration) { r.Health.Beat(loopAnalytics, d) },
	})
	logger.InitLog.Infow("Analytics provided", "engines", a.Engines, "events", r.Engines.Events(), "event_ids", r.Engines.EventIDs())
	return producer.NewWithEngines(producer.Options{
		Engines: r.Engines, Subscriptions: r.AnalyticsSubs, Recorder: r.Metrics,
		SubscriptionsURI: subscriptionsURI(cfg, cfg.Sbi.Port),
		DefaultWindow:    a.DefaultWindow, InstantTolerance: a.InstantTolerance,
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
			o.AMF.Events = append(o.AMF.Events, event)
		}
		if r.UeCounts != nil {
			o.UesInArea = r.UeCounts
		}
	}
	if u := d.Upf; u != nil && factory.BoolValue(u.Enabled) {
		o.UPF = datacollection.UPFConfig{Enabled: true, Period: u.ReportingPeriod, RequestedExpiry: u.RequestedExpiry}
		// A UPF's period stops counting two periods after its end: a UPF without sessions
		// sends no reports.
		r.UserPlane = upusage.New(2*u.ReportingPeriod+upusageGrace, nil, r.Metrics)
		o.UserPlane = r.UserPlane
	}
	if s := d.Smf; s != nil {
		o.SMF = datacollection.SMFConfig{
			Enabled: factory.BoolValue(s.Enabled), AnyUE: factory.BoolValue(s.AnyUe),
			ImmediateReport: s.ImmediateReport, RequestedExpiry: s.RequestedExpiry,
		}
		for _, ev := range s.Events {
			o.SMF.Events = append(o.SMF.Events, gen.SmfEvent(ev))
		}
	}
	return o
}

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
		logger.InitLog.Warnw("MongoDB off (mongodb.enabled false): state is kept in memory only and lost at restart")
		return memory.New(memory.Options{}), nil, nil
	}
	ms, err := storemongo.Open(storemongo.Options{
		URL:                    cfg.Mongodb.Url,
		Database:               cfg.Mongodb.Name,
		OperationTimeout:       cfg.Mongodb.OperationTimeout,
		ServerSelectionTimeout: cfg.Mongodb.ServerSelectionTimeout,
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
	logger.InitLog.Infow("SBI server listening", "addr", r.sbiLn.Addr(), "scheme", r.cfg.Sbi.Scheme, "metrics_addr", r.metricsLn.Addr())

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
	logger.InitLog.Infow("Following producers", "nf_types", r.cfg.Nrf.StatusSubscriptionNfTypes, "discovery_every", r.cfg.Nrf.ReconcileInterval, "status_subscriptions", factory.BoolValue(r.cfg.Nrf.StatusSubscriptions))
	if nl := r.cfg.DataCollection.NrfLoad; factory.BoolValue(nl.Enabled) && len(nl.NfTypes) > 0 {
		logger.InitLog.Infow("Following NFs for status and load only", "nf_types", nl.NfTypes, "discovery_every", r.cfg.Nrf.ReconcileInterval)
	}
	go func() {
		r.DataCollection.Run(ctx)
		r.Health.StopLoop(loopDataCollection)
	}()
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
			logger.InitLog.Warnw("Event exposure unsubscription failed", "error", err)
			errs = append(errs, err)
		}
		ecancel()
		uctx, cancel := context.WithTimeout(ctx, unsubscribeTimeout)
		if err := r.nfStatus.Unsubscribe(uctx); err != nil {
			logger.InitLog.Warnw("NRF status unsubscription failed", "error", err)
			errs = append(errs, err)
		}
		cancel()
	}

	// Deregister next, so the NRF stops advertising this NWDAF while requests drain.
	if r.stopRegistrar != nil {
		r.stopRegistrar()
		dctx, cancel := context.WithTimeout(ctx, deregisterTimeout)
		if err := r.registrar.Deregister(dctx); err != nil {
			logger.InitLog.Warnw("NRF deregistration failed", "error", err)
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
		logger.InitLog.Infow("TossiCore NWDAF stopping")
	case runErr = <-r.errs:
		logger.InitLog.Errorw("TossiCore NWDAF stopping after an error", "error", runErr)
	}
	sctx, cancel := context.WithTimeout(context.Background(), r.cfg.ShutdownGracePeriod)
	defer cancel()
	err := errors.Join(runErr, r.Shutdown(sctx))
	if err == nil {
		logger.InitLog.Infow("TossiCore NWDAF stopped")
	}
	return err
}
