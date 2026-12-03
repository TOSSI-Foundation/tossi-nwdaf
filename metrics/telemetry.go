// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package metrics exposes the NWDAF's Prometheus metrics and its health endpoints on
// one plain-HTTP listener (port 9089 by default), as the TossiCore AMF and SMF do
// (tossi-amf/metrics). Unlike them it uses its own registry and mux instead of
// process-wide globals, so several instances can coexist in tests.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/util/http2_util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the NWDAF collectors.
type Metrics struct {
	registry       *prometheus.Registry
	sbiInbound     *prometheus.CounterVec
	sbiOutbound    *prometheus.CounterVec
	nrfRegistered  prometheus.Gauge
	nrfOperations  *prometheus.CounterVec
	mongoUp        prometheus.Gauge
	storeOps       *prometheus.CounterVec
	storeRetries   *prometheus.CounterVec
	storeSeconds   *prometheus.HistogramVec
	deviations     *prometheus.CounterVec
	eeSubs         *prometheus.GaugeVec
	eeAttempts     *prometheus.CounterVec
	eeNotifs       *prometheus.CounterVec
	eeReports      *prometheus.CounterVec
	eeReportStates *prometheus.CounterVec
	rmPolls        *prometheus.CounterVec
	rmSamples      *prometheus.CounterVec
	nrfLoad        *prometheus.CounterVec
	anaRequests    *prometheus.CounterVec
	anaNotifs      *prometheus.CounterVec
	anaSubs        prometheus.Gauge
	sliceSubs      prometheus.Gauge
	sliceUEs       *prometheus.GaugeVec
	upBytes        *prometheus.CounterVec
	upPackets      *prometheus.CounterVec
	upRate         *prometheus.GaugeVec
	upSessions     *prometheus.GaugeVec
	sliceEvents    *prometheus.CounterVec
}

// Label names shared by several collectors.
const (
	labelKind      = "kind"
	labelResult    = "result"
	labelEvent     = "event"
	labelSnssai    = "snssai"
	labelDirection = "direction"
)

// New creates the collectors. version is reported by nwdaf_build_info.
func New(version string) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		sbiInbound: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_sbi_inbound_requests_total",
			Help: "SBI requests handled by the NWDAF, by API, route template, method and HTTP status. " +
				"Requests that matched no route have api and route \"unmatched\".",
		}, []string{"api", "route", "method", "status"}),
		sbiOutbound: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_sbi_outbound_requests_total",
			Help: "SBI requests sent by the NWDAF, by peer NF type, operation, method and HTTP status " +
				"(status \"0\" when no response was received).",
		}, []string{"peer", "operation", "method", "status"}),
		nrfRegistered: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "nwdaf_nrf_registered",
			Help: "1 while the last NRF exchange left the NWDAF registered, else 0.",
		}),
		nrfOperations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_nrf_operations_total",
			Help: "NRF registration operations (NFRegister, NFUpdate, NFDeregister) by result.",
		}, []string{"operation", labelResult}),
		// The MongoDB store.
		mongoUp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "nwdaf_mongodb_up",
			Help: "1 while the last connection attempt or primary probe of the MongoDB store succeeded, else 0.",
		}),
		storeOps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_store_operations_total",
			Help: "Store calls by operation and result (ok, unavailable, unknown_outcome, not_found, " +
				"exists, conflict, invalid, cancelled, error).",
		}, []string{"op", labelResult}),
		storeRetries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_store_retries_total",
			Help: "Repeated attempts inside store calls, by operation.",
		}, []string{"op"}),
		storeSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "nwdaf_store_operation_seconds",
			Help:    "Duration of store calls, by operation.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10},
		}, []string{"op"}),
		// Departures from 3GPP that the NWDAF tolerated instead of failing.
		deviations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_sbi_peer_deviation_total",
			Help: "Messages received from a peer that departed from 3GPP in a way the NWDAF tolerated, " +
				"by peer NF type and deviation kind (missing-location, relative-resource-id, " +
				"unexpected-success-code, missing-nf-profile, problem-media-type); each message counts once per kind.",
		}, []string{"peer", labelKind}),
		// Southbound Event Exposure subscriptions.
		eeSubs: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "nwdaf_ee_subscriptions",
			Help: "Southbound Event Exposure subscriptions by kind (AMF_EE, SMF_EE, UPF_EE) and state (plan §8.3).",
		}, []string{labelKind, "state"}),
		eeAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_ee_subscribe_attempts_total",
			Help: "Event Exposure subscribe attempts by kind and result (success, retryable, unsupported, rejected).",
		}, []string{labelKind, labelResult}),
		eeNotifs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_ee_notifications_total",
			Help: "Event Exposure notifications received by kind and result (stored, duplicate, " +
				"unknown_subscription, invalid, store_error, unexpected_event).",
		}, []string{labelKind, labelResult}),
		eeReports: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_ee_reports_total",
			Help: "Event reports stored (immediate reports and notifications) by kind and event type.",
		}, []string{labelKind, labelEvent}),
		eeReportStates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_ee_report_states_total",
			Help: "UE states in stored AMF reports (rmState of REGISTRATION_STATE_REPORT, cmState of " +
				"CONNECTIVITY_STATE_REPORT), one per access listed, by kind, event, access, state and source " +
				"(notify, immediate). Aggregate: no UE identity.",
		}, []string{labelKind, labelEvent, "access", "state", "source"}),
		// The resource-metrics adapter (metrics.k8s.io).
		rmPolls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_resource_metrics_polls_total",
			Help: "Reads of the Kubernetes resource metrics API by result (ok, forbidden, unavailable, " +
				"invalid, timeout, error).",
		}, []string{labelResult}),
		rmSamples: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_resource_metrics_samples_total",
			Help: "Resource-metrics samples by configured workload and result (stored, stored_stale, " +
				"duplicate, invalid, missing).",
		}, []string{"workload", labelResult}),
		// The load producers report to the NRF, read from NRF discovery.
		nrfLoad: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_nrf_load_reports_total",
			Help: "Producer profiles read from the NRF with a load, by NF type and result (stored, " +
				"stored_no_source_time, duplicate, invalid).",
		}, []string{"nf_type", labelResult}),
		// The analytics: Nnwdaf requests, subscriptions and notifications, and the slice
		// load collector.
		anaRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_analytics_requests_total",
			Help: "Nnwdaf_AnalyticsInfo requests for a provided analytics, by event-id and result " +
				"(ok, no_content, unavailable, rejected, error).",
		}, []string{labelEvent, labelResult}),
		anaNotifs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_analytics_notifications_total",
			Help: "Nnwdaf_EventsSubscription notifications by event and result (delivered, failed, discarded).",
		}, []string{labelEvent, labelResult}),
		anaSubs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "nwdaf_analytics_subscriptions",
			Help: "Nnwdaf_EventsSubscription subscriptions held.",
		}),
		sliceSubs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "nwdaf_slice_load_subscriptions",
			Help: "Slice-filtered Nsmf_EventExposure subscriptions active (one per SMF instance and configured S-NSSAI).",
		}),
		sliceUEs: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "nwdaf_slice_registered_ues",
			Help: "UEs registered on a network slice, summed over the AMFs' UES_IN_AREA_REPORT (latest per AMF), by S-NSSAI.",
		}, []string{labelSnssai}),
		upBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_slice_user_plane_bytes_total",
			Help: "User-plane volume reported by the UPFs (Nupf_EventExposure USER_DATA_USAGE_MEASURES), by S-NSSAI and direction (uplink, downlink).",
		}, []string{labelSnssai, labelDirection}),
		upPackets: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_slice_user_plane_packets_total",
			Help: "User-plane packets reported by the UPFs, by S-NSSAI and direction (uplink, downlink).",
		}, []string{labelSnssai, labelDirection}),
		upRate: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "nwdaf_slice_user_plane_throughput_bps",
			Help: "User-plane throughput (bit/s) of the UPFs' latest reporting periods, summed over the UPFs, by S-NSSAI and direction.",
		}, []string{labelSnssai, labelDirection}),
		upSessions: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "nwdaf_slice_user_plane_sessions",
			Help: "PDU sessions in the UPFs' latest usage reports, summed over the UPFs, by S-NSSAI.",
		}, []string{labelSnssai}),
		sliceEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nwdaf_slice_load_events_total",
			Help: "SMF PDU session events received by the slice load collector, by event and result " +
				"(counted, unmatched, ignored, unknown_subscription).",
		}, []string{labelEvent, labelResult}),
	}
	buildInfo := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "nwdaf_build_info",
		Help:        "Always 1; the version label identifies the running build.",
		ConstLabels: prometheus.Labels{"version": version},
	})
	buildInfo.Set(1)
	droppedHandshakes := prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "nwdaf_sbi_dropped_handshake_probes_total",
		Help: "Connections to the SBI listener closed before completing the TLS handshake " +
			"(typically TCP health probes), counted by Tossi-libs util/http2_util.",
	}, func() float64 { return float64(http2_util.DroppedHandshakeProbes()) })

	m.registry.MustRegister(
		m.sbiInbound, m.sbiOutbound, m.nrfRegistered, m.nrfOperations, buildInfo, droppedHandshakes,
		m.mongoUp, m.storeOps, m.storeRetries, m.storeSeconds, m.deviations,
		m.eeSubs, m.eeAttempts, m.eeNotifs, m.eeReports, m.eeReportStates, m.rmPolls, m.rmSamples, m.nrfLoad,
		m.anaRequests, m.anaNotifs, m.anaSubs, m.sliceSubs, m.sliceUEs, m.sliceEvents,
		m.upBytes, m.upPackets, m.upRate, m.upSessions,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// SetMongoUp sets nwdaf_mongodb_up (it implements the MongoDB store's Observer).
func (m *Metrics) SetMongoUp(up bool) {
	if up {
		m.mongoUp.Set(1)
	} else {
		m.mongoUp.Set(0)
	}
}

// ObserveStoreOperation counts and times one store call.
func (m *Metrics) ObserveStoreOperation(op, result string, d time.Duration) {
	m.storeOps.WithLabelValues(op, result).Inc()
	m.storeSeconds.WithLabelValues(op).Observe(d.Seconds())
}

// ObservePeerDeviation counts one tolerated deviation (it implements interop.Recorder).
func (m *Metrics) ObservePeerDeviation(peer, kind string) {
	m.deviations.WithLabelValues(peer, kind).Inc()
}

// SetEESubscriptions sets nwdaf_ee_subscriptions{kind,state}.
func (m *Metrics) SetEESubscriptions(kind, state string, n int) {
	m.eeSubs.WithLabelValues(kind, state).Set(float64(n))
}

// ObserveEESubscribe counts one Event Exposure subscribe attempt.
func (m *Metrics) ObserveEESubscribe(kind, result string) {
	m.eeAttempts.WithLabelValues(kind, result).Inc()
}

// ObserveEENotification counts one received Event Exposure notification.
func (m *Metrics) ObserveEENotification(kind, result string) {
	m.eeNotifs.WithLabelValues(kind, result).Inc()
}

// ObserveEEReport counts one stored event report.
func (m *Metrics) ObserveEEReport(kind, event string) {
	m.eeReports.WithLabelValues(kind, event).Inc()
}

// ObserveEEReportState counts one UE state of a stored AMF report (datacollection.StateRecorder).
func (m *Metrics) ObserveEEReportState(kind, event, access, state, source string) {
	m.eeReportStates.WithLabelValues(kind, event, access, state, source).Inc()
}

// ObserveResourceMetricsPoll counts a read of the resource metrics API.
func (m *Metrics) ObserveResourceMetricsPoll(result string) { m.rmPolls.WithLabelValues(result).Inc() }

// ObserveResourceMetricsSample counts a resource-metrics sample of a workload.
func (m *Metrics) ObserveResourceMetricsSample(workload, result string) {
	m.rmSamples.WithLabelValues(workload, result).Inc()
}

// ObserveAnalyticsRequest counts an Nnwdaf_AnalyticsInfo request for a provided analytics.
func (m *Metrics) ObserveAnalyticsRequest(event, result string) {
	m.anaRequests.WithLabelValues(event, result).Inc()
}

// ObserveAnalyticsNotification counts an Nnwdaf_EventsSubscription notification.
func (m *Metrics) ObserveAnalyticsNotification(event, result string) {
	m.anaNotifs.WithLabelValues(event, result).Inc()
}

// SetAnalyticsSubscriptions sets nwdaf_analytics_subscriptions.
func (m *Metrics) SetAnalyticsSubscriptions(n int) { m.anaSubs.Set(float64(n)) }

// SetSliceRegisteredUEs sets nwdaf_slice_registered_ues (it implements uecount.Recorder).
func (m *Metrics) SetSliceRegisteredUEs(snssai string, n int) {
	m.sliceUEs.WithLabelValues(snssai).Set(float64(n))
}

// AddSliceUserPlane counts reported user-plane volume and packets of a slice (it implements
// upusage.Recorder).
func (m *Metrics) AddSliceUserPlane(snssai string, ulBytes, dlBytes, ulPackets, dlPackets uint64) {
	m.upBytes.WithLabelValues(snssai, "uplink").Add(float64(ulBytes))
	m.upBytes.WithLabelValues(snssai, "downlink").Add(float64(dlBytes))
	m.upPackets.WithLabelValues(snssai, "uplink").Add(float64(ulPackets))
	m.upPackets.WithLabelValues(snssai, "downlink").Add(float64(dlPackets))
}

// SetSliceUserPlaneRate sets a slice's user-plane throughput and sessions (upusage.Recorder).
func (m *Metrics) SetSliceUserPlaneRate(snssai string, ulBps, dlBps float64, sessions int) {
	m.upRate.WithLabelValues(snssai, "uplink").Set(ulBps)
	m.upRate.WithLabelValues(snssai, "downlink").Set(dlBps)
	m.upSessions.WithLabelValues(snssai).Set(float64(sessions))
}

// SetSliceSubscriptions sets nwdaf_slice_load_subscriptions.
func (m *Metrics) SetSliceSubscriptions(n int) { m.sliceSubs.Set(float64(n)) }

// ObserveSliceEvent counts one SMF event of the slice load collector.
func (m *Metrics) ObserveSliceEvent(event, result string) {
	m.sliceEvents.WithLabelValues(event, result).Inc()
}

// ObserveNRFLoad counts a producer profile read from the NRF with a load.
func (m *Metrics) ObserveNRFLoad(nfType, result string) {
	m.nrfLoad.WithLabelValues(nfType, result).Inc()
}

// ObserveStoreRetry counts one repeated attempt inside a store call.
func (m *Metrics) ObserveStoreRetry(op string) { m.storeRetries.WithLabelValues(op).Inc() }

// ObserveInbound counts one handled SBI request (it implements sbi.Recorder).
func (m *Metrics) ObserveInbound(api, route, method string, status int) {
	m.sbiInbound.WithLabelValues(api, route, method, strconv.Itoa(status)).Inc()
}

// ObserveOutbound counts one SBI request sent (it implements client.Recorder).
func (m *Metrics) ObserveOutbound(peer, operation, method string, status int) {
	m.sbiOutbound.WithLabelValues(peer, operation, method, strconv.Itoa(status)).Inc()
}

// SetNRFRegistered and ObserveNRFOperation implement nfregistration.Observer.
func (m *Metrics) SetNRFRegistered(registered bool) {
	v := 0.0
	if registered {
		v = 1
	}
	m.nrfRegistered.Set(v)
}

func (m *Metrics) ObserveNRFOperation(operation string, ok bool) {
	result := "success"
	if !ok {
		result = "failure"
	}
	m.nrfOperations.WithLabelValues(operation, result).Inc()
}

// Handler serves the metrics in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry})
}

// Registry returns the registry, for callers that register their own collectors.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// NewMux returns the handler for the metrics listener: /metrics, /healthz, /readyz.
func NewMux(m *Metrics, h *Health) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	mux.Handle("GET /healthz", h.LivenessHandler())
	mux.Handle("GET /readyz", h.ReadinessHandler())
	return mux
}
