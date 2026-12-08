// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// The adapter's HTTP API: GET /ran-pm/v1/records?since=<RFC3339>, GET /healthz and the adapter's
// own Prometheus /metrics (no RAN measurement is exported there, only adapter counters).

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// RecordsPath is the records endpoint.
const RecordsPath = "/ran-pm/v1/records"

// RecordsResponse is the body of GET RecordsPath.
type RecordsResponse struct {
	// SchemaCommit is the OCUDU commit the decoder follows.
	SchemaCommit string   `json:"ocuduSchemaCommit"`
	Records      []Record `json:"records"`
}

// Server serves the API for one Aggregator.
type Server struct {
	agg       *Aggregator
	reg       *prometheus.Registry
	connected atomic.Bool
	lastMsg   atomic.Int64 // unix ms

	messages   *prometheus.CounterVec
	invalid    prometheus.Counter
	reconnects prometheus.Counter
	conn       prometheus.Gauge
}

// NewServer returns a Server with its own registry.
func NewServer(agg *Aggregator) *Server {
	s := &Server{agg: agg, reg: prometheus.NewRegistry()}
	s.messages = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ranpm_messages_total",
		Help: "OCUDU messages received, by kind.",
	}, []string{"kind"})
	s.invalid = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ranpm_messages_invalid_total",
		Help: "OCUDU messages that could not be decoded.",
	})
	s.reconnects = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ranpm_ws_disconnects_total",
		Help: "WebSocket sessions that ended.",
	})
	s.conn = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ranpm_ws_connected",
		Help: "1 while subscribed to the gNB metrics.",
	})
	s.reg.MustRegister(s.messages, s.invalid, s.reconnects, s.conn)
	s.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "ranpm_open_buckets",
		Help: "Per-object minute buckets still accumulating.",
	}, func() float64 { return float64(agg.OpenBuckets()) }))
	s.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "ranpm_records",
		Help: "Finished records held (bounded by the retention).",
	}, func() float64 { return float64(len(agg.Records(time.Time{}))) }))
	stat := func(name, help string, f func(Stats) int64) {
		s.reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help},
			func() float64 { return float64(f(agg.Snapshot())) }))
	}
	stat("ranpm_records_emitted_total", "Records finished.", func(st Stats) int64 { return st.RecordsEmitted })
	stat("ranpm_suppressed_total", "Per-UE-derived values withheld by the minimum-UE guard.", func(st Stats) int64 { return st.Suppressed })
	stat("ranpm_late_dropped_total", "Reports for a minute already finished.", func(st Stats) int64 { return st.LateDropped })
	stat("ranpm_clock_skew_total", "Messages whose gNB timestamp was not trusted.", func(st Stats) int64 { return st.SkewedClock })
	stat("ranpm_objects_rejected_total", "Reports for objects over the object limit.", func(st Stats) int64 { return st.ObjectsRejected })
	return s
}

// Observe counts one message (SourceOptions.Observe).
func (s *Server) Observe(kind Kind, err error) {
	s.messages.WithLabelValues(string(kind)).Inc()
	if err != nil {
		s.invalid.Inc()
	}
	s.lastMsg.Store(time.Now().UnixMilli())
}

// OnState records the connection state (SourceOptions.OnState).
func (s *Server) OnState(connected bool, _ error) {
	s.connected.Store(connected)
	if connected {
		s.conn.Set(1)
	} else {
		s.conn.Set(0)
		s.reconnects.Inc()
	}
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(RecordsPath, s.records)
	mux.HandleFunc("/healthz", s.healthz)
	mux.Handle("/metrics", promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{}))
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) //nolint:errcheck // the client may have gone; nothing to do
}

type problem struct {
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail,omitempty"`
}

func (s *Server) records(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSON(w, http.StatusMethodNotAllowed, problem{Title: "method not allowed", Status: http.StatusMethodNotAllowed})
		return
	}
	var since time.Time
	if v := r.URL.Query().Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, problem{
				Title: "bad since", Status: http.StatusBadRequest,
				Detail: "since must be an RFC 3339 time",
			})
			return
		}
		since = t
	}
	writeJSON(w, http.StatusOK, RecordsResponse{SchemaCommit: SchemaCommit, Records: s.agg.Records(since)})
}

// Health is the body of /healthz.
type Health struct {
	Status        string `json:"status"`
	Connected     bool   `json:"connected"`
	LastMessageAt string `json:"lastMessageAt,omitempty"`
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	h := Health{Status: "ok", Connected: s.connected.Load()}
	if ms := s.lastMsg.Load(); ms > 0 {
		h.LastMessageAt = time.UnixMilli(ms).UTC().Format(time.RFC3339)
	}
	// The process is healthy whether or not the gNB is up: the API keeps serving records.
	writeJSON(w, http.StatusOK, h)
}
