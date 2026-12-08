// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

import (
	"slices"
	"strings"
)

// The KPI definitions: the allow-list of the Prometheus metric families the collector reads and
// how each becomes a per-minute aggregate. A family that no definition names is discarded line by
// line before parsing (filter.go). The families and labels were read in the NF sources at the
// supported tags (AMF v3.3.2, SMF v4.3.3, UPF v2.6.3, NRF/AUSF/UDM/UDR/NSSF v3.1.2, PCF v3.2.2,
// metricfunc v2.1.2) and in our aggregate-only instrumentation patches (amf/0006, smf/0006,
// upf/0003). The UPF per-slice families
// carry one S-NSSAI per UPF (nrf.slices with one entry, else "unknown") and need measure_flow;
// BESS has no per-session drop count, so there is no per-slice drop value.

// Aggregation of a definition over a one-minute bucket.
type agg int

const (
	// aggIncrease: a cumulative counter; the value is its increase in the bucket, summed over the
	// matching series. A reset (a series going down) makes the bucket's value missing.
	aggIncrease agg = iota
	// aggMean: a gauge; the value is the mean, over the scrapes of the bucket, of the sum of the
	// matching series.
	aggMean
	// aggMax: a gauge; the largest such sum in the bucket.
	aggMax
	// aggHistMean: a histogram or summary; the value is increase(_sum)/increase(_count) in the
	// bucket (no value when nothing was observed). For diagnostics only: ratios that are
	// aggregated over windows are stored as aggHistSum and aggHistCount.
	aggHistMean
	// aggHistCount: a histogram or summary; the increase of _count.
	aggHistCount
	// aggQuantile: a summary's quantile Quantile (the label value as exposed, e.g. 50 for the UPF's
	// percent labels), mean over the scrapes of the per-scrape values.
	aggQuantile
	// aggChanges: the number of times the summed value changed between scrapes (a restart
	// counter from process_start_time_seconds).
	aggChanges
	// aggHistSum: a histogram or summary; the increase of _sum (the numerator of a mean).
	aggHistSum
	// aggDistinct: a gauge vector; per scrape, the number of distinct values of DistinctLabel
	// among the matching series with a value > 0; the mean over the scrapes.
	aggDistinct
)

// Fidelity of a value against the 3GPP measurement it is closest to.
type Fidelity string

const (
	// FidExact: the TS 28.552 measurement itself (same trigger and object). None today.
	FidExact Fidelity = "exact"
	// FidApprox: close to a named TS 28.552 measurement, with documented differences.
	FidApprox Fidelity = "approximation"
	// FidVendor: no 3GPP measurement; an TossiCore (vendor-specific) counter.
	FidVendor Fidelity = "vendor-specific"
)

// Use says what a value is suitable for.
type Use string

const (
	// UseForecast: continuous, stable unit and scope: a candidate MTLF target (still subject to
	// the history and quality gates).
	UseForecast Use = "forecast-candidate"
	// UseMonitor: a monitored KPI or the component of one (ratios are computed from components).
	UseMonitor Use = "monitor"
	// UseDiagnostic: operational diagnostics only, not an analytics input.
	UseDiagnostic Use = "diagnostic"
)

// matcher selects samples by label. Eq: each label equal to the value. Not: each label different
// from every listed value.
type matcher struct {
	Eq  map[string]string
	Not map[string][]string
}

func (m matcher) matches(labels map[string]string) bool {
	for k, v := range m.Eq {
		if labels[k] != v {
			return false
		}
	}
	for k, vs := range m.Not {
		for _, v := range vs {
			if labels[k] == v {
				return false
			}
		}
	}
	return true
}

// def turns the samples of one family into one value.
type def struct {
	NFTypes []string // the target NF types it applies to; empty: every target
	// ExceptNFTypes: NF types a generic (NFTypes empty) definition does not apply to.
	ExceptNFTypes []string
	Family        string
	// Labels is the allow-list of the label keys the family may carry (le and quantile are not
	// labels here). A sample with any other key makes the value missing for the bucket and is
	// counted (Recorder.ObserveCoreKPILabelRejected): a new label is never accepted implicitly.
	// Identifier keys (identifierLabels) may never be listed.
	Labels   []string
	Match    matcher
	Agg      agg
	Quantile float64
	// DistinctLabel is the label counted by aggDistinct.
	DistinctLabel string
	Value         string // the value name in the history point
	// SliceLabel names the label that carries the S-NSSAI: the value is then also written per
	// slice (core_slice_kpi), normalised by NormalizeSnssai.
	SliceLabel string
	// SliceFormat: FormatSnssai or FormatMetricfunc.
	SliceFormat string
	// SliceOnly: the value is written per slice (core_slice_kpi) only, not as an NF total in
	// core_kpi (it does not use one of the 32 values of the core_kpi point).
	SliceOnly bool
	// CauseLabel names the label that carries a bounded cause: the increase is then also written
	// per cause (core_cause) under Procedure, normalised by NormalizeCause.
	CauseLabel string
	Procedure  string
	// Catalogue metadata (CatalogueRows).
	Unit     string
	Scope    string
	Fidelity Fidelity
	Use      Use
	Note     string
}

// identifierLabels may never be in a definition's allow-list: subscriber, session and UE
// identifiers. A family that carries one is denied whole (denied) or rejected per definition.
var identifierLabels = map[string]bool{
	"supi": true, "imsi": true, "suci": true, "gpsi": true, "msisdn": true, "guti": true, "tmsi": true,
	"pei": true, "imei": true, "ue_ip": true, "ip_addr": true, "ue_ipv4": true, "ue_ipv6": true,
	"fseid": true, "seid": true, "teid": true, "pdr": true, "far": true, "qer": true,
	"ran_ue_ngap_id": true, "amf_ue_ngap_id": true, "rnti": true, "pdu_session_id": true,
	"sm_context_ref": true, "ue_id": true, "subscriber": true,
}

// The NF types of the targets.
const (
	NFAMF        = "AMF"
	NFSMF        = "SMF"
	NFUPF        = "UPF"
	NFNRF        = "NRF"
	NFAUSF       = "AUSF"
	NFUDM        = "UDM"
	NFUDR        = "UDR"
	NFPCF        = "PCF"
	NFNSSF       = "NSSF"
	NFMetricfunc = "METRICFUNC"
)

// KnownNFTypes are the target types the definitions cover.
var KnownNFTypes = []string{NFAMF, NFSMF, NFUPF, NFNRF, NFAUSF, NFUDM, NFUDR, NFPCF, NFNSSF, NFMetricfunc}

// Label names, label values and families the definitions repeat.
const (
	lblSnssai    = "snssai"
	lblDirection = "direction"
	lblResult    = "result"
	lblCause     = "cause"
	lblIface     = "iface"
	lblDir       = "dir"

	resultSuccess = "SUCCESS"
	dirOut        = "Out"
	ifaceAccess   = "Access"
	ifaceCore     = "Core"

	famNGAP           = "ngap_messages_total"
	famN11            = "n11_messages_total"
	famSMFPDUSessions = "smf_pdu_sessions"
	famPFCPSessions   = "pfcp_sessions"
	famUPFLatency     = "upf_latency_ns"
)

// The SliceFormat values: "1" or "1-010203" (FormatSnssai), "sd:010203 sst:1" (FormatMetricfunc).
const (
	FormatSnssai     = "snssai"
	FormatMetricfunc = "metricfunc"
)

func nf(t ...string) []string { return t }

func lbl(k ...string) []string { return k }

func eq(kv ...string) matcher {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return matcher{Eq: m}
}

// Label sets of the families, as the supported NF versions expose them (recorded fixture
// testdata/recorded-scrape, or the NF source for families without a series yet).
var (
	lNGAP     = lbl("amf_id", "msg_type", "direction", "result", "reason") // amf metrics/telemetry.go:50
	lSMFMsg   = lbl("smf_id", "msg_type", "direction", "result", "reason") // smf n11/n4/nrf/pcf/udm_messages_total
	lPFCP     = lbl("node_id", "message_type", "direction", "result")      // upf pfcpiface/telemetry
	lPFCPDur  = lbl("node_id", "message_type", "direction")
	lUPFPort  = lbl("iface", "dir")
	lSliceDir = lbl("snssai", "direction")
	lSlDnn    = lbl("snssai", "dnn")
	lQRT      = lbl("query_type", "resource_type", "result")
)

const (
	unitCount   = "count"
	unitSeconds = "s"
	scopeNF     = "NF"
)

var (
	success     = matcher{Eq: map[string]string{lblResult: resultSuccess}}
	notSuccess  = matcher{Not: map[string][]string{lblResult: {resultSuccess}}}
	nfTypesNRF  = []string{"AMF", "AUSF", "NSSF", nfNWDAF, "PCF", "SMF", "UDM", "UDR", "UPF"}
	exceptUPF   = nf(NFUPF) // the UPF target is the pfcp-agent: its fds and goroutines are not load
	ngapProcReq = "out-initiating"
)

// defs is the allow-list. Value names are unique per NF type, at most 32 values a point
// (TestValuesPerNFTypeFit). Ratios are never stored: their numerator and denominator are (see
// derived.go), so that windows can be aggregated.
var defs = []def{
	// Every Go NF: the process collector of client_golang.
	{
		Family: "process_cpu_seconds_total", Agg: aggIncrease, Value: "cpu_seconds", Unit: "CPU s", Scope: scopeNF, Fidelity: FidVendor, Use: UseForecast,
		Note: "process CPU time; the patched NFs' NRF load is the same getrusage source: one feature, not two",
	},
	{Family: "process_resident_memory_bytes", Agg: aggMean, Value: "rss_bytes", Unit: unitBytes, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{Family: "process_open_fds", ExceptNFTypes: exceptUPF, Agg: aggMean, Value: "open_fds", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{Family: "go_goroutines", ExceptNFTypes: exceptUPF, Agg: aggMean, Value: "goroutines", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{Family: "process_start_time_seconds", Agg: aggChanges, Value: "restarts", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},

	// AMF (metrics/telemetry.go v3.3.2; result filled by our patch amf/0006). NGAP is counted per
	// procedure on receipt, and for sent PDUs when they are BUILT (ngap/message/build.go), not on
	// confirmed delivery. Initiating messages have result "", outcomes "success"/"failure".
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq(lblDirection, "in"), Agg: aggIncrease, Value: "ngap_in", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq(lblDirection, "out"), Agg: aggIncrease, Value: "ngap_out", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor, Note: "counted at build time"},
	// Initial Context Setup and Handover Resource Allocation: AMF-initiated (request out, outcome in).
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "InitialContextSetup", lblDirection, "out", lblResult, ""), Agg: aggIncrease, Value: "ics_req", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor, Note: ngapProcReq + ", at build time"},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "InitialContextSetup", lblDirection, "in", lblResult, "success"), Agg: aggIncrease, Value: vIcsOk, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "InitialContextSetup", lblDirection, "in", lblResult, "failure"), Agg: aggIncrease, Value: vIcsFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "HandoverResourceAllocation", lblDirection, "out", lblResult, ""), Agg: aggIncrease, Value: "ho_alloc_req", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor, Note: ngapProcReq + ", at build time"},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "HandoverResourceAllocation", lblDirection, "in", lblResult, "success"), Agg: aggIncrease, Value: vHoAllocOk, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "HandoverResourceAllocation", lblDirection, "in", lblResult, "failure"), Agg: aggIncrease, Value: vHoAllocFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	// NG Setup: gNB-initiated (request in, outcome out at build time).
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "NGSetup", lblDirection, "in", lblResult, ""), Agg: aggIncrease, Value: "ngsetup_req", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "NGSetup", lblDirection, "out", lblResult, "success"), Agg: aggIncrease, Value: vNgsetupOk, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFAMF), Family: famNGAP, Labels: lNGAP, Match: eq("msg_type", "NGSetup", lblDirection, "out", lblResult, "failure"), Agg: aggIncrease, Value: vNgsetupFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFAMF), Family: "amf_ngap_associations", Agg: aggMean, Value: "ngap_associations", Unit: "SCTP associations", Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "NGAP associations at the AMF; equals the gNB count only with one association per gNB and no SCTP load balancer (e.g. sctplb off)",
	},
	{
		NFTypes: nf(NFAMF), Family: "gnb_session_profile", Labels: lbl("id", "ip", "state", "tac"), Match: eq("state", "Connected"), Agg: aggDistinct, DistinctLabel: "id", Value: "gnb_ids_connected", Unit: "gNBs", Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "distinct gNB ids with a Connected series (one series per gNB, association and TAC)",
	},
	{NFTypes: nf(NFAMF), Family: "amf_db_write_dropped_total", Agg: aggIncrease, Value: "db_writes_dropped", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFAMF), Family: "amf_ngap_unknown_sm_context_total", Labels: lbl("message"), Agg: aggIncrease, Value: "ngap_unknown_sm_context", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{
		NFTypes: nf(NFAMF), Family: "amf_registration_attempts_total", Labels: lbl("registration_type", "snssai"), Agg: aggIncrease, Value: "reg_attempts", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitCount, Scope: "NF, requested S-NSSAI", Fidelity: FidVendor, Use: UseMonitor,
		Note: "every registration type (initial, mobility and periodic updating, emergency), re-sent requests counted; not RM.RegInitReq.SNSSAI (TS 28.552 5.2.2.1), which counts initial registrations only",
	},
	{
		NFTypes: nf(NFAMF), Family: "amf_registration_outcomes_total", Labels: lbl("registration_type", "snssai", "result", "cause"), Match: eq(lblResult, "accept"), Agg: aggIncrease, Value: vRegAccepts, SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitCount, Scope: "NF, allowed S-NSSAI", Fidelity: FidVendor, Use: UseMonitor,
		Note: "every registration type, counted when the Accept is built, keyed by ALLOWED S-NSSAI; not RM.RegInitSucc.SNSSAI (TS 28.552 5.2.2.2), which counts initial registrations only",
	},
	{NFTypes: nf(NFAMF), Family: "amf_registration_outcomes_total", Labels: lbl("registration_type", "snssai", "result", "cause"), Match: eq(lblResult, "reject"), Agg: aggIncrease, Value: vRegRejects, SliceLabel: lblSnssai, SliceFormat: FormatSnssai, CauseLabel: lblCause, Procedure: "registration", Unit: unitCount, Scope: "NF, S-NSSAI", Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFAMF), Family: "amf_registered_ues", Labels: lbl("snssai"), Agg: aggMean, Value: "registered_ues", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: "UEs", Scope: scopeSlice, Fidelity: FidApprox, Use: UseForecast,
		Note: "~ RM.RegisteredSubNbrMean.SNSSAI (5.2.1.1), sampled per scrape; do not sum slices",
	},
	{NFTypes: nf(NFAMF), Family: "amf_registered_ues", Labels: lbl("snssai"), Agg: aggMax, Value: "registered_ues_max", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: "UEs", Scope: scopeSlice, Fidelity: FidApprox, Use: UseMonitor, Note: "~ RM.RegisteredSubNbrMax.SNSSAI (5.2.1.2)"},

	// SMF (metrics/telemetry.go v4.3.3; aggregate-only families from our patch smf/0006).
	{NFTypes: nf(NFSMF), Family: famN11, Labels: lSMFMsg, Match: eq(lblDirection, "In"), Agg: aggIncrease, Value: "n11_in", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFSMF), Family: famN11, Labels: lSMFMsg, Match: eq(lblDirection, "In", "msg_type", "CreateSmContext"), Agg: aggIncrease, Value: "sm_create_req", Unit: unitCount, Scope: scopeNF, Fidelity: FidApprox, Use: UseMonitor,
		Note: "~ SM.PduSessionCreationReq (5.3.1.3): CreateSMContext requests received; NF total, no S-NSSAI subcounter",
	},
	{
		NFTypes: nf(NFSMF), Family: famN11, Labels: lSMFMsg, Match: eq(lblDirection, dirOut, "msg_type", "CreateSmContext", lblResult, "Created"), Agg: aggIncrease, Value: vSmCreateOk, Unit: unitCount, Scope: scopeNF, Fidelity: FidApprox, Use: UseMonitor,
		Note: "~ SM.PduSessionCreationSucc (5.3.1.4): successful CreateSMContext response, BEFORE PFCP and N1N2; not end-to-end establishment",
	},
	{
		NFTypes: nf(NFSMF), Family: famN11, Labels: lSMFMsg, Match: matcher{Eq: map[string]string{lblDirection: dirOut, "msg_type": "CreateSmContext"}, Not: map[string][]string{lblResult: {"Created", ""}}}, Agg: aggIncrease, Value: vSmCreateFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidApprox, Use: UseMonitor,
		Note: "~ SM.PduSessionCreationFail (5.3.1.5); the free-text reason is never stored",
	},
	// N4 as the SMF counts it: Out includes responses, retransmissions are not counted, PFCP
	// rejections are not counted as failures. Diagnostics only, never a request failure ratio.
	{
		NFTypes: nf(NFSMF), Family: "n4_messages_total", Labels: lSMFMsg, Match: eq(lblDirection, dirOut), Agg: aggIncrease, Value: "n4_tx_msgs", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "requests and responses sent",
	},
	{
		NFTypes: nf(NFSMF), Family: "n4_messages_total", Labels: lSMFMsg, Match: matcher{Eq: map[string]string{lblDirection: dirOut}, Not: map[string][]string{lblResult: {"Success", ""}}}, Agg: aggIncrease, Value: "n4_tx_errors", Unit: "events", Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "send errors and timeouts (a heartbeat timeout repeats while a UPF is down); not PFCP rejections",
	},
	{NFTypes: nf(NFSMF), Family: "nrf_messages_total", Labels: lSMFMsg, Agg: aggIncrease, Value: "nrf_msgs", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFSMF), Family: "pcf_messages_total", Labels: lSMFMsg, Agg: aggIncrease, Value: "pcf_msgs", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFSMF), Family: "udm_messages_total", Labels: lSMFMsg, Agg: aggIncrease, Value: "udm_msgs", Unit: unitMessages, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{
		NFTypes: nf(NFSMF), Family: famSMFPDUSessions, Labels: lbl("node_id"), Agg: aggMean, Value: "pdu_sessions", Unit: "SM contexts", Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "SM contexts in ANY state; not the active-session count (pdu_active)",
	},
	// UPF restoration outcomes, kept apart (smf metrics/telemetry.go:243-259).
	{NFTypes: nf(NFSMF), Family: famRestoration, Labels: lRestoration, Match: eq("outcome", "restored"), Agg: aggIncrease, Value: vUpfRestRestored, Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFSMF), Family: famRestoration, Labels: lRestoration, Match: eq("outcome", "released"), Agg: aggIncrease, Value: vUpfRestReleased, Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFSMF), Family: famRestoration, Labels: lRestoration, Match: eq("outcome", "release_failed"), Agg: aggIncrease, Value: vUpfRestReleaseFailed, Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseMonitor,
		Note: "refused by the UPF and NOT released (outcome counted by the patched SMF; 0 from an SMF without it)",
	},
	{NFTypes: nf(NFSMF), Family: famRestoration, Labels: lRestoration, Match: eq("outcome", "skipped"), Agg: aggIncrease, Value: "upf_rest_skipped", Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseDiagnostic, Note: "not attempted"},
	{NFTypes: nf(NFSMF), Family: famRestoration, Labels: lRestoration, Match: eq("outcome", "unexaminable"), Agg: aggIncrease, Value: "upf_rest_unexaminable", Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseMonitor, Note: "unknown state: neither success nor failure"},
	{NFTypes: nf(NFSMF), Family: famRestoration, Labels: lRestoration, Match: eq("outcome", "gone"), Agg: aggIncrease, Value: "upf_rest_gone", Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseDiagnostic, Note: "no longer anchored: not an attempt"},
	{NFTypes: nf(NFSMF), Family: "smf_upf_unrestored_sessions", Labels: lbl("id", "upf"), Agg: aggMean, Value: "upf_unrestored", Unit: unitSessions, Scope: scopeAllUPFs, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFSMF), Family: "smf_pdu_session_establishment_attempts_total", Labels: lSlDnn, Agg: aggIncrease, Value: "pdu_est_attempts", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitCount, Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFSMF), Family: "smf_pdu_session_establishment_outcomes_total", Labels: lbl("snssai", "dnn", "result", "cause"), Match: eq(lblResult, "accept"), Agg: aggIncrease, Value: vPduEstAccepts, SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitCount, Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor,
		Note: "NAS Establishment Accept taken by the AMF: a LATER point than SM.PduSessionCreationSucc; not radio-leg success",
	},
	{NFTypes: nf(NFSMF), Family: "smf_pdu_session_establishment_outcomes_total", Labels: lbl("snssai", "dnn", "result", "cause"), Match: eq(lblResult, "reject"), Agg: aggIncrease, Value: vPduEstRejects, SliceLabel: lblSnssai, SliceFormat: FormatSnssai, CauseLabel: lblCause, Procedure: "pdu_establishment", Unit: unitCount, Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFSMF), Family: "smf_pdu_sessions_active", Labels: lSlDnn, Agg: aggMean, Value: "pdu_active", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitSessions, Scope: scopeSlice, Fidelity: FidApprox, Use: UseForecast,
		Note: "~ SM.SessionNbrMean.SNSSAI (5.3.1.1); under-counts after a restart of an SMF that does not restore its active-session count",
	},
	{NFTypes: nf(NFSMF), Family: "smf_pdu_sessions_active", Labels: lSlDnn, Agg: aggMax, Value: "pdu_active_max", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitSessions, Scope: scopeSlice, Fidelity: FidApprox, Use: UseMonitor, Note: "~ SM.SessionNbrMax.SNSSAI (5.3.1.2)"},
	{NFTypes: nf(NFSMF), Family: "smf_pdu_session_releases_total", Labels: lbl("snssai", "dnn", "initiator", "cause"), Agg: aggIncrease, Value: "pdu_releases", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, CauseLabel: lblCause, Procedure: "pdu_release", Unit: unitCount, Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFSMF), Family: famSetup, Labels: lSlDnn, Agg: aggHistSum, Value: vPduSetupSumS, SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitSeconds, Scope: scopeSlice, Fidelity: FidApprox, Use: UseMonitor,
		Note: "~ SM.PduSessionTimeMean (5.3.1.11) numerator: accepts only; ends when the AMF takes the N1N2 transfer",
	},
	{NFTypes: nf(NFSMF), Family: famSetup, Labels: lSlDnn, Agg: aggHistCount, Value: vPduSetupCount, SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitCount, Scope: scopeSlice, Fidelity: FidApprox, Use: UseMonitor},

	// UPF pfcp-agent (pfcpiface/telemetry.go, bess.go v2.6.3; per-slice families from upf/0003).
	// PFCP handler outcome and duration per message type, Incoming only (the handler, including
	// the synchronous BESS rule programming); Outgoing durations are socket writes, kept apart.
	{NFTypes: nf(NFUPF), Family: famPFCPMsgs, Labels: lPFCP, Match: eq(lblDirection, "Incoming", "message_type", msgEst), Agg: aggIncrease, Value: vPfcpEstReq, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: famPFCPMsgs, Labels: lPFCP, Match: eq(lblDirection, "Incoming", "message_type", msgEst, lblResult, "Failure"), Agg: aggIncrease, Value: vPfcpEstFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor, Note: "incoming handler failure, not an end-to-end PFCP failure"},
	{NFTypes: nf(NFUPF), Family: famPFCPMsgs, Labels: lPFCP, Match: eq(lblDirection, "Incoming", "message_type", msgMod), Agg: aggIncrease, Value: vPfcpModReq, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: famPFCPMsgs, Labels: lPFCP, Match: eq(lblDirection, "Incoming", "message_type", msgMod, lblResult, "Failure"), Agg: aggIncrease, Value: vPfcpModFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFUPF), Family: famPFCPDur, Labels: lPFCPDur, Match: eq(lblDirection, "Incoming", "message_type", msgEst), Agg: aggHistSum, Value: vPfcpEstHandleSumS, Unit: unitSeconds, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "handler time incl. BESS programming (bounded by the 1 s PFCP timeout); not an RTT",
	},
	{NFTypes: nf(NFUPF), Family: famPFCPDur, Labels: lPFCPDur, Match: eq(lblDirection, "Incoming", "message_type", msgEst), Agg: aggHistCount, Value: vPfcpEstHandleCount, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: famPFCPDur, Labels: lPFCPDur, Match: eq(lblDirection, "Incoming", "message_type", msgMod), Agg: aggHistSum, Value: vPfcpModHandleSumS, Unit: unitSeconds, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: famPFCPDur, Labels: lPFCPDur, Match: eq(lblDirection, "Incoming", "message_type", msgMod), Agg: aggHistCount, Value: vPfcpModHandleCount, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFUPF), Family: famPFCPDur, Labels: lPFCPDur, Match: eq(lblDirection, "Outgoing"), Agg: aggHistMean, Value: "pfcp_out_write_mean_s", Unit: unitSeconds, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "socket write time of sent PFCP messages; never an RTT",
	},
	{NFTypes: nf(NFUPF), Family: famPFCPSessions, Labels: lbl("node_id"), Agg: aggMean, Value: "pfcp_sessions", Unit: unitSessions, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFUPF), Family: famPFCPSessions, Labels: lbl("node_id"), Agg: aggMax, Value: "pfcp_sessions_max", Unit: unitSessions, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "peak within the minute (the mean hides bursts)",
	},
	{NFTypes: nf(NFUPF), Family: "pfcp_session_duration_seconds", Labels: lbl("node_id"), Agg: aggHistCount, Value: "pfcp_sessions_ended", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	// Port (BESS PMD) counters: L2 frames of all traffic on the port, not user goodput.
	{NFTypes: nf(NFUPF), Family: "upf_bytes_count", Labels: lUPFPort, Match: eq(lblIface, ifaceAccess, lblDir, "rx"), Agg: aggIncrease, Value: "ul_bytes", Unit: unitBytes, Scope: scopeN3, Fidelity: FidApprox, Use: UseMonitor, Note: "~ GTP.InDataOctN3UPF (5.4.1.3) but all frames on the port"},
	{NFTypes: nf(NFUPF), Family: "upf_bytes_count", Labels: lUPFPort, Match: eq(lblIface, ifaceCore, lblDir, "rx"), Agg: aggIncrease, Value: "dl_bytes", Unit: unitBytes, Scope: scopeN6, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: "upf_packets_count", Labels: lUPFPort, Match: eq(lblIface, ifaceAccess, lblDir, "rx"), Agg: aggIncrease, Value: vUlPackets, Unit: unitPackets, Scope: scopeN3, Fidelity: FidApprox, Use: UseMonitor, Note: "~ GTP.InDataPktN3UPF (5.4.1.1) but all frames"},
	{NFTypes: nf(NFUPF), Family: "upf_packets_count", Labels: lUPFPort, Match: eq(lblIface, ifaceCore, lblDir, "rx"), Agg: aggIncrease, Value: vDlPackets, Unit: unitPackets, Scope: scopeN6, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: famUPFDropped, Labels: lUPFPort, Match: eq(lblIface, ifaceAccess, lblDir, "rx"), Agg: aggIncrease, Value: vAccessRxDrop, Unit: unitPackets, Scope: scopeN3, Fidelity: FidVendor, Use: UseMonitor, Note: "frames the NIC could not receive (imissed); never GTP-U loss"},
	{NFTypes: nf(NFUPF), Family: famUPFDropped, Labels: lUPFPort, Match: eq(lblIface, ifaceCore, lblDir, "rx"), Agg: aggIncrease, Value: vCoreRxDrop, Unit: unitPackets, Scope: scopeN6, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: famUPFDropped, Labels: lUPFPort, Match: eq(lblIface, ifaceAccess, lblDir, "tx"), Agg: aggIncrease, Value: "access_tx_drop", Unit: unitPackets, Scope: scopeN3, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUPF), Family: famUPFDropped, Labels: lUPFPort, Match: eq(lblIface, ifaceCore, lblDir, "tx"), Agg: aggIncrease, Value: "core_tx_drop", Unit: unitPackets, Scope: scopeN6, Fidelity: FidVendor, Use: UseDiagnostic},
	// Internal BESS residence time (ingress timestamp to egress measurement), read and CLEARED at
	// each scrape: the NWDAF must stay its only scraper. The Measure module on a port measures
	// packets LEAVING it: Core egress = uplink (N3 -> N6), Access egress = downlink (N6 -> N3).
	// The UPF labels quantiles in percent. Not N3/N6 delay, not RTT, not RFC jitter.
	{NFTypes: nf(NFUPF), Family: famUPFLatency, Labels: lbl(lblIface), Match: eq(lblIface, ifaceCore), Agg: aggQuantile, Quantile: 50, Value: "ul_res_p50_ns", Unit: "ns", Scope: "UPF uplink", Fidelity: FidVendor, Use: UseMonitor, Note: notePerScrape},
	{NFTypes: nf(NFUPF), Family: famUPFLatency, Labels: lbl(lblIface), Match: eq(lblIface, ifaceCore), Agg: aggQuantile, Quantile: 99, Value: "ul_res_p99_ns", Unit: "ns", Scope: "UPF uplink", Fidelity: FidVendor, Use: UseMonitor, Note: notePerScrape},
	{NFTypes: nf(NFUPF), Family: famUPFLatency, Labels: lbl(lblIface), Match: eq(lblIface, ifaceAccess), Agg: aggQuantile, Quantile: 50, Value: "dl_res_p50_ns", Unit: "ns", Scope: "UPF downlink", Fidelity: FidVendor, Use: UseMonitor, Note: notePerScrape},
	{NFTypes: nf(NFUPF), Family: famUPFLatency, Labels: lbl(lblIface), Match: eq(lblIface, ifaceAccess), Agg: aggQuantile, Quantile: 99, Value: "dl_res_p99_ns", Unit: "ns", Scope: "UPF downlink", Fidelity: FidVendor, Use: UseMonitor, Note: notePerScrape},
	{
		NFTypes: nf(NFUPF), Family: "upf_slice_bytes_total", Labels: lSliceDir, Match: eq(lblDirection, "uplink"), Agg: aggIncrease, Value: "slice_ul_bytes", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitBytes, Scope: scopeSlice, Fidelity: FidVendor, Use: UseForecast,
		Note: "inner user-plane bytes per slice before QoS (upf/0003); throughput = 8 x bytes / 60 s",
	},
	{
		NFTypes: nf(NFUPF), Family: "upf_slice_packets_total", Labels: lSliceDir, Match: eq(lblDirection, "uplink"), Agg: aggIncrease, Value: "slice_ul_packets", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, SliceOnly: true, Unit: unitPackets, Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor,
		Note: "per-slice packet rate (BESS cost is per packet); bytes / packets = mean packet size; per slice only",
	},
	{NFTypes: nf(NFUPF), Family: "upf_slice_packets_total", Labels: lSliceDir, Match: eq(lblDirection, "downlink"), Agg: aggIncrease, Value: "slice_dl_packets", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, SliceOnly: true, Unit: unitPackets, Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFUPF), Family: "upf_slice_bytes_total", Labels: lSliceDir, Match: eq(lblDirection, "downlink"), Agg: aggIncrease, Value: "slice_dl_bytes", SliceLabel: lblSnssai, SliceFormat: FormatSnssai, Unit: unitBytes, Scope: scopeSlice, Fidelity: FidVendor, Use: UseForecast, Note: "as slice_ul_bytes"},

	// NRF (v3.1.2). Registration, heartbeat (update) and deregistration are kept apart; the
	// heartbeats per NF type give the heartbeat regularity (derived.go).
	{NFTypes: nf(NFNRF), Family: famNRFReg, Labels: lNRFReg, Match: eq(lblQueryType, "register", lblResult, resultSuccess), Agg: aggIncrease, Value: "nrf_register_ok", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFNRF), Family: famNRFReg, Labels: lNRFReg, Match: matcher{Eq: map[string]string{lblQueryType: "register"}, Not: map[string][]string{lblResult: {resultSuccess}}}, Agg: aggIncrease, Value: "nrf_register_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFNRF), Family: famNRFReg, Labels: lNRFReg, Match: eq(lblQueryType, "deregister"), Agg: aggIncrease, Value: "nrf_deregister", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
	{
		NFTypes: nf(NFNRF), Family: famNRFReg, Labels: lNRFReg, Match: matcher{Eq: map[string]string{lblQueryType: "update"}, Not: map[string][]string{lblResult: {resultSuccess}}}, Agg: aggIncrease, Value: "nrf_hb_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "explicit heartbeat failures only; a MISSING heartbeat is not counted (see heartbeat regularity)",
	},
	// Discovery, without the NWDAF's own polling; an empty result is a SUCCESS in the NRF, so the
	// failure share is a request failure ratio, not a target-not-found ratio.
	{NFTypes: nf(NFNRF), Family: famNRFDisc, Labels: lNRFDisc, Match: matcher{Not: map[string][]string{lblRequestNF: {nfNWDAF}}}, Agg: aggIncrease, Value: vNrfDiscReq, Unit: unitCount, Scope: "NF consumers (no NWDAF)", Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFNRF), Family: famNRFDisc, Labels: lNRFDisc, Match: matcher{Not: map[string][]string{lblRequestNF: {nfNWDAF}, lblResult: {resultSuccess}}}, Agg: aggIncrease, Value: vNrfDiscFail, Unit: unitCount, Scope: "NF consumers (no NWDAF)", Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFNRF), Family: famNRFDisc, Labels: lNRFDisc, Match: eq(lblRequestNF, nfNWDAF), Agg: aggIncrease, Value: "nrf_disc_nwdaf", Unit: unitCount, Scope: "the NWDAF's own polling", Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFNRF), Family: "nrf_subscriptions", Labels: lbl("query_type", lblRequestNF, lblResult), Match: notSuccess, Agg: aggIncrease, Value: "subscriptions_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFNRF), Family: "nrf_subscriptions", Labels: lbl("query_type", lblRequestNF, lblResult), Match: success, Agg: aggIncrease, Value: "subscriptions_ok", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},

	// AUSF (v3.1.2): the counter is incremented when the challenge is ISSUED (or refused), not at
	// the RES* confirmation: it is not an authentication success count.
	{
		NFTypes: nf(NFAUSF), Family: famAUSFAuth, Labels: lAUSF, Match: eq(lblResult, "AUTHORIZED"), Agg: aggIncrease, Value: vAuthChallengeOk, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "authentication challenges issued; NOT completed authentications (needs the AUSF confirmation counter)",
	},
	{
		NFTypes: nf(NFAUSF), Family: famAUSFAuth, Labels: lAUSF, Match: matcher{Not: map[string][]string{lblResult: {"AUTHORIZED"}}}, Agg: aggIncrease, Value: vAuthChallengeFail, CauseLabel: lblResult, Procedure: "auth_challenge", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "challenge requests refused, by bounded result",
	},

	// AUSF confirmation outcomes (AUSF patch: counted at the RES* / EAP response check, once per
	// authentication; absent from an AUSF without the patch, so no value rather than 0).
	{
		NFTypes: nf(NFAUSF), Family: famAUSFConfirm, Labels: lAUSFConfirm, Match: eq(lblResult, "success"), Agg: aggIncrease, Value: vAuthConfirmOK, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "completed authentications (response matched, UDM informed); ~ the complement of AMF.AuthFail/AuthReject (5.2.11), counted at the AUSF",
	},
	{
		NFTypes: nf(NFAUSF), Family: famAUSFConfirm, Labels: lAUSFConfirm, Match: eq(lblResult, "failure"), Agg: aggIncrease, Value: vAuthConfirmFail, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "authentications whose response did not match",
	},
	{
		NFTypes: nf(NFAUSF), Family: famAUSFConfirm, Labels: lAUSFConfirm, Match: eq(lblResult, "udm_error"), Agg: aggIncrease, Value: vAuthConfirmUdmErr, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "response matched but the UDM could not be informed: not completed for the AMF",
	},
	{
		NFTypes: nf(NFAUSF), Family: famAUSFConfirm, Labels: lAUSFConfirm, Match: matcher{Not: map[string][]string{lblResult: {"success", "failure", "udm_error"}}}, Agg: aggIncrease, Value: "auth_confirm_other", CauseLabel: lblResult, Procedure: "auth_confirmation", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "unknown context, repeated or malformed confirmations (by result in core_cause); not authentication outcomes",
	},
	{
		NFTypes: nf(NFAUSF), Family: "ausf_ue_authentication_resynchronisations_total", Agg: aggIncrease, Value: "auth_resyncs", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
		Note: "resynchronisation requests (AUTS): SQN out of range at the USIM",
	},

	// PCF (v3.2.2): create kept apart so the create failure ratio has a matching denominator.
	{NFTypes: nf(NFPCF), Family: famPCFSmPolicy, Labels: lbl("query_type", "dnn", lblResult), Match: eq(lblQueryType, "create", lblResult, resultSuccess), Agg: aggIncrease, Value: vSmpolCreateOk, Unit: unitCount, Scope: scopeDNN, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFPCF), Family: famPCFSmPolicy, Labels: lbl("query_type", "dnn", lblResult), Match: matcher{Eq: map[string]string{lblQueryType: "create"}, Not: map[string][]string{lblResult: {resultSuccess}}}, Agg: aggIncrease, Value: vSmpolCreateFail, Unit: unitCount, Scope: scopeDNN, Fidelity: FidVendor, Use: UseMonitor},
	{NFTypes: nf(NFPCF), Family: famPCFSmPolicy, Labels: lbl("query_type", "dnn", lblResult), Match: matcher{Not: map[string][]string{lblQueryType: {"create"}, lblResult: {resultSuccess}}}, Agg: aggIncrease, Value: "smpol_other_fail", Unit: unitCount, Scope: scopeDNN, Fidelity: FidVendor, Use: UseDiagnostic, Note: "update/delete failures"},
	{NFTypes: nf(NFPCF), Family: "pcf_policy_authorization", Labels: lQRT, Match: notSuccess, Agg: aggIncrease, Value: "policy_auth_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFPCF), Family: "pcf_policy_notify", Labels: lbl(lblResult), Match: matcher{Not: map[string][]string{lblResult: {"delivered"}}}, Agg: aggIncrease, Value: "policy_notify_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},

	// UDM, UDR, NSSF (v3.1.2).
	{NFTypes: nf(NFUDM), Family: "udm_subscriber_data_management", Labels: lbl("query_type", "requested_data_type", lblResult), Match: success, Agg: aggIncrease, Value: "sdm_ok", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUDM), Family: "udm_subscriber_data_management", Labels: lbl("query_type", "requested_data_type", lblResult), Match: notSuccess, Agg: aggIncrease, Value: "sdm_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUDM), Family: "udm_ue_context_management", Labels: lbl("query_type", "requested_data_type", lblResult), Match: success, Agg: aggIncrease, Value: "uecm_ok", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUDM), Family: "udm_ue_context_management", Labels: lbl("query_type", "requested_data_type", lblResult), Match: notSuccess, Agg: aggIncrease, Value: "uecm_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{
		NFTypes: nf(NFUDM), Family: "udm_ue_authentication", Labels: lbl("query_type", lblResult), Match: notSuccess, Agg: aggIncrease, Value: "ueau_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "GenerateAuthData and ConfirmAuth are both counted as create: not an authentication outcome",
	},
	{NFTypes: nf(NFUDR), Family: "udr_subscription_data", Labels: lQRT, Match: success, Agg: aggIncrease, Value: "subscription_ok", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUDR), Family: "udr_subscription_data", Labels: lQRT, Match: notSuccess, Agg: aggIncrease, Value: "subscription_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUDR), Family: "udr_policy_data", Labels: lQRT, Match: notSuccess, Agg: aggIncrease, Value: "policy_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{NFTypes: nf(NFUDR), Family: "udr_application_data", Labels: lQRT, Match: notSuccess, Agg: aggIncrease, Value: "application_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},
	{
		NFTypes: nf(NFNSSF), Family: "nssf_ns_selections", Labels: lbl("nf_id", lblResult, "target_nf_type"), Match: success, Agg: aggIncrease, Value: "selections_ok", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic,
		Note: "target_nf_type is the REQUESTING NF type; not a slice admission",
	},
	{NFTypes: nf(NFNSSF), Family: "nssf_ns_selections", Labels: lbl("nf_id", lblResult, "target_nf_type"), Match: notSuccess, Agg: aggIncrease, Value: "selections_fail", Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseDiagnostic},

	// metricfunc (v2.1.2): the per-slice subscriber gauge built from the SMF Kafka events. Its
	// smf_pdu_sessions has the SMF's name but labels {smf_ip, slice, dnn, upf}.
	{
		NFTypes: nf(NFMetricfunc), Family: famSMFPDUSessions, Labels: lbl("smf_ip", "slice", "dnn", "upf"), Agg: aggMean, Value: "slice_sessions", SliceLabel: "slice", SliceFormat: FormatMetricfunc, Unit: "subscribers", Scope: scopeSlice, Fidelity: FidVendor, Use: UseMonitor,
		Note: "subscribers with an SMF session (Kafka-derived), not sessions",
	},
	{NFTypes: nf(NFMetricfunc), Family: "nf_status", Labels: lbl("Nfname", "nfType"), Agg: aggMean, Value: "nfs_up", Unit: "NFs", Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
}

// Families, labels and message types the definitions above repeat.
const (
	famRestoration = "smf_upf_restoration_sessions_total"
	famUPFDropped  = "upf_dropped_count"
	famPCFSmPolicy = "pcf_smpolicy"
	famSetup       = "smf_pdu_session_setup_duration_seconds"
	famPFCPMsgs    = "pfcp_messages_total"
	famPFCPDur     = "pfcp_messages_duration_seconds"
	famNRFReg      = "nrf_registrations"
	famNRFDisc     = "nrf_nf_instances"
	famAUSFAuth    = "ausf_ue_authentications_total"
	famAUSFConfirm = "ausf_ue_authentication_confirmations_total"
	famSBIServer   = "sbi_server_request_duration_seconds"
	lblQueryType   = "query_type"
	lblRequestNF   = "request_nf_type"
	msgEst         = "Session Establishment Request"
	msgMod         = "Session Modification Request"
	notePerScrape  = "mean over the scrapes of the 15 s window quantiles (the summary is cleared at each read; idle windows skipped); not a quantile of the minute and not packet-weighted"
)

var (
	lRestoration = lbl("id", "upf", "outcome")
	lNRFReg      = lbl("nf_type", lblQueryType, lblResult)
	lNRFDisc     = lbl(lblRequestNF, lblResult, "target_nf_type")
	lAUSF        = lbl("ausf_id", "auth_type", lblResult, "serving_network_name")
	lAUSFConfirm = lbl("auth_type", lblResult)
	lSBIServer   = lbl("route", "method", "status_class")
)

// sbiDefs adds the server-side SBI request duration (the shared router of our NF patches:
// sbi_server_request_duration_seconds{route, method, status_class}) for the instrumented NFs;
// absent from an NF without the patch (no value, never 0).
func init() {
	for _, t := range []string{NFAUSF, NFUDM, NFUDR, NFNSSF, NFPCF} {
		defs = append(defs,
			def{
				NFTypes: nf(t), Family: famSBIServer, Labels: lSBIServer, Agg: aggHistSum, Value: vSBISum, Unit: unitSeconds, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
				Note: "server-side handling time of SBI requests (all routes): numerator of sbi_server_mean_s",
			},
			def{NFTypes: nf(t), Family: famSBIServer, Labels: lSBIServer, Agg: aggHistCount, Value: vSBICount, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor},
			def{
				NFTypes: nf(t), Family: famSBIServer, Labels: lSBIServer, Match: eq("status_class", "5xx"), Agg: aggHistCount, Value: vSBI5xx, Unit: unitCount, Scope: scopeNF, Fidelity: FidVendor, Use: UseMonitor,
				Note: "SBI requests answered 5xx (panics included)",
			},
		)
	}
}

// heartbeatDefs adds one heartbeat (successful NRF update) counter per NF type: nrf_hb_<type>.
func init() {
	for _, t := range nfTypesNRF {
		defs = append(defs, def{
			NFTypes: nf(NFNRF), Family: famNRFReg, Labels: lNRFReg,
			Match: eq(lblQueryType, "update", lblResult, resultSuccess, "nf_type", t),
			Agg:   aggIncrease, Value: "nrf_hb_" + strings.ToLower(t), Unit: unitCount, Scope: "NF type " + t,
			Fidelity: FidVendor, Use: UseMonitor, Note: "successful heartbeats (NFUpdate) of the NF type",
		})
	}
}

// Denied families: UE-level (they carry a SUPI, IMSI, UE IP, F-SEID or PDR ID). Their lines are
// discarded before parsing and counted; a definition may never name one (TestDefsNotDenied).
var denied = map[string]bool{
	"smf_pdu_session_profile":     true, // SMF: id = SUPI, ip = UE IP
	"upf_session_tx_packets":      true, // UPF: fseid, pdr, ue_ip
	"upf_session_rx_packets":      true,
	"upf_session_tx_bytes":        true,
	"upf_session_latency_ns":      true,
	"upf_session_jitter_ns":       true,
	"upf_session_dropped_packets": true,
	"core_subscriber":             true, // metricfunc: imsi, ip_addr
	"viol_subscriber":             true,
}

// deniedPrefixes catch future per-session families of the same kind.
var deniedPrefixes = []string{"upf_session_"}

// Denied reports whether the family is UE-level and must be dropped whole.
func Denied(family string) bool {
	if denied[family] {
		return true
	}
	for _, p := range deniedPrefixes {
		if len(family) >= len(p) && family[:len(p)] == p {
			return true
		}
	}
	return false
}

// defsFor returns the definitions of an NF type.
func defsFor(nfType string) []def {
	var out []def
	for _, d := range defs {
		if len(d.NFTypes) == 0 {
			if !slices.Contains(d.ExceptNFTypes, nfType) {
				out = append(out, d)
			}
			continue
		}
		for _, t := range d.NFTypes {
			if t == nfType {
				out = append(out, d)
				break
			}
		}
	}
	return out
}

// allowedFamilies is the set of families the definitions of nfType read.
func allowedFamilies(nfType string) map[string]bool {
	out := map[string]bool{}
	for _, d := range defsFor(nfType) {
		out[d.Family] = true
	}
	for _, f := range tapOnlyFamilies[nfType] {
		out[f] = true
	}
	return out
}

// tapOnlyFamilies pass the filter for Options.Tap only: they make no history value. The SMF's
// PDU_SES_EST event counter (smf/0007, an internal counter at the exact point the event is raised,
// not a TS 28.552 measurement) is read per SMF instance and DNN by the TOO_FREQUENT_SERVICE_ACCESS
// reconciliation.
var tapOnlyFamilies = map[string][]string{NFSMF: {FamilySMFEstablishedEvents}}

// FamilySMFEstablishedEvents is the SMF's counter of generated PDU_SES_EST events (tapOnlyFamilies).
const FamilySMFEstablishedEvents = "smf_pdu_session_established_events_total"

// Value names that the derived ratios name too.
const (
	vIcsOk                = "ics_ok"
	vIcsFail              = "ics_fail"
	vHoAllocOk            = "ho_alloc_ok"
	vHoAllocFail          = "ho_alloc_fail"
	vNgsetupOk            = "ngsetup_ok"
	vNgsetupFail          = "ngsetup_fail"
	vRegAccepts           = "reg_accepts"
	vRegRejects           = "reg_rejects"
	vSmCreateOk           = "sm_create_ok"
	vSmCreateFail         = "sm_create_fail"
	vPduEstAccepts        = "pdu_est_accepts"
	vPduEstRejects        = "pdu_est_rejects"
	vAccessRxDrop         = "access_rx_drop"
	vCoreRxDrop           = "core_rx_drop"
	vAuthChallengeFail    = "auth_challenge_fail"
	vAuthChallengeOk      = "auth_challenge_ok"
	vSmpolCreateFail      = "smpol_create_fail"
	vSmpolCreateOk        = "smpol_create_ok"
	vUpfRestRestored      = "upf_rest_restored"
	vUpfRestReleased      = "upf_rest_released"
	vUpfRestReleaseFailed = "upf_rest_release_failed"
	vAuthConfirmOK        = "auth_confirm_ok"
	vAuthConfirmFail      = "auth_confirm_fail"
	vAuthConfirmUdmErr    = "auth_confirm_udm_error"
	vSBISum               = "sbi_server_sum_s"
	vSBICount             = "sbi_server_count"
	vSBI5xx               = "sbi_server_5xx"
	vPfcpEstFail          = "pfcp_est_fail"
	vPfcpEstReq           = "pfcp_est_req"
	vPfcpModFail          = "pfcp_mod_fail"
	vPfcpModReq           = "pfcp_mod_req"
	vPfcpEstHandleSumS    = "pfcp_est_handle_sum_s"
	vPfcpEstHandleCount   = "pfcp_est_handle_count"
	vPfcpModHandleSumS    = "pfcp_mod_handle_sum_s"
	vPfcpModHandleCount   = "pfcp_mod_handle_count"
	vPduSetupSumS         = "pdu_setup_sum_s"
	vPduSetupCount        = "pdu_setup_count"
	vNrfDiscFail          = "nrf_disc_fail"
	vNrfDiscReq           = "nrf_disc_req"
	vUlPackets            = "ul_packets"
	vDlPackets            = "dl_packets"
)

// Units, scopes and NF types the definitions repeat.
const (
	nfNWDAF      = "NWDAF"
	unitBytes    = "bytes"
	unitMessages = "messages"
	scopeSlice   = "S-NSSAI"
	scopeAllUPFs = "NF (all UPFs)"
	scopeN3      = "N3 port"
	scopeN6      = "N6 port"
	unitPackets  = "packets"
	scopeDNN     = "NF (DNN)"
	unitSessions = "sessions"
)

// Replaced lists value names that earlier versions stored and that are no longer produced, with
// what replaces them (history written by those versions keeps the old names; there is no
// migration: no analytics read them).
var Replaced = map[string]string{
	"ngap_failures":         "per procedure (ics_*, ho_alloc_*, ngsetup_*); the pooled count had no denominator",
	"gnbs_connected":        "gnb_ids_connected (distinct gNB ids) and ngap_associations",
	"n4_out":                "n4_tx_msgs (diagnostic)",
	"n4_out_fail":           "n4_tx_errors (diagnostic); UPF handler ratio from pfcp_est_*/pfcp_mod_*",
	"pfcp_in":               "pfcp_est_req, pfcp_mod_req (Incoming, per message type)",
	"pfcp_failures":         "pfcp_est_fail, pfcp_mod_fail",
	"pfcp_handling_seconds": "pfcp_est_handle_sum_s/_count, pfcp_mod_handle_sum_s/_count (Incoming); pfcp_out_write_mean_s",
	"access_dropped":        "access_rx_drop, access_tx_drop (per direction: the rx loss ratio needs it)",
	"core_dropped":          "core_rx_drop, core_tx_drop",
	"ul_proc_p50_ns":        "ul_res_p50_ns (Core egress; percent quantile labels)",
	"ul_proc_p99_ns":        "ul_res_p99_ns",
	"dl_proc_p50_ns":        "dl_res_p50_ns (Access egress)",
	"dl_proc_p99_ns":        "dl_res_p99_ns",
	"slice_ul_packets":      "now per slice only (core_slice_kpi), not as an NF total in core_kpi",
	"slice_dl_packets":      "now per slice only (core_slice_kpi)",
	"registrations_ok":      "nrf_register_ok, nrf_hb_<nf type>, nrf_deregister",
	"registrations_fail":    "nrf_register_fail, nrf_hb_fail",
	"discoveries_ok":        "nrf_disc_req, nrf_disc_nwdaf",
	"discoveries_fail":      "nrf_disc_fail",
	"auth_ok":               "auth_challenge_ok (challenges issued, not authentications)",
	"auth_fail":             "auth_challenge_fail",
	"smpolicy_create_ok":    "smpol_create_ok",
	"smpolicy_fail":         "smpol_create_fail, smpol_other_fail",
	"upf_restorations":      "upf_rest_<outcome>",
	"pdu_setup_seconds":     "pdu_setup_sum_s, pdu_setup_count (a mean is derived over any window)",
	"pdu_sessions_max":      "dropped (all-state SM contexts; pdu_active_max is the meaningful peak); its slot holds upf_rest_release_failed",
}
