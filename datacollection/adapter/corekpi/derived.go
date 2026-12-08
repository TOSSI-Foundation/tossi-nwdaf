// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

// Derived KPIs. The collector stores counter increases and histogram sums and counts per minute,
// never a ratio: a ratio over any window is sum(numerator increases) / sum(denominator increases)
// over the buckets of the window where EVERY component is present (a missing component is never
// 0), and undefined when that denominator is 0. Ratios are never averaged.

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Ratio is a derived ratio of core_kpi values of one NF type.
type Ratio struct {
	Name   string
	NFType string
	// Numerator and Denominator are sums of value names.
	Numerator, Denominator []string
	// Kind: KindRatio (0..1) or "mean" (a mean from a histogram sum and count).
	Kind     string
	Unit     string
	Fidelity Fidelity
	Note     string
}

// Kinds of a derived value.
const (
	KindRatio = "ratio" // 0..1
	KindMean  = "mean"  // a mean from a histogram sum and count
)

// Ratios are the defensible derived KPIs.
var Ratios = []Ratio{
	{
		Name: "ics_success_ratio", NFType: NFAMF, Numerator: []string{vIcsOk}, Denominator: []string{vIcsOk, vIcsFail}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "Initial Context Setup success over outcomes received (requests are counted at build time; unanswered ones are not in the denominator)",
	},
	{
		Name: "ho_alloc_success_ratio", NFType: NFAMF, Numerator: []string{vHoAllocOk}, Denominator: []string{vHoAllocOk, vHoAllocFail}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "Handover Resource Allocation success over outcomes received",
	},
	{
		Name: "ngsetup_success_ratio", NFType: NFAMF, Numerator: []string{vNgsetupOk}, Denominator: []string{vNgsetupOk, vNgsetupFail}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "NG Setup success over the outcomes the AMF built",
	},
	{
		Name: "reg_accept_ratio", NFType: NFAMF, Numerator: []string{vRegAccepts}, Denominator: []string{vRegAccepts, vRegRejects}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "registration accepts over accepts + rejects; Authentication Reject and T3550 expiry have no outcome; valid per slice only when requested = allowed S-NSSAI",
	},
	{
		Name: "sm_create_success_ratio", NFType: NFSMF, Numerator: []string{vSmCreateOk}, Denominator: []string{vSmCreateOk, vSmCreateFail}, Kind: KindRatio, Fidelity: FidApprox,
		Note: "~ SM.PduSessionCreationSucc / (Succ + Fail) (TS 28.552 5.3.1.4-5): CreateSMContext stage only, NOT end-to-end establishment",
	},
	{
		Name: "pdu_est_accept_ratio", NFType: NFSMF, Numerator: []string{vPduEstAccepts}, Denominator: []string{vPduEstAccepts, vPduEstRejects}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "NAS Establishment Accept taken by the AMF over accepts + rejects; radio leg excluded; not SESS_SUCC_RATIO",
	},
	{
		Name: "pdu_setup_mean_s", NFType: NFSMF, Numerator: []string{vPduSetupSumS}, Denominator: []string{vPduSetupCount}, Kind: KindMean, Unit: "s", Fidelity: FidApprox,
		Note: "~ SM.PduSessionTimeMean (5.3.1.11): accepted sessions, until the N1N2 transfer",
	},
	{
		Name: "upf_restoration_success_ratio", NFType: NFSMF, Numerator: []string{vUpfRestRestored}, Denominator: []string{vUpfRestRestored, vUpfRestReleased, vUpfRestReleaseFailed}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "restored over restored + refused (released or not); skipped and gone were not attempted; unexaminable sessions were sent but their outcome is unknown and is reported apart (upf_rest_unexaminable)",
	},
	{
		Name: "pfcp_est_handler_failure_ratio", NFType: NFUPF, Numerator: []string{vPfcpEstFail}, Denominator: []string{vPfcpEstReq}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "Session Establishment Requests whose UPF handler failed; not an end-to-end PFCP failure rate",
	},
	{Name: "pfcp_mod_handler_failure_ratio", NFType: NFUPF, Numerator: []string{vPfcpModFail}, Denominator: []string{vPfcpModReq}, Kind: KindRatio, Fidelity: FidVendor},
	{
		Name: "pfcp_est_handle_mean_s", NFType: NFUPF, Numerator: []string{vPfcpEstHandleSumS}, Denominator: []string{vPfcpEstHandleCount}, Kind: KindMean, Unit: "s", Fidelity: FidVendor,
		Note: "UPF handler time of Session Establishment Requests, incl. BESS programming; not an RTT",
	},
	{Name: "pfcp_mod_handle_mean_s", NFType: NFUPF, Numerator: []string{vPfcpModHandleSumS}, Denominator: []string{vPfcpModHandleCount}, Kind: KindMean, Unit: "s", Fidelity: FidVendor},
	{
		Name: "access_rx_loss_ratio", NFType: NFUPF, Numerator: []string{vAccessRxDrop}, Denominator: []string{vUlPackets, vAccessRxDrop}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "frames the N3 NIC could not receive over frames offered (imissed is not in ipackets); NOT GTP-U loss",
	},
	{Name: "core_rx_loss_ratio", NFType: NFUPF, Numerator: []string{vCoreRxDrop}, Denominator: []string{vDlPackets, vCoreRxDrop}, Kind: KindRatio, Fidelity: FidVendor},
	{
		Name: "nrf_discovery_request_failure_ratio", NFType: NFNRF, Numerator: []string{vNrfDiscFail}, Denominator: []string{vNrfDiscReq}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "rejected or failed discovery requests of NF consumers (the NWDAF's own polling excluded); an empty result is a success: not a target-not-found ratio",
	},
	{Name: "smpol_create_failure_ratio", NFType: NFPCF, Numerator: []string{vSmpolCreateFail}, Denominator: []string{vSmpolCreateOk, vSmpolCreateFail}, Kind: KindRatio, Fidelity: FidVendor},
	{
		Name: "auth_confirmation_success_ratio", NFType: NFAUSF, Numerator: []string{vAuthConfirmOK}, Denominator: []string{vAuthConfirmOK, vAuthConfirmFail, vAuthConfirmUdmErr}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "authentications completed over authentication outcomes at the AUSF confirmation (AUSF patch); unknown, repeated and malformed confirmations are not outcomes",
	},
	{
		Name: "auth_challenge_failure_ratio", NFType: NFAUSF, Numerator: []string{vAuthChallengeFail}, Denominator: []string{vAuthChallengeOk, vAuthChallengeFail}, Kind: KindRatio, Fidelity: FidVendor,
		Note: "challenge requests refused; NOT an authentication failure ratio",
	},
}

// sbiRatios: the mean server-side SBI handling time and the 5xx share, for each NF with the
// shared router.
func init() {
	for _, t := range []string{NFAUSF, NFUDM, NFUDR, NFNSSF, NFPCF} {
		Ratios = append(Ratios,
			Ratio{
				Name: "sbi_server_mean_s_" + strings.ToLower(t), NFType: t, Numerator: []string{vSBISum}, Denominator: []string{vSBICount}, Kind: KindMean, Unit: "s", Fidelity: FidVendor,
				Note: "mean server-side SBI handling time (not a client-observed latency)",
			},
			Ratio{Name: "sbi_server_5xx_ratio_" + strings.ToLower(t), NFType: t, Numerator: []string{vSBI5xx}, Denominator: []string{vSBICount}, Kind: KindRatio, Fidelity: FidVendor},
		)
	}
}

// Unsupported names ratios that are asked for but cannot be derived from the telemetry, with the
// reason. LookupRatio returns ErrUnsupported for them.
var Unsupported = map[string]string{
	"ngap_failure_ratio":                  "ngap failures of both directions have no common denominator; use the per-procedure ratios",
	"pdu_session_resource_setup_success":  "NGAP PDU Session Resource Setup has no UnsuccessfulOutcome: per-session failures are inside the response lists and not counted",
	"pdu_session_resource_modify_success": "as PDU Session Resource Setup: no failure outcome is counted",
	"paging_success_ratio":                "no Service Request counter; InitialUEMessage covers every initial NAS message",
	"path_switch_success_ratio":           "PathSwitchRequestFailure is never counted",
	"n4_request_failure_ratio":            "the SMF's Out includes responses, retransmissions are not counted and PFCP rejections are not failures",
	"authentication_success_ratio":        "ausf_ue_authentications_total counts challenge issuance, not completion: use auth_confirmation_success_ratio (AUSF confirmation counter)",
	"heartbeat_success_ratio":             "a missing heartbeat is not counted; use HeartbeatRegularity",
	"nrf_target_not_found_ratio":          "an empty discovery result is counted as SUCCESS",
	"n3_packet_loss_ratio":                "TS 28.552 N3 loss counts missing GTP-U sequence numbers; UPF NIC and pipeline drops are not that",
}

// ErrUnsupported: the ratio cannot be derived from the available telemetry.
var ErrUnsupported = errors.New("corekpi: ratio not derivable")

// LookupRatio returns a derived ratio by name.
func LookupRatio(name string) (Ratio, error) {
	for _, r := range Ratios {
		if r.Name == name {
			return r, nil
		}
	}
	if why, ok := Unsupported[name]; ok {
		return Ratio{}, fmt.Errorf("%w: %s: %s", ErrUnsupported, name, why)
	}
	return Ratio{}, fmt.Errorf("corekpi: unknown ratio %q", name)
}

// WindowValue computes a ratio over the per-minute value maps of a window (the Values of the
// core_kpi or core_slice_kpi points of one subject). A bucket counts only when every component is
// present in it. ok is false when no bucket qualifies or the denominator is 0.
func (r Ratio) WindowValue(buckets []map[string]float64) (v float64, used int, ok bool) {
	var num, den float64
	for _, b := range buckets {
		if !hasAll(b, r.Numerator) || !hasAll(b, r.Denominator) {
			continue
		}
		num += sum(b, r.Numerator)
		den += sum(b, r.Denominator)
		used++
	}
	if used == 0 || den <= 0 {
		return 0, used, false
	}
	return num / den, used, true
}

func hasAll(b map[string]float64, names []string) bool {
	for _, n := range names {
		if _, ok := b[n]; !ok {
			return false
		}
	}
	return true
}

func sum(b map[string]float64, names []string) float64 {
	s := 0.0
	for _, n := range names {
		s += b[n]
	}
	return s
}

// HeartbeatRegularity is the successful NRF heartbeats of an NF type over the heartbeats expected
// from its registered instances in the window: instances x window / keep-alive period (the NRF's
// nfKeepAliveTime, from the deployment configuration, not a constant). About 1 when every instance
// heartbeats on time; below 1 when heartbeats are missing. It is not a heartbeat success ratio
// (explicit failures are counted apart, nrf_hb_fail) and says nothing else about NF health.
func HeartbeatRegularity(heartbeats float64, instances int, window, keepAlive time.Duration) (float64, bool) {
	if instances <= 0 || window <= 0 || keepAlive <= 0 {
		return 0, false
	}
	expected := float64(instances) * window.Seconds() / keepAlive.Seconds()
	if expected <= 0 {
		return 0, false
	}
	return heartbeats / expected, true
}
