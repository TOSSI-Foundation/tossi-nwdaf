// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package corekpi

// Regression tests of the ingestion rules of each NF family, the label allow-list, the derived
// ratios and the recorded fixtures. Expositions written here are SYNTHETIC, in the shape of the
// live ones; testdata/recorded-scrape is a recorded, identifier-filtered scrape of a test
// deployment.

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

var tm = func(minute, sec int) time.Time { return time.Date(2026, 11, 25, 10, minute, sec, 0, time.UTC) }

// run feeds expositions of one NF type at the given times and returns the core_kpi values by
// minute (and all points). bodies[i] is scraped at times[i]; an empty body is a failed scrape.
func run(t *testing.T, nfType string, times []time.Time, bodies []string) (map[int]map[string]float64, []store.HistoryPoint, *rec) {
	t.Helper()
	tgt := Target{Name: strings.ToLower(nfType), NFType: nfType, URL: "http://127.0.0.1:1/metrics"}
	r := &rec{scrapes: map[string]int{}, denied: map[string]int{}}
	c, err := New(Options{Targets: []Target{tgt}, Recorder: r})
	if err != nil {
		t.Fatal(err)
	}
	for i, body := range bodies {
		if body == "" {
			c.Accumulate(tgt, times[i], nil, false)
			continue
		}
		out, _, err := Filter(strings.NewReader(body), allowedFamilies(nfType))
		if err != nil {
			t.Fatal(err)
		}
		fams, err := Parse(out)
		if err != nil {
			t.Fatal(err)
		}
		c.Accumulate(tgt, times[i], fams, true)
	}
	pts := c.TakePoints(times[len(times)-1].Add(2 * time.Minute))
	got := map[int]map[string]float64{}
	for _, p := range pts {
		if err := store.ValidateHistoryPoint(p); err != nil {
			t.Errorf("invalid point: %v", err)
		}
		if p.Series == store.SeriesCoreKPI {
			got[p.Start.Minute()] = p.Values
		}
	}
	return got, pts, r
}

// three scrapes: a baseline at 10:00 (partial minute) and two in 10:01.
var threeTimes = []time.Time{tm(0, 30), tm(1, 0), tm(1, 30)}

func missing(t *testing.T, v map[string]float64, names ...string) {
	t.Helper()
	for _, n := range names {
		if x, ok := v[n]; ok {
			t.Errorf("%s = %v, want missing", n, x)
		}
	}
}

func want(t *testing.T, v map[string]float64, kv map[string]float64) {
	t.Helper()
	for k, x := range kv {
		if got, ok := v[k]; !ok || math.Abs(got-x) > 1e-9 {
			t.Errorf("%s = %v (present %v), want %v", k, got, ok, x)
		}
	}
}

// --- UPF residence-time quantiles ------------------------------------------------------------

func upfLatency(coreP50, coreP99, accessP50, accessP99 float64) string {
	return fmt.Sprintf(`# TYPE upf_latency_ns summary
upf_latency_ns{iface="Access",quantile="50"} %g
upf_latency_ns{iface="Access",quantile="99"} %g
upf_latency_ns{iface="Access",quantile="100"} 99999
upf_latency_ns_sum{iface="Access"} 1000
upf_latency_ns_count{iface="Access"} 10
upf_latency_ns{iface="Core",quantile="50"} %g
upf_latency_ns{iface="Core",quantile="99"} %g
upf_latency_ns_sum{iface="Core"} 1000
upf_latency_ns_count{iface="Core"} 10
`, accessP50, accessP99, coreP50, coreP99)
}

func TestUPFResidenceQuantilesAndDirection(t *testing.T) {
	got, _, _ := run(t, NFUPF, []time.Time{tm(1, 0), tm(1, 30)}, []string{upfLatency(1000, 3000, 2000, 8000), upfLatency(1200, 3400, 2200, 8400)})
	v := got[1]
	// Core egress = uplink, Access egress = downlink; percent labels; mean of the per-scrape values.
	want(t, v, map[string]float64{"ul_res_p50_ns": 1100, valULResP99: 3200, "dl_res_p50_ns": 2100, "dl_res_p99_ns": 8200})
	missing(t, v, "ul_proc_p50_ns", "dl_proc_p99_ns")
}

// --- PFCP handler time apart from socket writes ----------------------------------------------

func pfcpScrape(estCount int, estSum, outSum float64, estFail int) string {
	return fmt.Sprintf(`# TYPE pfcp_messages_duration_seconds histogram
pfcp_messages_duration_seconds_bucket{direction="Incoming",message_type="Session Establishment Request",node_id="192.0.2.10",le="+Inf"} %d
pfcp_messages_duration_seconds_sum{direction="Incoming",message_type="Session Establishment Request",node_id="192.0.2.10"} %g
pfcp_messages_duration_seconds_count{direction="Incoming",message_type="Session Establishment Request",node_id="192.0.2.10"} %d
pfcp_messages_duration_seconds_bucket{direction="Outgoing",message_type="Session Establishment Response",node_id="192.0.2.10",le="+Inf"} %d
pfcp_messages_duration_seconds_sum{direction="Outgoing",message_type="Session Establishment Response",node_id="192.0.2.10"} %g
pfcp_messages_duration_seconds_count{direction="Outgoing",message_type="Session Establishment Response",node_id="192.0.2.10"} %d
# TYPE pfcp_messages_total counter
pfcp_messages_total{direction="Incoming",message_type="Session Establishment Request",node_id="192.0.2.10",result="Success"} %d
pfcp_messages_total{direction="Incoming",message_type="Session Establishment Request",node_id="192.0.2.10",result="Failure"} %d
pfcp_messages_total{direction="Outgoing",message_type="Session Establishment Response",node_id="192.0.2.10",result="Success"} %d
`, estCount, estSum, estCount, estCount, outSum, estCount, estCount-estFail, estFail, estCount)
}

func TestPFCPIncomingHandlerOnly(t *testing.T) {
	a, _, _ := run(t, NFUPF, threeTimes, []string{pfcpScrape(10, 1, 0.001, 0), pfcpScrape(14, 1.2, 0.002, 0), pfcpScrape(20, 1.5, 0.003, 1)})
	// A huge outgoing write time must not move the incoming handler values.
	b, _, _ := run(t, NFUPF, threeTimes, []string{pfcpScrape(10, 1, 0.001, 0), pfcpScrape(14, 1.2, 50, 0), pfcpScrape(20, 1.5, 900, 1)})
	for name, v := range map[string]map[string]float64{"normal": a[1], "slow writes": b[1]} {
		t.Run(name, func(t *testing.T) {
			want(t, v, map[string]float64{"pfcp_est_handle_sum_s": 0.5, "pfcp_est_handle_count": 10, "pfcp_est_req": 10, "pfcp_est_fail": 1})
			missing(t, v, "pfcp_handling_seconds")
		})
	}
	if b[1]["pfcp_out_write_mean_s"] < 10 {
		t.Errorf("outgoing write mean %v", b[1]["pfcp_out_write_mean_s"])
	}
	r := mustRatio(t, "pfcp_est_handle_mean_s")
	if m, _, ok := r.WindowValue([]map[string]float64{a[1]}); !ok || math.Abs(m-0.05) > 1e-9 {
		t.Errorf("handler mean %v %v", m, ok)
	}
}

// --- gNBs, associations and TACs --------------------------------------------------------------

func TestDistinctGNBs(t *testing.T) {
	body := `# TYPE amf_ngap_associations gauge
amf_ngap_associations 3
# TYPE gnb_session_profile gauge
gnb_session_profile{id="gnb1",ip="192.0.2.10:100",state="Connected",tac="000001"} 1
gnb_session_profile{id="gnb1",ip="192.0.2.10:100",state="Connected",tac="000002"} 1
gnb_session_profile{id="gnb1",ip="192.0.2.10:101",state="Connected",tac="000001"} 1
gnb_session_profile{id="gnb1",ip="192.0.2.10:99",state="Connected",tac="000001"} 0
gnb_session_profile{id="gnb1",ip="192.0.2.10:99",state="Disconnected",tac="000001"} 1
gnb_session_profile{id="gnb2",ip="192.0.2.11:100",state="Connected",tac="000003"} 1
gnb_session_profile{id="gnb3",ip="192.0.2.12:100",state="Disconnected",tac="000003"} 1
`
	got, _, _ := run(t, NFAMF, []time.Time{tm(1, 0), tm(1, 30)}, []string{body, body})
	// gnb1 serves two TACs over two associations: one gNB. gnb3 is disconnected.
	want(t, got[1], map[string]float64{"gnb_ids_connected": 2, "ngap_associations": 3})
	missing(t, got[1], "gnbs_connected")
}

// --- NGAP per procedure -------------------------------------------------------------------------

func ngap(icsReq, icsOK, icsFail, ngsReq, ngsOK, pduSetup int) string {
	l := func(msg, dir, res string, n int) string {
		return fmt.Sprintf("ngap_messages_total{amf_id=\"a\",direction=\"%s\",msg_type=\"%s\",reason=\"\",result=\"%s\"} %d\n", dir, msg, res, n)
	}
	return "# TYPE ngap_messages_total counter\n" +
		l("InitialContextSetup", "out", "", icsReq) + l("InitialContextSetup", "in", "success", icsOK) + l("InitialContextSetup", "in", "failure", icsFail) +
		l("NGSetup", "in", "", ngsReq) + l("NGSetup", "out", "success", ngsOK) +
		l("PDUSessionResourceSetup", "out", "", pduSetup) + l("PDUSessionResourceSetup", "in", "success", pduSetup)
}

func TestNGAPPerProcedure(t *testing.T) {
	got, _, _ := run(t, NFAMF, threeTimes, []string{ngap(10, 9, 1, 1, 1, 5), ngap(14, 12, 2, 1, 1, 9), ngap(20, 16, 3, 2, 2, 12)})
	v := got[1]
	want(t, v, map[string]float64{
		"ics_req": 10, "ics_ok": 7, "ics_fail": 2, "ngsetup_req": 1, "ngsetup_ok": 1, "ngsetup_fail": 0,
		"ho_alloc_req": 0, "ho_alloc_ok": 0, "ho_alloc_fail": 0,
	})
	missing(t, v, "ngap_failures")
	r := mustRatio(t, "ics_success_ratio")
	if x, _, ok := r.WindowValue([]map[string]float64{v}); !ok || math.Abs(x-7.0/9) > 1e-9 {
		t.Errorf("ICS success %v %v", x, ok)
	}
	// No handover happened: the denominator is 0, the ratio is undefined, never 0.
	r = mustRatio(t, "ho_alloc_success_ratio")
	if x, _, ok := r.WindowValue([]map[string]float64{v}); ok {
		t.Errorf("handover ratio %v with a zero denominator", x)
	}
	for _, name := range []string{"pdu_session_resource_setup_success", "pdu_session_resource_modify_success", "paging_success_ratio", "path_switch_success_ratio", "ngap_failure_ratio"} {
		if _, err := LookupRatio(name); !errors.Is(err, ErrUnsupported) {
			t.Errorf("%s: %v, want ErrUnsupported", name, err)
		}
	}
}

// --- N4 diagnostics, UPF handler ratio ----------------------------------------------------------

func TestN4NotARatio(t *testing.T) {
	body := func(out, outFail int) string {
		return fmt.Sprintf(`# TYPE n4_messages_total counter
n4_messages_total{direction="Out",msg_type="Session Establishment Request",reason="",result="Success",smf_id="s"} %d
n4_messages_total{direction="Out",msg_type="Heartbeat Request",reason="Timeout seq 4711",result="Failure",smf_id="s"} %d
`, out, outFail)
	}
	got, pts, _ := run(t, NFSMF, threeTimes, []string{body(10, 0), body(15, 2), body(18, 5)})
	want(t, got[1], map[string]float64{"n4_tx_msgs": 13, "n4_tx_errors": 5})
	missing(t, got[1], "n4_out", "n4_out_fail")
	if _, err := LookupRatio("n4_request_failure_ratio"); !errors.Is(err, ErrUnsupported) {
		t.Errorf("N4 ratio: %v", err)
	}
	for _, p := range pts {
		for k, v := range p.Subject {
			if strings.Contains(v, "4711") || strings.Contains(v, "Timeout") {
				t.Errorf("free-text reason stored in subject %s=%s", k, v)
			}
		}
	}
}

// --- NRF registration, heartbeats, deregistration -----------------------------------------------

func nrfScrape(hbAMF, hbSMF, reg, dereg, hbFail int, discNWDAF, discAMF, discAMFFail int) string {
	return fmt.Sprintf(`# TYPE nrf_registrations counter
nrf_registrations{nf_type="AMF",query_type="update",result="SUCCESS"} %d
nrf_registrations{nf_type="SMF",query_type="update",result="SUCCESS"} %d
nrf_registrations{nf_type="SMF",query_type="update",result="FAILURE"} %d
nrf_registrations{nf_type="AMF",query_type="register",result="SUCCESS"} %d
nrf_registrations{nf_type="NWDAF",query_type="deregister",result="SUCCESS"} %d
# TYPE nrf_nf_instances counter
nrf_nf_instances{request_nf_type="NWDAF",result="SUCCESS",target_nf_type="AMF"} %d
nrf_nf_instances{request_nf_type="AMF",result="SUCCESS",target_nf_type="SMF"} %d
nrf_nf_instances{request_nf_type="AMF",result="FAILURE",target_nf_type="SMF"} %d
`, hbAMF, hbSMF, hbFail, reg, dereg, discNWDAF, discAMF, discAMFFail)
}

func TestHeartbeatsApartFromRegistrations(t *testing.T) {
	// Heartbeat-heavy: thousands of updates, one registration.
	got, _, _ := run(t, NFNRF, threeTimes, []string{
		nrfScrape(4000, 4000, 1, 0, 0, 900, 50, 0), nrfScrape(4001, 4001, 1, 0, 0, 910, 52, 0), nrfScrape(4002, 4001, 2, 1, 1, 920, 55, 1),
	})
	v := got[1]
	want(t, v, map[string]float64{"nrf_hb_amf": 2, "nrf_hb_smf": 1, "nrf_hb_fail": 1, "nrf_register_ok": 1, "nrf_deregister": 1})
	missing(t, v, "registrations_ok", "registrations_fail")
	// One AMF instance, 1 minute, keep-alive 60 s (from the deployment): 2 heartbeats = 2.0.
	if x, ok := HeartbeatRegularity(v["nrf_hb_amf"], 1, time.Minute, 60*time.Second); !ok || x != 2 {
		t.Errorf("regularity %v %v", x, ok)
	}
	if x, ok := HeartbeatRegularity(v["nrf_hb_smf"], 2, time.Minute, 30*time.Second); !ok || x != 0.25 {
		t.Errorf("regularity with keep-alive 30 s %v %v", x, ok)
	}
	if _, ok := HeartbeatRegularity(3, 0, time.Minute, time.Minute); ok {
		t.Error("regularity without registered instances")
	}
	if _, err := LookupRatio("heartbeat_success_ratio"); !errors.Is(err, ErrUnsupported) {
		t.Error("heartbeat success ratio must be refused")
	}
}

// --- discovery without the NWDAF's own polling ------------------------------------------------

func TestDiscoveryWithoutSelfPolling(t *testing.T) {
	got, _, _ := run(t, NFNRF, threeTimes, []string{
		nrfScrape(0, 0, 0, 0, 0, 900, 50, 0), nrfScrape(0, 0, 0, 0, 0, 990, 52, 0), nrfScrape(0, 0, 0, 0, 0, 1080, 55, 1),
	})
	v := got[1]
	// The NWDAF's 180 polls are kept apart; 5 consumer requests, 1 rejected. An empty successful
	// discovery result is a SUCCESS in the NRF and stays one.
	want(t, v, map[string]float64{"nrf_disc_nwdaf": 180, "nrf_disc_req": 6, "nrf_disc_fail": 1})
	r := mustRatio(t, "nrf_discovery_request_failure_ratio")
	if x, _, ok := r.WindowValue([]map[string]float64{v}); !ok || math.Abs(x-1.0/6) > 1e-9 {
		t.Errorf("discovery request failure %v", x)
	}
	if _, err := LookupRatio("nrf_target_not_found_ratio"); !errors.Is(err, ErrUnsupported) {
		t.Error("target-not-found ratio must be refused")
	}
}

// --- AUSF challenge semantics ------------------------------------------------------------------

func TestAuthenticationChallengeNotSuccess(t *testing.T) {
	body := func(ok, refused int) string {
		return fmt.Sprintf(`# TYPE ausf_ue_authentications_total counter
ausf_ue_authentications_total{ausf_id="x",auth_type="5G_AKA",result="AUTHORIZED",serving_network_name="5G:mnc001.mcc001.3gppnetwork.org"} %d
ausf_ue_authentications_total{ausf_id="x",auth_type="5G_AKA",result="SERVING_NETWORK_NOT_AUTHORIZED",serving_network_name="5G:mnc001.mcc001.3gppnetwork.org"} %d
`, ok, refused)
	}
	got, pts, _ := run(t, NFAUSF, threeTimes, []string{body(10, 0), body(15, 1), body(19, 2)})
	want(t, got[1], map[string]float64{"auth_challenge_ok": 9, "auth_challenge_fail": 2})
	missing(t, got[1], "auth_ok", "auth_fail")
	if _, err := LookupRatio("authentication_success_ratio"); !errors.Is(err, ErrUnsupported) {
		t.Error("an authentication success ratio must be refused")
	}
	causes := 0
	for _, p := range pts {
		if p.Series == store.SeriesCoreCause && p.Subject[store.SubjectProcedure] == "auth_challenge" {
			causes++
		}
	}
	if causes != 1 {
		t.Errorf("auth_challenge causes %d", causes)
	}
}

// --- PCF create, SMF restoration outcomes ----------------------------------------------------

func TestOutcomeSplits(t *testing.T) {
	pcf := func(ok, fail, delFail int) string {
		return fmt.Sprintf(`# TYPE pcf_smpolicy counter
pcf_smpolicy{dnn="internet",query_type="create",result="SUCCESS"} %d
pcf_smpolicy{dnn="internet",query_type="create",result="FAILURE"} %d
pcf_smpolicy{dnn="internet",query_type="delete",result="FAILURE"} %d
`, ok, fail, delFail)
	}
	got, _, _ := run(t, NFPCF, threeTimes, []string{pcf(10, 0, 0), pcf(15, 1, 3), pcf(18, 1, 3)})
	want(t, got[1], map[string]float64{"smpol_create_ok": 8, "smpol_create_fail": 1, "smpol_other_fail": 3})
	r := mustRatio(t, "smpol_create_failure_ratio")
	if x, _, ok := r.WindowValue([]map[string]float64{got[1]}); !ok || math.Abs(x-1.0/9) > 1e-9 {
		t.Errorf("create failure %v", x)
	}

	rest := func(n map[string]int) string {
		s := "# TYPE smf_upf_restoration_sessions_total counter\n"
		for _, o := range []string{"restored", "released", "skipped", "unexaminable", "gone"} {
			s += fmt.Sprintf("smf_upf_restoration_sessions_total{id=\"s\",outcome=%q,upf=\"upf\"} %d\n", o, n[o])
		}
		return s
	}
	zero := map[string]int{}
	after := map[string]int{"restored": 6, "released": 2, "skipped": 5, "unexaminable": 1, "gone": 9}
	got, _, _ = run(t, NFSMF, threeTimes, []string{rest(zero), rest(zero), rest(after)})
	want(t, got[1], map[string]float64{"upf_rest_restored": 6, "upf_rest_released": 2, "upf_rest_skipped": 5, "upf_rest_unexaminable": 1, "upf_rest_gone": 9})
	missing(t, got[1], "upf_restorations")
	r = mustRatio(t, "upf_restoration_success_ratio")
	if x, _, ok := r.WindowValue([]map[string]float64{got[1]}); !ok || x != 0.75 {
		t.Errorf("restoration success %v: skipped, gone and unexaminable must not be in the denominator", x)
	}
}

// --- label allow-list ----------------------------------------------------------------------------

func TestAllowListRejectsUnexpectedLabels(t *testing.T) {
	for _, d := range defs {
		for _, k := range d.Labels {
			if identifierLabels[k] {
				t.Errorf("%s/%s allows identifier label %s", d.Family, d.Value, k)
			}
		}
	}
	good := `# TYPE amf_registered_ues gauge
amf_registered_ues{snssai="1-010203"} 5
# TYPE process_cpu_seconds_total counter
process_cpu_seconds_total 10
`
	withSupi := `# TYPE amf_registered_ues gauge
amf_registered_ues{snssai="1-010203",supi="` + testids.SUPI(921) + `"} 5
# TYPE process_cpu_seconds_total counter
process_cpu_seconds_total 11
`
	withNew := `# TYPE amf_registered_ues gauge
amf_registered_ues{snssai="1-010203",zone="a"} 5
# TYPE process_cpu_seconds_total counter
process_cpu_seconds_total 12
`
	times := []time.Time{tm(0, 30), tm(1, 0), tm(2, 0), tm(3, 0), tm(4, 0)}
	got, pts, r := run(t, NFAMF, times, []string{good, good, withSupi, withNew, good})
	want(t, got[1], map[string]float64{"registered_ues": 5})
	for _, minute := range []int{2, 3} {
		missing(t, got[minute], "registered_ues", "registered_ues_max")
		if got[minute]["cpu_seconds"] != 1 {
			t.Errorf("minute %d: an unrelated value was affected: %v", minute, got[minute])
		}
	}
	want(t, got[4], map[string]float64{"registered_ues": 5})
	if r.rejected[tgtAMF+"/amf_registered_ues"] != 2 {
		t.Errorf("rejections %v", r.rejected)
	}
	for _, p := range pts {
		for k, v := range p.Subject {
			if strings.Contains(v, "imsi") || strings.Contains(v, "999999") || k == "supi" {
				t.Errorf("identifier in subject %s=%s", k, v)
			}
		}
	}
}

// --- recorded fixtures and the 200-point snapshot ------------------------------------------------

// Target names the tests repeat.
const (
	tgtAMF = "amf"
	tgtSMF = "smf"
)

var fixtureNF = map[string]string{
	tgtAMF: NFAMF, tgtSMF: NFSMF, "upf": NFUPF, "nrf": NFNRF, "ausf": NFAUSF, "udm": NFUDM,
	"udr": NFUDR, "pcf": NFPCF, "nssf": NFNSSF, "metricfunc": NFMetricfunc,
}

// TestRecordedFixtures parses each NF's recorded /metrics twice: no label is rejected, no
// identifier reaches a point, and the values a deployment produces are present.
func TestRecordedFixtures(t *testing.T) {
	produced := map[string]bool{}
	for name, nfType := range fixtureNF {
		b, err := os.ReadFile("testdata/recorded-scrape/" + name + ".prom")
		if err != nil {
			t.Fatal(err)
		}
		body := string(b)
		got, pts, r := run(t, nfType, threeTimes, []string{body, body, body})
		if len(r.rejected) != 0 {
			t.Errorf("%s: labels rejected: %v", name, r.rejected)
		}
		for k := range got[1] {
			produced[k] = true
		}
		for _, p := range pts {
			if len(p.Values) > store.MaxHistoryValues {
				t.Errorf("%s: %d values", name, len(p.Values))
			}
			for _, v := range p.Subject {
				if strings.Contains(v, "imsi") || strings.Contains(v, "172.30.") {
					t.Errorf("%s: identifier in subject %q", name, v)
				}
			}
		}
		switch nfType {
		case NFAMF:
			want(t, got[1], map[string]float64{"gnb_ids_connected": 1, "ngap_associations": 1})
		case NFUPF:
			for _, n := range []string{"ul_res_p50_ns", valULResP99, "dl_res_p50_ns", "dl_res_p99_ns"} {
				if _, ok := got[1][n]; !ok {
					t.Errorf("upf: %s absent (UPF residence quantiles)", n)
				}
			}
		case NFNRF:
			for _, n := range []string{"nrf_hb_amf", "nrf_hb_smf", "nrf_hb_upf", "nrf_disc_req", "nrf_disc_nwdaf"} {
				if _, ok := got[1][n]; !ok {
					t.Errorf("nrf: %s absent", n)
				}
			}
		}
	}
	// Every value name of the 200-point snapshot is still produced or explicitly replaced.
	f, err := os.Open("testdata/core_kpi_keys_baseline.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var unaccounted []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k := strings.TrimSpace(sc.Text())
		if k == "" || strings.HasPrefix(k, "#") || produced[k] {
			continue
		}
		if _, ok := Replaced[k]; !ok {
			unaccounted = append(unaccounted, k)
		}
	}
	sort.Strings(unaccounted)
	if len(unaccounted) > 0 {
		t.Errorf("snapshot values neither produced nor replaced: %v", unaccounted)
	}
	for old, repl := range Replaced {
		if produced[old] {
			t.Errorf("%s is replaced (%s) but still produced", old, repl)
		}
	}
}

// --- derived ratios: windows, zero denominators, missing components ------------------------------

func TestRatioWindows(t *testing.T) {
	r := mustRatio(t, "reg_accept_ratio")
	buckets := []map[string]float64{
		{vRegAccepts: 9, vRegRejects: 1},
		{vRegAccepts: 1, vRegRejects: 9},
		{vRegAccepts: 5}, // a missing component: the bucket is skipped, not taken as 0 rejects
		{},
	}
	x, used, ok := r.WindowValue(buckets)
	if !ok || used != 2 || x != 0.5 {
		t.Errorf("window ratio %v used %d ok %v: sum/sum over complete buckets, never a mean of ratios", x, used, ok)
	}
	if _, _, ok := r.WindowValue([]map[string]float64{{vRegAccepts: 0, vRegRejects: 0}}); ok {
		t.Error("a zero denominator must be undefined")
	}
	if _, _, ok := r.WindowValue(nil); ok {
		t.Error("no buckets")
	}
	for _, rr := range Ratios {
		for _, n := range append(append([]string{}, rr.Numerator...), rr.Denominator...) {
			if !valueDefined(rr.NFType, n) {
				t.Errorf("%s: component %s is not a value of %s", rr.Name, n, rr.NFType)
			}
		}
		if _, err := LookupRatio(rr.Name); err != nil {
			t.Error(err)
		}
	}
	if _, err := LookupRatio("no_such_ratio"); err == nil || errors.Is(err, ErrUnsupported) {
		t.Errorf("unknown ratio: %v", err)
	}
}

func valueDefined(nfType, value string) bool {
	for _, d := range defsFor(nfType) {
		if d.Value == value {
			return true
		}
	}
	return false
}

// TestCatalogueComplete: every definition declares its unit, scope, fidelity and use.
func TestCatalogueComplete(t *testing.T) {
	for _, d := range defs {
		if d.Unit == "" || d.Scope == "" || d.Fidelity == "" || d.Use == "" {
			t.Errorf("%s/%s: incomplete catalogue entry %+v", d.Family, d.Value, d)
		}
	}
}

func mustRatio(t *testing.T, name string) Ratio {
	t.Helper()
	r, err := LookupRatio(name)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// --- edge cases of counters, baselines and summaries, one regression test each ------------------

func upfPorts(ul float64, withUL bool, start float64) string {
	s := "# TYPE upf_packets_count counter\n"
	if withUL {
		s += fmt.Sprintf("upf_packets_count{dir=\"rx\",iface=\"Access\"} %g\n", ul)
	}
	s += "upf_packets_count{dir=\"rx\",iface=\"Core\"} 10\n"
	return s + fmt.Sprintf("# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds %g\n", start)
}

// A series that vanishes for one scrape and comes back has an unknown increase: missing,
// never its whole cumulative value.
func TestVanishedSeries(t *testing.T) {
	times := []time.Time{tm(0, 30), tm(1, 0), tm(1, 15), tm(1, 30), tm(2, 0), tm(2, 30)}
	got, _, _ := run(t, NFUPF, times, []string{
		upfPorts(1e6, true, 1), upfPorts(1e6+20, true, 1), upfPorts(0, false, 1), upfPorts(1e6+40, true, 1),
		upfPorts(1e6+50, true, 1), upfPorts(1e6+60, true, 1),
	})
	missing(t, got[1], vUlPackets)
	want(t, got[2], map[string]float64{vUlPackets: 20})
}

// The minute in which a rejected family takes its new baseline misses part of its interval.
func TestRebaseMinuteMissing(t *testing.T) {
	ok := func(n int) string {
		return fmt.Sprintf("# TYPE amf_db_write_dropped_total counter\namf_db_write_dropped_total %d\n# TYPE amf_ngap_unknown_sm_context_total counter\namf_ngap_unknown_sm_context_total{message=\"a\"} %d\n", n, n)
	}
	bad := func(n int) string {
		return fmt.Sprintf("# TYPE amf_db_write_dropped_total counter\namf_db_write_dropped_total %d\n# TYPE amf_ngap_unknown_sm_context_total counter\namf_ngap_unknown_sm_context_total{message=\"a\",supi=\""+testids.SUPI(951)+"\"} %d\n", n, n)
	}
	times := []time.Time{tm(0, 30), tm(1, 0), tm(1, 45), tm(2, 15), tm(2, 45), tm(3, 15), tm(3, 45)}
	got, _, _ := run(t, NFAMF, times, []string{ok(0), ok(10), bad(20), ok(30), ok(40), ok(50), ok(60)})
	missing(t, got[1], "ngap_unknown_sm_context")
	missing(t, got[2], "ngap_unknown_sm_context") // the rebase minute
	want(t, got[3], map[string]float64{"ngap_unknown_sm_context": 20})
	want(t, got[2], map[string]float64{"db_writes_dropped": 20}) // another family is unaffected
}

// An NF restart is recorded whatever happened to its scrapes, and a fast restart
// (counters already above their old values) withholds the minute's counter values.
func TestRestartsAndResets(t *testing.T) {
	times := []time.Time{tm(0, 30), tm(1, 0), tm(1, 30), tm(2, 0), tm(2, 15), tm(2, 30), tm(3, 0), tm(3, 30)}
	got, _, _ := run(t, NFUPF, times, []string{
		upfPorts(100, true, 1), upfPorts(110, true, 1), upfPorts(115, true, 1),
		upfPorts(200, true, 2), // fast restart: from 0 to 200, above the old 115, no failed scrape
		"",                     // and then a failed scrape in the same minute
		upfPorts(210, true, 2), upfPorts(220, true, 2), upfPorts(230, true, 2),
	})
	want(t, got[1], map[string]float64{vUlPackets: 15, valRestarts: 0})
	want(t, got[2], map[string]float64{valRestarts: 1})
	missing(t, got[2], vUlPackets)
	want(t, got[3], map[string]float64{vUlPackets: 20, valRestarts: 0})
}

// An idle read-and-clear summary window (count 0, quantiles 0) is skipped, not averaged in.
func TestIdleQuantileWindows(t *testing.T) {
	q := func(p99 float64, count int) string {
		return fmt.Sprintf("# TYPE upf_latency_ns summary\nupf_latency_ns{iface=\"Core\",quantile=\"99\"} %g\nupf_latency_ns_sum{iface=\"Core\"} %g\nupf_latency_ns_count{iface=\"Core\"} %d\n", p99, p99*float64(count), count)
	}
	got, _, _ := run(t, NFUPF, []time.Time{tm(1, 0), tm(1, 15), tm(1, 30), tm(1, 45)}, []string{q(50000, 10), q(0, 0), q(0, 0), q(30000, 10)})
	want(t, got[1], map[string]float64{valULResP99: 40000})
	all, _, _ := run(t, NFUPF, []time.Time{tm(1, 0), tm(1, 30)}, []string{q(0, 0), q(0, 0)})
	missing(t, all[1], valULResP99)
}

// Slice-only values are written per slice, never as an NF total.
func TestSliceOnlyValues(t *testing.T) {
	body := func(n int) string {
		return fmt.Sprintf("# TYPE upf_slice_packets_total counter\nupf_slice_packets_total{direction=\"uplink\",snssai=\"1-010203\"} %d\nupf_slice_packets_total{direction=\"downlink\",snssai=\"1-010203\"} %d\n", n, 2*n)
	}
	got, pts, _ := run(t, NFUPF, threeTimes, []string{body(10), body(14), body(20)})
	missing(t, got[1], "slice_ul_packets", "slice_dl_packets")
	found := false
	for _, p := range pts {
		if p.Series == store.SeriesCoreSliceKPI && p.Start.Minute() == 1 {
			want(t, p.Values, map[string]float64{"slice_ul_packets": 10, "slice_dl_packets": 20})
			found = true
		}
	}
	if !found {
		t.Error("no core_slice_kpi point")
	}
}

// Refused sessions whose release failed are in the restoration denominator.
func TestRestorationDenominator(t *testing.T) {
	r := mustRatio(t, "upf_restoration_success_ratio")
	x, _, ok := r.WindowValue([]map[string]float64{{vUpfRestRestored: 6, vUpfRestReleased: 2, vUpfRestReleaseFailed: 2}})
	if !ok || x != 0.6 {
		t.Errorf("restoration success %v %v, want 0.6", x, ok)
	}
}

// The AUSF confirmation counter (AUSF patch): outcomes, the completion ratio, and an AUSF without
// the patch giving missing values, never zeros.
func TestAUSFConfirmationIngestion(t *testing.T) {
	body := func(ok, fail, udm, repeated, resync int) string {
		return fmt.Sprintf(`# TYPE ausf_ue_authentication_confirmations_total counter
ausf_ue_authentication_confirmations_total{auth_type="5G_AKA",result="success"} %d
ausf_ue_authentication_confirmations_total{auth_type="5G_AKA",result="failure"} %d
ausf_ue_authentication_confirmations_total{auth_type="5G_AKA",result="udm_error"} %d
ausf_ue_authentication_confirmations_total{auth_type="5G_AKA",result="repeated"} %d
# TYPE ausf_ue_authentication_resynchronisations_total counter
ausf_ue_authentication_resynchronisations_total %d
`, ok, fail, udm, repeated, resync)
	}
	got, pts, r := run(t, NFAUSF, threeTimes, []string{body(10, 1, 0, 0, 0), body(15, 2, 0, 1, 1), body(28, 2, 1, 3, 2)})
	if len(r.rejected) != 0 {
		t.Fatalf("labels rejected %v", r.rejected)
	}
	want(t, got[1], map[string]float64{vAuthConfirmOK: 18, vAuthConfirmFail: 1, vAuthConfirmUdmErr: 1, "auth_confirm_other": 3, "auth_resyncs": 2})
	ratio := mustRatio(t, "auth_confirmation_success_ratio")
	if x, _, ok := ratio.WindowValue([]map[string]float64{got[1]}); !ok || math.Abs(x-18.0/20) > 1e-9 {
		t.Errorf("completion ratio %v %v", x, ok)
	}
	causes := 0
	for _, p := range pts {
		if p.Series == store.SeriesCoreCause && p.Subject[store.SubjectProcedure] == "auth_confirmation" {
			causes++
		}
	}
	if causes != 1 {
		t.Errorf("auth_confirmation causes %d", causes)
	}
	old, _, _ := run(t, NFAUSF, threeTimes, []string{"# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total 1\n", "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total 2\n", "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total 3\n"})
	missing(t, old[1], vAuthConfirmOK, vAuthConfirmFail, "auth_resyncs")
	if _, _, ok := ratio.WindowValue([]map[string]float64{old[1]}); ok {
		t.Error("completion ratio from an AUSF without the counter")
	}
}

// The shared router's SBI duration histogram: mean and 5xx share from stored components.
func TestSBIServerDurationIngestion(t *testing.T) {
	body := func(n2xx, n5xx int, s2xx, s5xx float64) string {
		h := func(route, class string, n int, sum float64) string {
			l := fmt.Sprintf(`route=%q,method="GET",status_class=%q`, route, class)
			return fmt.Sprintf("sbi_server_request_duration_seconds_bucket{%s,le=\"+Inf\"} %d\nsbi_server_request_duration_seconds_sum{%s} %g\nsbi_server_request_duration_seconds_count{%s} %d\n", l, n, l, sum, l, n)
		}
		return "# TYPE sbi_server_request_duration_seconds histogram\n" +
			h("/nudm-sdm/v2/{supi}/am-data", "2xx", n2xx, s2xx) + h("/nudm-sdm/v2/{supi}/am-data", "5xx", n5xx, s5xx)
	}
	got, pts, r := run(t, NFUDM, threeTimes, []string{body(100, 0, 1, 0), body(150, 2, 1.5, 0.2), body(196, 4, 2.0, 0.4)})
	if len(r.rejected) != 0 {
		t.Fatalf("labels rejected %v", r.rejected)
	}
	want(t, got[1], map[string]float64{vSBICount: 100, vSBI5xx: 4, vSBISum: 1.4})
	mean := mustRatio(t, "sbi_server_mean_s_udm")
	if x, _, ok := mean.WindowValue([]map[string]float64{got[1]}); !ok || math.Abs(x-0.014) > 1e-9 {
		t.Errorf("mean %v %v", x, ok)
	}
	share := mustRatio(t, "sbi_server_5xx_ratio_udm")
	if x, _, ok := share.WindowValue([]map[string]float64{got[1]}); !ok || math.Abs(x-0.04) > 1e-9 {
		t.Errorf("5xx share %v %v", x, ok)
	}
	for _, p := range pts {
		for _, v := range p.Subject {
			if strings.Contains(v, "nudm") {
				t.Errorf("route stored in a subject: %q", v)
			}
		}
	}
	const unpatched = "# TYPE go_goroutines gauge\ngo_goroutines 3\n"
	old, _, _ := run(t, NFUDM, threeTimes, []string{unpatched, unpatched, unpatched})
	missing(t, old[1], vSBICount, vSBISum, vSBI5xx)
}
