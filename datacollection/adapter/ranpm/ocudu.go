// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

// Decoder of the OCUDU JSON metrics, as produced at OCUDU commit SchemaCommit by
// apps/helpers/metrics/json_generators/ and sent to the remote-control WebSocket subscribers
// (apps/services/remote_control/remote_server.cpp). Every message is one JSON object with a
// "timestamp" (UTC, "%F" "T" "%H:%M:%S" "." milliseconds, no zone: apps/helpers/metrics/helpers.h:14-20)
// and one top-level key naming the producer.
//
// Privacy (aggregates only, no UE identifier): the structs below have no field for the UE
// identifiers the gNB sends ("ue", "rnti", "pci" of a UE's PCell, "ue_id", "event_list");
// encoding/json drops them while decoding, so they are never held past the raw message bytes,
// which are discarded.

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
)

// Kind is the producer of a message.
type Kind string

// Message kinds (the top-level key that identifies them).
const (
	KindScheduler Kind = "scheduler"          // "cells": du_high/scheduler.cpp:136-144
	KindDUHigh    Kind = "du"                 // "du": o_du_high.cpp:14-27 (MAC DL latency/CPU)
	KindCUCP      Kind = "cu-cp"              // "cu-cp": cu_cp/cu_cp_json_helper.cpp:134-149
	KindCUUP      Kind = "cu-up"              // "cu-up": cu_up/pdcp.cpp:69-74, cu_up/f1u.cpp:36-41
	KindRLC       Kind = "rlc_metrics"        // "rlc_metrics": du_high/rlc.cpp:54-68 (per UE and DRB)
	KindDULow     Kind = "du_low"             // "du_low": o_du_low.cpp:302-303
	KindRU        Kind = "ru"                 // "ru": ru/ofh.cpp:195-198
	KindResource  Kind = "app_resource_usage" // resource_usage.cpp:34-35
	KindExecutors Kind = "executor_metrics"   // executors.cpp:35-36
	KindResponse  Kind = "response"           // {"cmd":..., "timestamp":...}: remote_server.cpp:42-48
	KindError     Kind = "error"              // {"error":..., ["cmd"], "timestamp"}: remote_server.cpp:30-39
	KindUnknown   Kind = "unknown"
)

// The kinds this adapter turns into measurements; the others are recognised and ignored.
var usedKinds = map[Kind]bool{KindScheduler: true, KindCUCP: true}

// Message is one decoded OCUDU message, reduced to what the mapping table reads.
type Message struct {
	Kind      Kind
	Timestamp time.Time // zero when absent or unparseable
	Scheduler []SchedCell
	CUCP      *CUCPReport
	// Error is the text of a remote-control error response.
	Error string
	// Cmd is the command a response or error answers.
	Cmd string
}

// SchedCell is one cell of a scheduler report: cell-level values and the per-UE samples, which
// carry no UE identifier.
type SchedCell struct {
	PCI                 int
	ErrorIndications    float64
	AverageLatencyUs    float64
	MaxLatencyUs        float64
	FailedPdcchAllocs   float64
	FailedUciAllocs     float64
	Msg3Ok, Msg3Nok     float64
	LateDlHarqs         float64
	LateUlHarqs         float64
	PucchRbUsageAvg     float64
	PdschPrbsPerTddSlot []float64 // nil for an FDD cell (scheduler.cpp:119-124)
	PuschPrbsPerTddSlot []float64
	UEs                 []UESample
}

// UESample is the anonymous per-UE sample of one scheduler report. It has no identifier: the
// "ue", "rnti" and "pci" fields of the OCUDU entry (scheduler.cpp:40-42) are not decoded.
type UESample struct {
	CQI   *float64 // nil when OCUDU sends -1 (no CSI in the period)
	DlMcs float64
	UlMcs float64
	// The rates and the HARQ/CRC counts are NaN when OCUDU sent null or nothing: nlohmann::json
	// writes a non-finite double (a report of zero duration divides by 0 ms in compute_report) as
	// null, which would otherwise decode as 0.
	DlBrateBps  float64
	UlBrateBps  float64
	DlNofOk     float64
	DlNofNok    float64
	UlNofOk     float64
	UlNofNok    float64
	PuschSnrDb  *float64 // absent when OCUDU had no estimate (scheduler.cpp:55-57)
	PuschRsrpDb *float64
}

// CUCPReport is the CU-CP message: RRC per gNB-DU, mobility and paging CU-CP wide. Counters are
// the cumulative values OCUDU sends (they are not reset per report).
type CUCPReport struct {
	DUs []DUReport
	// Mobility (mobility_management_metrics.h); nil when absent.
	HoPrepReq, HoPrepSucc, HoExeReq, HoExeSucc *float64
	// PagingCN is the sum over the AMFs of nof_cn_initiated_paging_requests; nil when no AMF entry.
	PagingCN *float64
}

// DUReport is the RRC part of one gNB-DU.
type DUReport struct {
	GnbDuID               uint64
	ConnMean, ConnMax     *float64
	InactiveMean          *float64
	InactiveMax           *float64
	EstabAtt, EstabSucc   *float64 // summed over establishment causes
	ReEstabAtt            *float64
	ReEstabSuccWithCtx    *float64
	ReEstabSuccWithoutCtx *float64
	ResumeAtt, ResumeSucc *float64 // summed over resume causes
	ResumeSuccFallback    *float64
	ResumeNetworkRelease  *float64
	ResumeFallbackToSetup *float64
}

// MaxPCI is the largest NR PCI (TS 38.211; OCUDU include/ocudu/ran/pci.h:14).
const MaxPCI = 1007

// MaxGnbDuID is the largest gNB-DU ID (TS 38.473; OCUDU include/ocudu/ran/gnb_du_id.h:12).
const MaxGnbDuID = 68719476735

// MaxMessageBytes bounds one message.
const MaxMessageBytes = 4 << 20

// TimestampLayout is the OCUDU timestamp format (UTC).
const TimestampLayout = "2006-01-02T15:04:05.000"

// ErrInvalidMessage is returned for a message that is not a JSON object or has a malformed
// field the adapter reads.
var ErrInvalidMessage = errors.New("ranpm: invalid OCUDU message")

// --- wire structs: only the fields the mapping table reads ---

type wireSchedCell struct {
	CellMetrics *struct {
		PCI                     *int      `json:"pci"`
		ErrorIndicationCount    float64   `json:"error_indication_count"`
		AverageLatency          float64   `json:"average_latency"`
		MaxLatency              float64   `json:"max_latency"`
		NofFailedPdcchAllocs    float64   `json:"nof_failed_pdcch_allocs"`
		NofFailedUciAllocs      float64   `json:"nof_failed_uci_allocs"`
		Msg3NofOk               float64   `json:"msg3_nof_ok"`
		Msg3NofNok              float64   `json:"msg3_nof_nok"`
		LateDlHarqs             float64   `json:"late_dl_harqs"`
		LateUlHarqs             float64   `json:"late_ul_harqs"`
		PucchTotRbUsageAvg      float64   `json:"pucch_tot_rb_usage_avg"`
		PuschPrbsUsedPerTddSlot []float64 `json:"pusch_prbs_used_per_tdd_slot_idx"`
		PdschPrbsUsedPerTddSlot []float64 `json:"pdsch_prbs_used_per_tdd_slot_idx"`
	} `json:"cell_metrics"`
	UEList []wireUE `json:"ue_list"`
}

// wireUE deliberately has no "ue", "rnti" or "pci" field.
type wireUE struct {
	CQI         *float64 `json:"cqi"`
	DlMcs       float64  `json:"dl_mcs"`
	UlMcs       float64  `json:"ul_mcs"`
	DlBrate     *float64 `json:"dl_brate"`
	UlBrate     *float64 `json:"ul_brate"`
	DlNofOk     *float64 `json:"dl_nof_ok"`
	DlNofNok    *float64 `json:"dl_nof_nok"`
	UlNofOk     *float64 `json:"ul_nof_ok"`
	UlNofNok    *float64 `json:"ul_nof_nok"`
	PuschSnrDb  *float64 `json:"pusch_snr_db"`
	PuschRsrpDb *float64 `json:"pusch_rsrp_db"`
}

type wireCUCP struct {
	Ngaps *struct {
		Ngap []struct {
			Paging *struct {
				CN *float64 `json:"nof_cn_initiated_paging_requests"`
			} `json:"paging_measurement"`
		} `json:"ngap"`
		HoPrepReq  *float64 `json:"nof_handover_preparations_requested"`
		HoPrepSucc *float64 `json:"nof_successful_handover_preparations"`
	} `json:"ngaps"`
	Rrcs *struct {
		DU        []wireDU `json:"du"`
		HoExeReq  *float64 `json:"nof_handover_executions_requested"`
		HoExeSucc *float64 `json:"nof_successful_handover_executions"`
	} `json:"rrcs"`
}

type causeCounts map[string]float64

// UnmarshalJSON accepts the per-cause counters as an object keyed by cause (OCUDU 7e4216d) or as
// an array indexed by cause (OCUDU build a91a0f8e5a, rrc_connection_resume); only their sum is
// used.
func (c *causeCounts) UnmarshalJSON(b []byte) error {
	var m map[string]float64
	if err := json.Unmarshal(b, &m); err == nil {
		*c = m
		return nil
	}
	var a []float64
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	out := make(causeCounts, len(a))
	for i, v := range a {
		out[strconv.Itoa(i)] = v
	}
	*c = out
	return nil
}

type wireDU struct {
	GnbDuID *uint64 `json:"gnb_du_id"`
	Number  *struct {
		Mean         *float64 `json:"mean_nof_rrc_connections"`
		Max          *float64 `json:"max_nof_rrc_connections"`
		InactiveMean *float64 `json:"mean_nof_inactive_rrc_connections"`
		InactiveMax  *float64 `json:"max_nof_inactive_rrc_connections"`
	} `json:"rrc_connection_number"`
	Estab *struct {
		Att  causeCounts `json:"attempted_rrc_connection_establishments"`
		Succ causeCounts `json:"successful_rrc_connection_establishments"`
	} `json:"rrc_connection_establishment"`
	ReEstab *struct {
		Att            *float64 `json:"attempted_rrc_connection_reestablishments"`
		SuccWithCtx    *float64 `json:"successful_rrc_connection_reestablishments_with_ue_context"`
		SuccWithoutCtx *float64 `json:"successful_rrc_connection_reestablishments_without_ue_context"`
	} `json:"rrc_connection_reestablishment"`
	Resume *struct {
		Att             causeCounts `json:"attempted_rrc_connection_resumes"`
		Succ            causeCounts `json:"successful_rrc_connection_resumes"`
		SuccFallback    causeCounts `json:"successful_rrc_connection_resumes_with_fallback"`
		NetworkRelease  causeCounts `json:"rrc_connection_resumes_followed_by_network_release"`
		FallbackToSetup causeCounts `json:"attempted_rrc_connection_resumes_followed_by_rrc_setup"`
	} `json:"rrc_connection_resume"`
}

func (c causeCounts) sum() *float64 {
	if c == nil {
		return nil
	}
	s := 0.0
	for _, v := range c {
		s += v
	}
	return &s
}

// Decode decodes one WebSocket text message.
func Decode(data []byte) (Message, error) {
	if len(data) > MaxMessageBytes {
		return Message{Kind: KindUnknown}, fmt.Errorf("%w: %d bytes", ErrInvalidMessage, len(data))
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil || top == nil {
		return Message{Kind: KindUnknown}, fmt.Errorf("%w: not a JSON object", ErrInvalidMessage)
	}
	m := Message{Kind: KindUnknown}
	if raw, ok := top["timestamp"]; ok {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			if t, err := time.ParseInLocation(TimestampLayout, s, time.UTC); err == nil {
				m.Timestamp = t
			}
		}
	}
	str := func(key string) string {
		var s string
		if raw, ok := top[key]; ok {
			_ = json.Unmarshal(raw, &s) //nolint:errcheck // a non-string value is treated as absent
		}
		return s
	}
	switch {
	case top["error"] != nil:
		m.Kind, m.Error, m.Cmd = KindError, str("error"), str("cmd")
	case top["cmd"] != nil:
		m.Kind, m.Cmd = KindResponse, str("cmd")
	case top["cells"] != nil:
		m.Kind = KindScheduler
		cells, err := decodeScheduler(top["cells"])
		if err != nil {
			return m, err
		}
		m.Scheduler = cells
	case top["cu-cp"] != nil:
		m.Kind = KindCUCP
		r, err := decodeCUCP(top["cu-cp"])
		if err != nil {
			return m, err
		}
		m.CUCP = r
	default:
		for _, k := range []Kind{KindDUHigh, KindCUUP, KindRLC, KindDULow, KindRU, KindResource, KindExecutors} {
			if top[string(k)] != nil {
				m.Kind = k
				break
			}
		}
	}
	return m, nil
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// orNaN is the value, or NaN when OCUDU sent null or nothing (never a made-up 0).
func orNaN(p *float64) float64 {
	if p == nil {
		return math.NaN()
	}
	return *p
}

func decodeScheduler(raw json.RawMessage) ([]SchedCell, error) {
	var cells []wireSchedCell
	if err := json.Unmarshal(raw, &cells); err != nil {
		return nil, fmt.Errorf("%w: cells: %v", ErrInvalidMessage, err)
	}
	out := make([]SchedCell, 0, len(cells))
	for _, c := range cells {
		cm := c.CellMetrics
		if cm == nil || cm.PCI == nil || *cm.PCI < 0 || *cm.PCI > MaxPCI {
			return nil, fmt.Errorf("%w: cell without a valid cell_metrics.pci", ErrInvalidMessage)
		}
		sc := SchedCell{
			PCI: *cm.PCI, ErrorIndications: cm.ErrorIndicationCount, AverageLatencyUs: cm.AverageLatency,
			MaxLatencyUs: cm.MaxLatency, FailedPdcchAllocs: cm.NofFailedPdcchAllocs, FailedUciAllocs: cm.NofFailedUciAllocs,
			Msg3Ok: cm.Msg3NofOk, Msg3Nok: cm.Msg3NofNok, LateDlHarqs: cm.LateDlHarqs, LateUlHarqs: cm.LateUlHarqs,
			PucchRbUsageAvg:     cm.PucchTotRbUsageAvg,
			PdschPrbsPerTddSlot: cm.PdschPrbsUsedPerTddSlot, PuschPrbsPerTddSlot: cm.PuschPrbsUsedPerTddSlot,
		}
		for _, u := range c.UEList {
			s := UESample{
				DlMcs: u.DlMcs, UlMcs: u.UlMcs, DlBrateBps: orNaN(u.DlBrate), UlBrateBps: orNaN(u.UlBrate),
				DlNofOk: orNaN(u.DlNofOk), DlNofNok: orNaN(u.DlNofNok), UlNofOk: orNaN(u.UlNofOk), UlNofNok: orNaN(u.UlNofNok),
				PuschSnrDb: u.PuschSnrDb, PuschRsrpDb: u.PuschRsrpDb,
			}
			if u.CQI != nil && *u.CQI >= 0 {
				s.CQI = u.CQI
			}
			sc.UEs = append(sc.UEs, s)
		}
		out = append(out, sc)
	}
	return out, nil
}

func decodeCUCP(raw json.RawMessage) (*CUCPReport, error) {
	var w wireCUCP
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, fmt.Errorf("%w: cu-cp: %v", ErrInvalidMessage, err)
	}
	r := &CUCPReport{}
	if w.Ngaps != nil {
		r.HoPrepReq, r.HoPrepSucc = w.Ngaps.HoPrepReq, w.Ngaps.HoPrepSucc
		for _, n := range w.Ngaps.Ngap {
			if n.Paging != nil && n.Paging.CN != nil {
				if r.PagingCN == nil {
					r.PagingCN = new(float64)
				}
				*r.PagingCN += *n.Paging.CN
			}
		}
	}
	if w.Rrcs != nil {
		r.HoExeReq, r.HoExeSucc = w.Rrcs.HoExeReq, w.Rrcs.HoExeSucc
		for _, d := range w.Rrcs.DU {
			if d.GnbDuID == nil || *d.GnbDuID > MaxGnbDuID {
				return nil, fmt.Errorf("%w: cu-cp rrcs.du without a valid gnb_du_id", ErrInvalidMessage)
			}
			dr := DUReport{GnbDuID: *d.GnbDuID}
			if n := d.Number; n != nil {
				dr.ConnMean, dr.ConnMax, dr.InactiveMean, dr.InactiveMax = n.Mean, n.Max, n.InactiveMean, n.InactiveMax
			}
			if e := d.Estab; e != nil {
				dr.EstabAtt, dr.EstabSucc = e.Att.sum(), e.Succ.sum()
			}
			if e := d.ReEstab; e != nil {
				dr.ReEstabAtt, dr.ReEstabSuccWithCtx, dr.ReEstabSuccWithoutCtx = e.Att, e.SuccWithCtx, e.SuccWithoutCtx
			}
			if e := d.Resume; e != nil {
				dr.ResumeAtt, dr.ResumeSucc, dr.ResumeSuccFallback = e.Att.sum(), e.Succ.sum(), e.SuccFallback.sum()
				dr.ResumeNetworkRelease, dr.ResumeFallbackToSetup = e.NetworkRelease.sum(), e.FallbackToSetup.sum()
			}
			r.DUs = append(r.DUs, dr)
		}
	}
	return r, nil
}

// Used reports whether the adapter turns messages of this kind into measurements.
func (k Kind) Used() bool { return usedKinds[k] }
