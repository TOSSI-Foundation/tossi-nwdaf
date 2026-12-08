// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Units and notes the measurement table repeats.
const (
	unitCount       = "count"
	unitConnections = "connections"
	notePerDU       = "Per gNB-DU, not per NRCellCU."
	noteResumeSum   = "Per gNB-DU; summed over resume causes; TS 28.552 defines per-cause subcounters (.cause), this is their sum (.sum)."
)

// Fidelity says how close an emitted value is to the named measurement.
type Fidelity string

const (
	// Exact: the value is the measurement as TS 28.552 defines it (same triggering event and
	// measured object). Only PAG.ReceivedNbrCnInitiated qualifies; every other 3GPP-named value
	// differs in scope, sampling or counting rule (see each Note).
	Exact Fidelity = "exact"
	// Approximation: a 3GPP-named measurement computed from OCUDU fields whose meaning is close
	// to, but not the same as, the TS 28.552 definition.
	Approximation Fidelity = "approximation"
	// VendorSpecific: no TS 28.552 measurement; the name carries the "VS." prefix (TS 32.404
	// vendor-specific measurements) and is never presented as a 3GPP measurement.
	VendorSpecific Fidelity = "vendor-specific"
)

// Scopes of a record: the object the measurements are about.
const (
	// ScopeCell is an NR cell (NRCellDU), identified by its PCI.
	ScopeCell = "cell"
	// ScopeDU is a gNB-DU as seen by the CU-CP: OCUDU reports its RRC counters per DU (the sum
	// over the DU's cells), not per NRCellCU.
	ScopeDU = "du"
	// ScopeCUCP is the whole CU-CP: OCUDU reports mobility and paging counters only CU-CP wide.
	ScopeCUCP = "cucp"
)

// Aggregations used over a one-minute bucket.
const (
	AggMeanOfReports = "mean over the reports of the minute"
	AggMaxOfReports  = "max over the reports of the minute"
	AggSumOfReports  = "sum over the reports of the minute"
	AggMeanOverUEs   = "mean over the per-UE samples of the minute (cell mean)"
	AggSumOverUEs    = "sum over the UEs and reports of the minute"
	AggRatioOverUEs  = "sum over UEs of the numerator / sum over UEs of the denominator"
	AggDelta         = "increase of an OCUDU cumulative counter over the minute (reset-aware)"
)

// Measurement is one row of the mapping table.
type Measurement struct {
	// Name is the TS 28.552 measurement name (as written in OCUDU e2sm_kpm_metric_defs.h), or a
	// "VS.OCUDU." vendor-specific name.
	Name string
	// Scope is the record scope the measurement appears in.
	Scope string
	// Source names the OCUDU JSON field(s), as JSON paths of the OCUDU commit in SchemaCommit.
	Source string
	// Aggregation is how the one-minute value is formed.
	Aggregation string
	// Unit of the emitted value.
	Unit string
	// Fidelity of the mapping.
	Fidelity Fidelity
	// Reference cites the TS 28.552 clause (from OCUDU's own citation) and the OCUDU source.
	Reference string
	// PerUE marks a value derived from per-UE samples: subject to the minimum-UE guard.
	PerUE bool
	// Note explains the approximation.
	Note string
	// history overrides the history value name when the rule of HistoryName gives more than 32
	// characters.
	history string
}

// SchemaCommit is the OCUDU commit whose JSON metric producers this adapter was written against.
// The gNB image ocudu/ocudu:dev-a91a0f8e5 names commit a91a0f8e5, which is not in the source
// tree the decoder follows: the schema of that image is UNVERIFIED until checked against a
// running gNB.
const SchemaCommit = "7e4216d41f"

const (
	refSched   = "OCUDU apps/helpers/metrics/json_generators/du_high/scheduler.cpp"
	refCUCP    = "OCUDU apps/helpers/metrics/json_generators/cu_cp/cu_cp_json_helper.cpp"
	refKPMDefs = "OCUDU lib/e2/e2sm/e2sm_kpm/e2sm_kpm_metric_defs.h"
	refRate    = "OCUDU lib/scheduler/logging/scheduler_metrics_handler.cpp report_metrics, compute_report (25.10)"
)

// Names the code refers to.
const (
	// MeasUeMacRateDl is the per-active-UE mean MAC DL rate (formerly mapped as DRB.UEThpDl).
	MeasUeMacRateDl = "VS.OCUDU.UeMacRateDlMean"
	// MeasUeMacRateUl is the per-active-UE mean MAC UL rate (formerly mapped as DRB.UEThpUl).
	MeasUeMacRateUl = "VS.OCUDU.UeMacRateUlMean"
	// ExpMacVolDl is the experimental cell DL MAC volume (AggregatorOptions.MacVolume): not in the
	// table, so never stored as history until it is verified live.
	ExpMacVolDl = "VS.OCUDU.MacVolDl"
)

// Measurements is the mapping table. Only these names are ever emitted.
var Measurements = []Measurement{
	// --- NRCellDU, cell-level fields (no per-UE input) ---------------------------------------
	{
		Name: "RRU.PrbUsedDl", Scope: ScopeCell, Source: "cells[].cell_metrics.pdsch_prbs_used_per_tdd_slot_idx[]",
		Aggregation: "mean over the TDD slot indices of a report, then " + AggMeanOfReports, Unit: "PRB",
		Fidelity: Approximation, Reference: "TS 28.552 V18.12.0 5.1.1.2.5 (SI; OCUDU table: " + refKPMDefs + ":162); " + refSched + ":122",
		Note: "TDD cells only (the array is absent for FDD). Counts PRBs of UE PDSCH grants only (SIB, RAR and paging are excluded, " +
			"OCUDU lib/scheduler/logging/scheduler_metrics_handler.cpp:447-483). The mean is over all slots of the TDD pattern, UL " +
			"slots included (TS 28.552 5.1.1.2.5 c) gives the arithmetic mean of the PRBs used for DL data over T without fixing the " +
			"sampling; OCUDU's own E2SM-KPM divides by the DL slots instead), and OCUDU rounds each slot index average to an integer. " +
			"No .PLMN/.SNSSAI/.QoS subcounters.",
	},
	{
		Name: "RRU.PrbUsedUl", Scope: ScopeCell, Source: "cells[].cell_metrics.pusch_prbs_used_per_tdd_slot_idx[]",
		Aggregation: "mean over the TDD slot indices of a report, then " + AggMeanOfReports, Unit: "PRB",
		Fidelity: Approximation, Reference: "TS 28.552 V18.12.0 5.1.1.2.7 (SI; OCUDU table: " + refKPMDefs + ":171); " + refSched + ":119",
		Note: "TDD cells only. UE PUSCH grants only (TS 28.552 5.1.1.2.7). Mean over all slots of the TDD pattern, DL slots included; integer-rounded per slot index.",
	},
	{
		Name: "VS.OCUDU.Msg3Ok", Scope: ScopeCell, Source: "cells[].cell_metrics.msg3_nof_ok", Aggregation: AggSumOfReports,
		Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":113",
	},
	{
		Name: "VS.OCUDU.Msg3Nok", Scope: ScopeCell, Source: "cells[].cell_metrics.msg3_nof_nok", Aggregation: AggSumOfReports,
		Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":114",
	},
	{
		Name: "VS.OCUDU.ErrorIndications", Scope: ScopeCell, Source: "cells[].cell_metrics.error_indication_count",
		Aggregation: AggSumOfReports, Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":107",
	},
	{
		Name: "VS.OCUDU.FailedPdcchAllocs", Scope: ScopeCell, Source: "cells[].cell_metrics.nof_failed_pdcch_allocs",
		Aggregation: AggSumOfReports, Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":110",
	},
	{
		Name: "VS.OCUDU.FailedUciAllocs", Scope: ScopeCell, Source: "cells[].cell_metrics.nof_failed_uci_allocs",
		Aggregation: AggSumOfReports, Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":111",
	},
	{
		Name: "VS.OCUDU.LateDlHarqs", Scope: ScopeCell, Source: "cells[].cell_metrics.late_dl_harqs",
		Aggregation: AggSumOfReports, Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":116",
	},
	{
		Name: "VS.OCUDU.LateUlHarqs", Scope: ScopeCell, Source: "cells[].cell_metrics.late_ul_harqs",
		Aggregation: AggSumOfReports, Unit: unitCount, Fidelity: VendorSpecific, Reference: refSched + ":117",
	},
	{
		Name: "VS.OCUDU.SchedLatencyMeanUs", Scope: ScopeCell, Source: "cells[].cell_metrics.average_latency",
		Aggregation: AggMeanOfReports, Unit: "us", Fidelity: VendorSpecific, Reference: refSched + ":108",
		Note: "Scheduler decision latency (std::chrono::microseconds::count()).",
	},
	{
		Name: "VS.OCUDU.SchedLatencyMaxUs", Scope: ScopeCell, Source: "cells[].cell_metrics.max_latency",
		Aggregation: AggMaxOfReports, Unit: "us", Fidelity: VendorSpecific, Reference: refSched + ":109",
	},
	{
		Name: "VS.OCUDU.PucchRbUsageMean", Scope: ScopeCell, Source: "cells[].cell_metrics.pucch_tot_rb_usage_avg",
		Aggregation: AggMeanOfReports, Unit: "PRB per UL slot", Fidelity: VendorSpecific, Reference: refSched + ":118",
	},
	{
		Name: "VS.OCUDU.UeCountMean", Scope: ScopeCell, Source: "cells[].ue_list (length only)",
		Aggregation: "mean over the reports of the number of UE entries (0 when ue_list is absent)", Unit: "UEs",
		Fidelity: VendorSpecific, Reference: refSched + ":126-128",
		Note: "UEs with a scheduler context in the cell, whether active or not; not DRB.MeanActiveUeDl (TS 28.552 5.1.1.23.1).",
	},

	// --- NRCellDU, derived from per-UE samples (minimum-UE guard) -----------------------------
	{
		Name: MeasUeMacRateDl, Scope: ScopeCell, Source: "cells[].ue_list[].dl_brate", Aggregation: AggMeanOverUEs +
			" of samples with dl_brate > 0", Unit: "kbit/s (per radio second)", Fidelity: VendorSpecific, PerUE: true,
		Reference: refSched + ":51 (dl_brate = dl_brate_kbps * 1e3, bit/s); " + refRate,
		Note: "Mean over UEs with DL traffic of the MAC DL bit rate of HARQ-ACKed transport blocks: per UE and report, " +
			"ACKed TB bytes x 8 / the report duration (its slots / slots per ms, integer ms; verified in the gNB image " +
			"25.10.0 a91a0f8e5a). A report counts only when >= k UEs had dl_brate > 0. The duration is radio time: with a " +
			"radio slower than real time (ZMQ) the value exceeds the wall-clock rate. Includes the idle time of the report, " +
			"so it follows the offered load per active UE. NOT DRB.UEThpDl (TS 28.552 5.1.1.3.1: RLC SDU burst volume over " +
			"burst time excluding the slot that empties the buffer, per DRB), which is reserved for an implementation with " +
			"those inputs.",
	},
	{
		Name: MeasUeMacRateUl, Scope: ScopeCell, Source: "cells[].ue_list[].ul_brate", Aggregation: AggMeanOverUEs +
			" of samples with ul_brate > 0", Unit: "kbit/s (per radio second)", Fidelity: VendorSpecific, PerUE: true,
		Reference: refSched + ":76 (ul_brate = ul_brate_kbps * 1e3, bit/s); " + refRate,
		Note: "Mean over UEs with UL traffic of the MAC UL bit rate of CRC-OK transport blocks: per UE and report, CRC-OK " +
			"TB bytes x 8 / the report duration (radio time, integer ms; verified in the gNB image 25.10.0 a91a0f8e5a). A " +
			"report counts only when >= k UEs had ul_brate > 0. Same caveats as " + MeasUeMacRateDl + ". NOT DRB.UEThpUl " +
			"(TS 28.552 5.1.1.3.3: RLC SDU burst volume over burst time, per DRB), reserved for an implementation with " +
			"those inputs.",
	},
	{
		Name: "TB.TotNbrDl.sum", Scope: ScopeCell, Source: "cells[].ue_list[].dl_nof_ok + dl_nof_nok", Aggregation: AggSumOverUEs,
		Unit: unitCount, Fidelity: Approximation, PerUE: true,
		Reference: "TS 28.552 V18.12.0 5.1.1.7.3 (CC; OCUDU table: " + refKPMDefs + ":661); " + refSched + ":52-53",
		Note: "OCUDU counts HARQ-ACK feedback (ACKs, and NACKs or misdetections), scheduler_metrics_handler.cpp:604-605, not " +
			"transmitted TBs (5.1.1.7.3 c) counts TB transmissions); only UEs listed in ue_list are counted. TS 28.552 names the measurement " +
			"TB.TotNbrDl.X per MU-MIMO layer; this is the sum over layers, with the .sum suffix that 5.1.1.7.8 c) uses.",
	},
	{
		Name: "TB.ErrTotNbrDl.sum", Scope: ScopeCell, Source: "cells[].ue_list[].dl_nof_nok", Aggregation: AggSumOverUEs,
		Unit: unitCount, Fidelity: Approximation, PerUE: true,
		Reference: "TS 28.552 V18.12.0 5.1.1.7.4 (CC; OCUDU table: " + refKPMDefs + ":668); " + refSched + ":53",
		Note: "HARQ NACKs plus HARQ-ACK misdetections (scheduler_metrics.h:39); TS 28.552 5.1.1.7.4 c) counts NACK or DTX, which " +
			"is close. Sum over layers (.sum).",
	},
	{
		Name: "TB.TotNbrUl.sum", Scope: ScopeCell, Source: "cells[].ue_list[].ul_nof_ok + ul_nof_nok", Aggregation: AggSumOverUEs,
		Unit: unitCount, Fidelity: Approximation, PerUE: true,
		Reference: "TS 28.552 V18.12.0 5.1.1.7.8 (CC; OCUDU table: " + refKPMDefs + ":691); " + refSched + ":77-78",
		Note:      "Number of CRC indications (scheduler_metrics_handler.cpp:606-607); UEs in ue_list only. Sum over layers (.sum).",
	},
	{
		Name: "TB.ErrTotNbrUl.sum", Scope: ScopeCell, Source: "cells[].ue_list[].ul_nof_nok", Aggregation: AggSumOverUEs,
		Unit: unitCount, Fidelity: Approximation, PerUE: true,
		Reference: "TS 28.552 V18.12.0 5.1.1.7.9 (CC; OCUDU table: " + refKPMDefs + ":698); " + refSched + ":78",
		Note:      "Number of CRC KO indications; TS 28.552 5.1.1.7.9 c) counts CRC failures or DTX. Sum over layers (.sum).",
	},
	{
		Name: "VS.OCUDU.CqiMean", Scope: ScopeCell, Source: "cells[].ue_list[].cqi (values >= 0)", Aggregation: AggMeanOverUEs,
		Unit: "CQI index", Fidelity: VendorSpecific, PerUE: true, Reference: refSched + ":43-45",
		Note: "Each per-UE value is already OCUDU's rounded mean over the report; -1 (no CSI) is skipped.",
	},
	{
		Name: "VS.OCUDU.PuschSnrMeanDb", Scope: ScopeCell, Source: "cells[].ue_list[].pusch_snr_db (when present)",
		Aggregation: AggMeanOverUEs, Unit: "dB", Fidelity: VendorSpecific, PerUE: true, Reference: refSched + ":55-57",
	},
	{
		Name: "VS.OCUDU.PuschRsrpMeanDb", Scope: ScopeCell, Source: "cells[].ue_list[].pusch_rsrp_db (when present)",
		Aggregation: AggMeanOverUEs, Unit: "dB (OCUDU estimate, clamped to [-99.9, 0])", Fidelity: VendorSpecific, PerUE: true,
		Reference: refSched + ":58-60",
		Note:      "UL PUSCH RSRP estimated by the gNB; not SS-RSRP (L1M.SS-RSRP) or SRS-RSRP (L1M.UL-SRS-RSRP). Reference level UNVERIFIED.",
	},
	{
		Name: "VS.OCUDU.DlMcsMean", Scope: ScopeCell, Source: "cells[].ue_list[].dl_mcs (samples with dl_nof_ok+dl_nof_nok > 0)",
		Aggregation: AggMeanOverUEs, Unit: "MCS index", Fidelity: VendorSpecific, PerUE: true, Reference: refSched + ":50",
	},
	{
		Name: "VS.OCUDU.UlMcsMean", Scope: ScopeCell, Source: "cells[].ue_list[].ul_mcs (samples with ul_nof_ok+ul_nof_nok > 0)",
		Aggregation: AggMeanOverUEs, Unit: "MCS index", Fidelity: VendorSpecific, PerUE: true, Reference: refSched + ":75",
	},
	{
		Name: "VS.OCUDU.DlHarqNackRatio", Scope: ScopeCell, Source: "cells[].ue_list[].dl_nof_nok / (dl_nof_ok + dl_nof_nok)",
		Aggregation: AggRatioOverUEs, Unit: "ratio 0..1", Fidelity: VendorSpecific, PerUE: true, Reference: refSched + ":52-53",
		Note: "A HARQ-level BLER proxy (initial transmissions and retransmissions together).",
	},
	{
		Name: "VS.OCUDU.UlCrcKoRatio", Scope: ScopeCell, Source: "cells[].ue_list[].ul_nof_nok / (ul_nof_ok + ul_nof_nok)",
		Aggregation: AggRatioOverUEs, Unit: "ratio 0..1", Fidelity: VendorSpecific, PerUE: true, Reference: refSched + ":77-78",
	},

	// --- gNB-DU as seen by the CU-CP (RRC) ------------------------------------------------
	{
		Name: "RRC.ConnMean", Scope: ScopeDU, Source: "cu-cp.rrcs.du[].rrc_connection_number.mean_nof_rrc_connections",
		Aggregation: AggMeanOfReports, Unit: unitConnections, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.4.1 (SI; OCUDU table: OCUDU include/ocudu/rrc/rrc_metrics.h and " + refKPMDefs + ":248); " + refCUCP + ":94",
		Note: "Per gNB-DU (sum over its cells), not per NRCellCU; OCUDU's value is a time-weighted mean over its report period, " +
			"truncated to an integer.",
	},
	{
		Name: "RRC.ConnMax", Scope: ScopeDU, Source: "cu-cp.rrcs.du[].rrc_connection_number.max_nof_rrc_connections",
		Aggregation: AggMaxOfReports, Unit: unitConnections, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.4.2 (SI; OCUDU table: " + refKPMDefs + ":253); " + refCUCP + ":95", Note: notePerDU,
	},
	{
		Name: "RRC.InactiveConnMean", Scope: ScopeDU, Source: "cu-cp.rrcs.du[].rrc_connection_number.mean_nof_inactive_rrc_connections",
		Aggregation: AggMeanOfReports, Unit: unitConnections, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.4.3 (SI; OCUDU table: " + refKPMDefs + ":258); " + refCUCP + ":96", Note: notePerDU,
	},
	{
		Name: "RRC.InactiveConnMax", Scope: ScopeDU, Source: "cu-cp.rrcs.du[].rrc_connection_number.max_nof_inactive_rrc_connections",
		Aggregation: AggMaxOfReports, Unit: unitConnections, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.4.4 (SI; OCUDU table: " + refKPMDefs + ":263); " + refCUCP + ":97", Note: notePerDU,
	},
	{
		Name: "RRC.ConnEstabAtt.sum", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_establishment.attempted_rrc_connection_establishments{cause: count} (summed over causes)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.15.1 (CC; OCUDU table: " + refKPMDefs + ":904); " + refCUCP + ":100-101",
		Note: "TS 28.552 defines only the per-cause subcounters RRC.ConnEstabAtt.Cause (their sum equals the RRCSetupRequests, " +
			"5.1.1.15.1 c)); this is that sum, named with the .sum suffix (naming UNVERIFIED for this clause). Per gNB-DU. OCUDU never resets the counter " +
			"(lib/rrc/metrics/rrc_du_metrics_aggregator.cpp:91-117 resets only the connection-number statistics).",
	},
	{
		Name: "RRC.ConnEstabSucc.sum", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_establishment.successful_rrc_connection_establishments{cause: count} (summed)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.15.2 (CC; OCUDU table: " + refKPMDefs + ":909); " + refCUCP + ":102-103", Note: "As RRC.ConnEstabAtt.sum (5.1.1.15.2 defines RRC.ConnEstabSucc.Cause).",
	},
	{
		Name: "RRC.ReEstabAtt", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_reestablishment.attempted_rrc_connection_reestablishments",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.17.1 (CC; OCUDU table: " + refKPMDefs + ":941); " + refCUCP + ":106-107", Note: "Per gNB-DU; no cause split.",
	},
	{
		Name: "RRC.ReEstabSuccWithUeContext", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_reestablishment.successful_rrc_connection_reestablishments_with_ue_context",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.17.2 (CC; OCUDU table: " + refKPMDefs + ":945); " + refCUCP + ":108-109", Note: "Per gNB-DU.",
	},
	{
		Name: "RRC.ReEstabSuccWithoutUeContext", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_reestablishment.successful_rrc_connection_reestablishments_without_ue_context",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.17.3 (CC; OCUDU table: " + refKPMDefs + ":950); " + refCUCP + ":110-111", Note: "Per gNB-DU.",
	},
	{
		Name: "RRC.ResumeAtt.sum", Scope: ScopeDU, Source: "cu-cp.rrcs.du[].rrc_connection_resume.attempted_rrc_connection_resumes{cause: count} (summed)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.18.1 (CC; OCUDU table: " + refKPMDefs + ":963); " + refCUCP + ":114", Note: noteResumeSum,
	},
	{
		Name: "RRC.ResumeSucc.sum", Scope: ScopeDU, Source: "cu-cp.rrcs.du[].rrc_connection_resume.successful_rrc_connection_resumes{cause: count} (summed)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.18.2 (CC; OCUDU table: " + refKPMDefs + ":968); " + refCUCP + ":115", Note: noteResumeSum,
	},
	{
		Name: "RRC.ResumeSuccByFallback.sum", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_resume.successful_rrc_connection_resumes_with_fallback{cause: count} (summed)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.18.3 (CC; OCUDU table: " + refKPMDefs + ":973); " + refCUCP + ":116-117", Note: "Per gNB-DU; TS 28.552 names it RRC.ResumeAtt.cause etc.: this is the sum over causes (.sum).",
	},
	{
		Name: "RRC.ResumeFollowedbyNetworkRelease", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_resume.rrc_connection_resumes_followed_by_network_release{cause: count} (summed)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.18.4 (CC; OCUDU table: " + refKPMDefs + ":979); " + refCUCP + ":118-119", Note: "Per gNB-DU. TS 28.552 5.1.1.18.4 has no cause split; OCUDU counts per resume cause and the adapter sums them.",
		history: "rrc_resumefollowedbynwrelease",
	},
	{
		Name: "RRC.ResumeFallbackToSetupAtt.sum", Scope: ScopeDU,
		Source:      "cu-cp.rrcs.du[].rrc_connection_resume.attempted_rrc_connection_resumes_followed_by_rrc_setup{cause: count} (summed)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.18.6 (CC; OCUDU table: " + refKPMDefs + ":987); " + refCUCP + ":120-121", Note: noteResumeSum,
	},

	// --- CU-CP wide (mobility, paging) ------------------------------------------------------
	{
		Name: "MM.HoPrepInterReq", Scope: ScopeCUCP, Source: "cu-cp.ngaps.nof_handover_preparations_requested",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.6.1.1 (CC; OCUDU table: OCUDU include/ocudu/cu_cp/mobility_management_metrics.h and " + refKPMDefs + ":299); " + refCUCP + ":75",
		Note:      "CU-CP total, not per NRCellCU or NRCellRelation; OCUDU never resets it (mobility_manager_metrics_aggregator.cpp:32-35).",
	},
	{
		Name: "MM.HoPrepInterSucc", Scope: ScopeCUCP, Source: "cu-cp.ngaps.nof_successful_handover_preparations",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.6.1.2 (CC; OCUDU table: " + refKPMDefs + ":303); " + refCUCP + ":76", Note: "CU-CP total.",
	},
	{
		Name: "MM.HoExeIntraReq", Scope: ScopeCUCP, Source: "cu-cp.rrcs.nof_handover_executions_requested",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.6.2.1 (CC; OCUDU table: " + refKPMDefs + ":374); " + refCUCP + ":128", Note: "CU-CP total (intra-gNB handovers).",
	},
	{
		Name: "MM.HoExeIntraSucc", Scope: ScopeCUCP, Source: "cu-cp.rrcs.nof_successful_handover_executions",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Approximation,
		Reference: "TS 28.552 V18.12.0 5.1.1.6.2.2 (CC; OCUDU table: " + refKPMDefs + ":379); " + refCUCP + ":129", Note: "CU-CP total.",
	},
	{
		Name: "PAG.ReceivedNbrCnInitiated", Scope: ScopeCUCP,
		Source:      "cu-cp.ngaps.ngap[].paging_measurement.nof_cn_initiated_paging_requests (summed over AMFs)",
		Aggregation: AggDelta, Unit: unitCount, Fidelity: Exact,
		Reference: "TS 28.552 V18.12.0 5.1.1.27.1 (CC; OCUDU table: OCUDU include/ocudu/ngap/ngap_metrics.h and " + refKPMDefs + ":1229); " + refCUCP + ":67-68",
		Note: "OCUDU counts NGAP Paging messages received from the AMF (lib/ngap/metrics/ngap_metrics_aggregator.cpp:37-45); " +
			"TS 28.552 5.1.1.27.1 c) counts the reception of a PAGING message from the AMF, measured object GNBCUCPFunction: the " +
			"same event and object (summed over the AMFs).",
	},
}

var (
	byName        map[string]*Measurement
	historyRule   = regexp.MustCompile(`[^a-z0-9]+`)
	historyNameRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
)

func init() {
	byName = make(map[string]*Measurement, len(Measurements))
	seen := map[string]string{}
	for i := range Measurements {
		m := &Measurements[i]
		if _, dup := byName[m.Name]; dup {
			panic("ranpm: measurement " + m.Name + " twice")
		}
		isVS := strings.HasPrefix(m.Name, "VS.")
		if isVS != (m.Fidelity == VendorSpecific) {
			panic("ranpm: " + m.Name + ": the VS. prefix and the vendor-specific fidelity go together")
		}
		h := m.history
		if h == "" {
			h = HistoryName(m.Name)
		}
		if !historyNameRe.MatchString(h) {
			panic(fmt.Sprintf("ranpm: %s: history name %q", m.Name, h))
		}
		if other, dup := seen[h]; dup {
			panic("ranpm: " + m.Name + " and " + other + " have the same history name " + h)
		}
		seen[h] = m.Name
		byName[m.Name] = m
	}
}

// Lookup returns the table row of a measurement name.
func Lookup(name string) (Measurement, bool) {
	m, ok := byName[name]
	if !ok {
		return Measurement{}, false
	}
	return *m, true
}

// HistoryName maps a measurement name to an NWDAF history value name (^[a-z][a-z0-9_]{0,31}$):
// lower case, and every run of characters other than [a-z0-9] becomes one "_"
// ("RRU.PrbUsedDl" -> "rru_prbuseddl", "VS.OCUDU.CqiMean" -> "vs_ocudu_cqimean"). A name whose
// result is longer than 32 characters has a fixed override in the table; a name outside the
// table gets the rule only.
func HistoryName(name string) string {
	if m, ok := byName[name]; ok && m.history != "" {
		return m.history
	}
	return strings.Trim(historyRule.ReplaceAllString(strings.ToLower(name), "_"), "_")
}

// MeasurementsOf returns the table rows of a scope, by name.
func MeasurementsOf(scope string) []Measurement {
	var out []Measurement
	for _, m := range Measurements {
		if m.Scope == scope {
			out = append(out, m)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
