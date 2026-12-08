// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package service

// The taps that feed the history aggregator (analytics/series) from the existing collectors,
// without changing them.

import (
	"slices"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/series"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sliceload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/uecount"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/upusage"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection"
	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/nrfload"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/metrics"
)

// historyRecorder is the data collection's Recorder: the metrics, plus the count of each
// accepted report for the history. Every other metrics method (StateRecorder among them) is
// promoted unchanged.
type historyRecorder struct {
	*metrics.Metrics
	history *series.Aggregator
}

func (h historyRecorder) ObserveEEReport(kind, event string) {
	h.Metrics.ObserveEEReport(kind, event)
	h.history.ObserveEEReport(kind, event)
}

// userPlaneFanout passes each UPF usage report to the per-slice aggregator and the history.
type userPlaneFanout struct {
	live    *upusage.Aggregator
	history *series.Aggregator
}

func (f userPlaneFanout) ObserveUsage(producer string, u datacollection.Usage) {
	f.live.ObserveUsage(producer, u)
	f.history.ObserveUsage(producer, u)
}

func (f userPlaneFanout) Forget(producer string) { f.live.Forget(producer) }

var _ datacollection.UserPlaneSink = userPlaneFanout{}

// nrfSource keeps a nil *nrfload.Store out of the interface.
func nrfSource(s *nrfload.Store) series.NRFSource {
	if s == nil {
		return nil
	}
	return s
}

// historySources returns the inputs of the history created after it, nil ones left out, and the
// slices whose UE counts the AMFs report (the S-NSSAI areas of UES_IN_AREA_REPORT).
func (r *Runtime) historySources() (series.ResourceSource, series.SliceSource, series.UESource, []gen.Snssai) {
	var res series.ResourceSource
	if r.ResourceMetrics != nil {
		res = r.ResourceMetrics
	}
	var slices series.SliceSource
	if r.SliceLoad != nil {
		slices = r.SliceLoad
	}
	var ues series.UESource
	var ueSlices []gen.Snssai
	if r.UeCounts != nil {
		ues = r.UeCounts
		if a := r.cfg.DataCollection.Amf; a != nil {
			for _, ev := range a.Events {
				if ev.Type == string(gen.UESINAREAREPORT) && ev.Snssai != nil {
					s := gen.Snssai{Sst: ev.Snssai.Sst}
					if ev.Snssai.Sd != "" {
						sd := ev.Snssai.Sd
						s.Sd = &sd
					}
					ueSlices = append(ueSlices, s)
				}
			}
		}
	}
	return res, slices, ues, ueSlices
}

// The wrapper keeps the optional recorder interfaces the data collection looks for.
var (
	_ datacollection.Recorder      = historyRecorder{}
	_ datacollection.StateRecorder = historyRecorder{}
)

// ueSamples adapts uecount.Counter to sliceload.UESource.
type ueSamples struct{ c *uecount.Counter }

func (u ueSamples) UESamples(slice gen.Snssai, from, to time.Time) []sliceload.UESample {
	var out []sliceload.UESample
	for _, s := range u.c.Samples(slice, from, to) {
		out = append(out, sliceload.UESample{At: s.At, UEs: s.UEs})
	}
	return out
}

// predictionNFTypes are the NF types whose load the NWDAF follows (the models it asks for).
func predictionNFTypes(cfg *factory.Configuration) []gen.NFType {
	seen := map[string]bool{}
	var out []gen.NFType
	add := func(types []string) {
		for _, t := range types {
			if !seen[t] {
				seen[t] = true
				out = append(out, gen.NFType(t))
			}
		}
	}
	add(cfg.Nrf.StatusSubscriptionNfTypes)
	if nl := cfg.DataCollection.NrfLoad; nl != nil && factory.BoolValue(nl.Enabled) {
		add(nl.NfTypes)
	}
	return out
}

// configuredSlices are the slices of analytics.sliceLoad.
func configuredSlices(a *factory.Analytics) []gen.Snssai {
	var out []gen.Snssai
	for _, s := range a.SliceLoad.Slices {
		snssai := gen.Snssai{Sst: s.Sst}
		if s.Sd != "" {
			sd := strings.ToLower(s.Sd)
			snssai.Sd = &sd
		}
		out = append(out, snssai)
	}
	return out
}

// taiOf is the TAI of a configured event (the TAC in lower case).
func taiOf(t factory.EventTai) gen.Tai {
	return gen.Tai{PlmnId: gen.PlmnId{Mcc: t.Mcc, Mnc: t.Mnc}, Tac: strings.ToLower(t.Tac)}
}

// configuredTAIs are the tracking areas of the AMF UES_IN_AREA_REPORT TAI areas.
func configuredTAIs(cfg *factory.Configuration) []gen.Tai {
	var out []gen.Tai
	if cfg.DataCollection == nil || cfg.DataCollection.Amf == nil {
		return nil
	}
	for _, ev := range cfg.DataCollection.Amf.Events {
		if ev.Type == string(gen.UESINAREAREPORT) && ev.Tai != nil {
			out = append(out, taiOf(*ev.Tai))
		}
	}
	return out
}

// netPerfTAIs are the configured tracking areas when NETWORK_PERFORMANCE is provided.
func netPerfTAIs(cfg *factory.Configuration) []gen.Tai {
	if cfg.Analytics == nil || !slices.Contains(cfg.Analytics.Engines, factory.EngineNetworkPerformance) {
		return nil
	}
	return configuredTAIs(cfg)
}
