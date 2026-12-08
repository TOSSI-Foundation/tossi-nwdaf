// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Command ran-pm-adapter subscribes to the OCUDU gNB's JSON metrics over its remote-control
// WebSocket, aggregates them per cell and minute without any UE identifier, and serves the
// records with TS 28.552 (approximated) and vendor-specific measurement names; see package
// datacollection/adapter/ranpm.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/ranpm"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("ran-pm-adapter", flag.ContinueOnError)
	fs.SetOutput(stderr)
	ws := fs.String("ws", "ws://127.0.0.1:8001", "OCUDU remote-control WebSocket URL (remote_control.bind_addr/port)")
	listen := fs.String("listen", ":9095", "HTTP listen address of the records API, /healthz and /metrics")
	minUEs := fs.Int("min-ues", ranpm.DefaultMinUEs, "minimum-UE guard k (at least 5; a smaller value is refused): per-UE-derived values based on fewer UEs are omitted")
	retention := fs.Duration("retention", ranpm.DefaultRetention, "how long finished records are kept")
	grace := fs.Duration("grace", ranpm.DefaultGrace, "how long a minute stays open after it ends")
	plmn := fs.String("plmn", "", "PLMN of the gNB (5 or 6 digits) added to the cell identifiers; OCUDU's JSON has none")
	maxObjects := fs.Int("max-objects", ranpm.DefaultMaxObjects, "maximum cells, DUs and CU-CPs tracked")
	macVol := fs.Bool("experimental-mac-volume", false,
		"compute the experimental cell DL MAC volume (records' \"experimental\" field only; never stored as NWDAF history)")
	periodMs := fs.Int("report-period-ms", 0, "RADIO report period: the gNB's metrics.periodicity.du_report_period (ms), "+
		"used to reconstruct the volume; must match --gnb-config when both are given")
	gnbConfig := fs.String("gnb-config", "", "the gNB's YAML configuration, to read du_report_period from")
	maxGap := fs.Duration("max-report-gap", 0, "WALL-CLOCK completeness threshold (required with --experimental-mac-volume): "+
		"a larger gap between scheduler reports withholds the minute's volume; calibrate it on the radio in use; --grace must be at least this")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var mv *ranpm.MacVolumeOptions
	if *macVol {
		var cfg []byte
		if *gnbConfig != "" {
			b, err := os.ReadFile(*gnbConfig)
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 2
			}
			cfg = b
		}
		var err error
		if mv, err = ranpm.MacVolumeConfig(*periodMs, cfg, *maxGap); err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	} else if *periodMs != 0 || *gnbConfig != "" || *maxGap != 0 {
		fmt.Fprintln(stderr, "--report-period-ms, --gnb-config and --max-report-gap need --experimental-mac-volume")
		return 2
	}
	agg, err := ranpm.NewAggregator(ranpm.AggregatorOptions{
		MinUEs: *minUEs, Retention: *retention, Grace: *grace,
		PLMN: *plmn, MaxObjects: *maxObjects, MacVolume: mv,
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	srv := ranpm.NewServer(agg)
	src, err := ranpm.NewSource(ranpm.SourceOptions{URL: *ws, Observe: srv.Observe, OnState: func(up bool, err error) {
		srv.OnState(up, err)
		switch {
		case up:
			fmt.Fprintf(stderr, "ran-pm-adapter: subscribed to %s\n", *ws)
		case err != nil:
			fmt.Fprintf(stderr, "ran-pm-adapter: session with %s ended: %v\n", *ws, err)
		}
	}}, agg)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go src.Run(ctx)
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				agg.Flush(now)
			}
		}
	}()
	hs := &http.Server{Addr: *listen, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx) //nolint:errcheck // exiting; ListenAndServe reports the outcome
	}()
	fmt.Fprintf(stderr, "ran-pm-adapter: serving %s on %s (OCUDU schema %s, k=%d)\n", ranpm.RecordsPath, *listen,
		ranpm.SchemaCommit, agg.Options().MinUEs)
	if v := agg.Options().MacVolume; v != nil {
		fmt.Fprintf(stderr, "ran-pm-adapter: EXPERIMENTAL %s: radio report period %s, wall-clock max report gap %s, grace %s\n",
			ranpm.ExpMacVolDl, v.ReportPeriod, v.MaxReportGap, agg.Options().Grace)
	}
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
