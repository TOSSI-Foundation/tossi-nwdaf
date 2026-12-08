// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/history"
	storemongo "github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/mongo"
	"github.com/urfave/cli/v3"
)

// exportHistoryCommand is "nwdaf export-history": the historical aggregates of one series from
// the NWDAF's MongoDB (the one the configuration names), as JSON Lines or CSV.
func exportHistoryCommand() *cli.Command {
	return &cli.Command{
		Name:  "export-history",
		Usage: "export the historical aggregates of one series (agg_series) as JSON Lines or CSV",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "cfg", Usage: "nwdaf config file (for the MongoDB URL and database)", Required: true},
			&cli.StringFlag{Name: "series", Usage: "series: nf_load, nf_resource, slice_sessions, slice_ues, upf_usage, ee_reports", Required: true},
			&cli.StringFlag{Name: "from", Usage: "start, RFC 3339 (default: 35 days before -to)"},
			&cli.StringFlag{Name: "to", Usage: "end (exclusive), RFC 3339 (default: now)"},
			&cli.StringFlag{Name: "format", Value: history.FormatJSONL, Usage: "jsonl or csv"},
			&cli.StringFlag{Name: "out", Usage: "output file (default: standard output)"},
			&cli.DurationFlag{Name: "connect-timeout", Value: 30 * time.Second, Usage: "how long to wait for MongoDB"},
		},
		Action: exportHistory,
	}
}

func exportHistory(ctx context.Context, c *cli.Command) error {
	path, err := filepath.Abs(c.String("cfg"))
	if err != nil {
		return err
	}
	cfg, err := factory.Load(path)
	if err != nil {
		return err
	}
	m := cfg.Configuration.Mongodb
	if !factory.BoolValue(m.Enabled) {
		return errors.New("mongodb.enabled is false: there is no stored history")
	}
	req := history.Request{Series: c.String("series"), Format: c.String("format")}
	for _, f := range []struct {
		name string
		dst  *time.Time
	}{{"from", &req.From}, {"to", &req.To}} {
		if v := c.String(f.name); v != "" {
			if *f.dst, err = time.Parse(time.RFC3339, v); err != nil {
				return fmt.Errorf("-%s: %w", f.name, err)
			}
		}
	}
	st, err := storemongo.Open(storemongo.Options{
		URL: m.Url, Database: m.Name, OperationTimeout: m.OperationTimeout,
		ServerSelectionTimeout: m.ServerSelectionTimeout, HistoryRetention: cfg.Configuration.Analytics.History.Retention,
	})
	if err != nil {
		return err
	}
	defer func() { _ = st.Close(context.Background()) }()
	deadline := time.Now().Add(c.Duration("connect-timeout"))
	for !st.Ready() {
		if time.Now().After(deadline) {
			_, last := st.Status()
			return fmt.Errorf("MongoDB not ready after %s: %v", c.Duration("connect-timeout"), last)
		}
		time.Sleep(200 * time.Millisecond)
	}
	var w io.Writer = os.Stdout
	if out := c.String("out"); out != "" {
		f, cerr := os.Create(out)
		if cerr != nil {
			return cerr
		}
		defer f.Close()
		w = f
	}
	n, err := history.Export(ctx, st.History(), req, w)
	fmt.Fprintf(os.Stderr, "exported %d points of %s\n", n, req.Series)
	return err
}
