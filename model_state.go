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
	"sort"
	"text/tabwriter"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/accuracy"
	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	storemongo "github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/mongo"
	"github.com/urfave/cli/v3"
)

// modelStateCommand is "nwdaf model-state": the operator's view of and control over the MTLF
// model lifecycle at this AnLF (collection ml_model_states, mlmodel lifecycle). The running
// NWDAF reads the requests every minute:
//
//	list                          every artefact: this AnLF's decision and the operator's request
//	approve -sha S -by NAME       reinstate a SUSPENDED artefact (only with fresh shadow evidence)
//	revoke  -sha S -by NAME       revoke an artefact permanently (tombstoned)
//	shadow  -key K -sha S -by NAME  evaluate a candidate (validated at the MTLF) in shadow
//	assess  -key K -model M [-since T]  the dependency-aware evidence the AnLF decides on
//	                              (from the stored outcomes; for an approval or a promotion)
func modelStateCommand() *cli.Command {
	flags := func(extra ...cli.Flag) []cli.Flag {
		return append([]cli.Flag{
			&cli.StringFlag{Name: "cfg", Usage: "nwdaf config file (for the MongoDB URL and database)", Required: true},
			&cli.DurationFlag{Name: "connect-timeout", Value: 30 * time.Second, Usage: "how long to wait for MongoDB"},
		}, extra...)
	}
	req := func(name, usage, state string, needKey bool) *cli.Command {
		f := []cli.Flag{
			&cli.StringFlag{Name: "sha", Usage: "the artefact's SHA-256", Required: true},
			&cli.StringFlag{Name: "by", Usage: "the operator's name (recorded)", Required: true},
			&cli.StringFlag{Name: "reason", Usage: "why (recorded)"},
		}
		if needKey {
			f = append(f, &cli.StringFlag{Name: "key", Usage: "model key, e.g. NF_LOAD/AMF/load_mean", Required: true})
		}
		return &cli.Command{Name: name, Usage: usage, Flags: flags(f...), Action: func(ctx context.Context, c *cli.Command) error {
			return withModelStates(c, func(ms store.ModelStates) error {
				return putRequest(ctx, ms, c, state, needKey, os.Stdout)
			})
		}}
	}
	return &cli.Command{
		Name:  "model-state",
		Usage: "list and control the MTLF model lifecycle at this AnLF (ml_model_states)",
		Commands: []*cli.Command{
			{Name: "list", Usage: "list every artefact's state", Flags: flags(), Action: func(ctx context.Context, c *cli.Command) error {
				return withModelStates(c, func(ms store.ModelStates) error { return listStates(ctx, ms, os.Stdout) })
			}},
			req("approve", "approve the reinstatement of a suspended artefact", store.ModelReinstateApproved, false),
			req("revoke", "revoke an artefact permanently", store.ModelRevoked, false),
			req("shadow", "evaluate a candidate artefact in shadow", store.ModelShadowRequested, true),
			{
				Name: "assess", Usage: "the dependency-aware evidence of a model (served or shadow)", Flags: flags(
					&cli.StringFlag{Name: "key", Required: true}, &cli.StringFlag{Name: "model", Required: true},
					&cli.StringFlag{Name: "since", Usage: "RFC 3339 (default: 48 h ago)"},
					&cli.FloatFlag{Name: "floor", Value: 0.5, Usage: "coverage floor (prediction.disableBelow / 100)"}),
				Action: assessModel,
			},
		},
	}
}

func assessModel(ctx context.Context, c *cli.Command) error {
	since := time.Now().Add(-48 * time.Hour)
	if v := c.String("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return fmt.Errorf("-since: %w", err)
		}
		since = t
	}
	return withStore(c, func(st store.Store) error {
		acc := accuracy.New(accuracy.Options{Store: st.Accuracy()})
		if err := acc.Load(ctx); err != nil {
			return err
		}
		a := acc.Assess(c.String("key"), c.String("model"), since, time.Now(), c.Float("floor"))
		_, err := fmt.Fprintf(os.Stdout, "%s %s since %s:\n  judged %d (paired %d), %d batches of %d (tau %.1f)\n"+
			"  coverage %.3f (bounds %.3f..%.3f), paired interval score %+.4f (bounds %+.4f..%+.4f), served error diff %+.4f\n"+
			"  suspend: %v   reinstatable: %v\n", c.String("key"), c.String("model"), since.UTC().Format(time.RFC3339),
			a.N, a.PairedN, a.Batches, a.BatchLen, a.Tau, a.Coverage, a.CoverageLo, a.CoverageHi, a.DIS, a.DISLo, a.DISHi,
			a.DAE, a.Suspend(), a.Reinstatable())
		return err
	})
}

func withModelStates(c *cli.Command, f func(store.ModelStates) error) error {
	return withStore(c, func(st store.Store) error { return f(st.ModelStates()) })
}

func withStore(c *cli.Command, f func(store.Store) error) error {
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
		return errors.New("mongodb.enabled is false: the model states are kept in memory only")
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
	return f(st)
}

// putRequest writes one operator request; approve and revoke take the key from this AnLF's
// record of the artefact (an artefact it never saw cannot be approved or revoked by SHA alone).
func putRequest(ctx context.Context, ms store.ModelStates, c *cli.Command, state string, needKey bool, w io.Writer) error {
	s := store.ModelState{SHA256: c.String("sha"), State: state, Reason: c.String("reason"), At: time.Now(), By: c.String("by")}
	if s.By == "anlf" || s.By == "mtlf" {
		return errors.New("-by names the operator, not anlf or mtlf")
	}
	if needKey {
		s.Key = c.String("key")
	} else {
		all, err := ms.All(ctx)
		if err != nil {
			return err
		}
		for _, x := range all {
			if x.SHA256 == s.SHA256 && x.Key != "" {
				s.Key, s.ModelID = x.Key, x.ModelID
			}
		}
		if s.Key == "" {
			return fmt.Errorf("no record of artefact %s here: list shows the known ones", s.SHA256)
		}
	}
	if err := ms.Put(ctx, s); err != nil {
		return err
	}
	_, err := fmt.Fprintf(w, "%s %s requested by %s (the NWDAF applies it within a minute)\n", state, s.SHA256, s.By)
	return err
}

func listStates(ctx context.Context, ms store.ModelStates, w io.Writer) error {
	all, err := ms.All(ctx)
	if err != nil {
		return err
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].SHA256 != all[j].SHA256 {
			return all[i].SHA256 < all[j].SHA256
		}
		return all[i].At.Before(all[j].At)
	})
	tw := tabwriter.NewWriter(w, 2, 8, 2, ' ', 0)
	fmt.Fprintln(tw, "SHA256\tKEY\tMODEL\tSTATE\tBY\tAT\tREASON")
	for _, s := range all {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", s.SHA256[:12], s.Key, s.ModelID, s.State, s.By,
			s.At.UTC().Format(time.RFC3339), s.Reason)
	}
	return tw.Flush()
}
