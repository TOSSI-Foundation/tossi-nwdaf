// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/urfave/cli/v3"
)

// TestModelStateRequests: approve and revoke take the key from this AnLF's record; an unknown
// artefact is refused; the operator cannot write as anlf; list shows both records.
func TestModelStateRequests(t *testing.T) {
	ctx := context.Background()
	ms := memory.New(memory.Options{}).ModelStates()
	sha := strings.Repeat("ab", 32)
	if err := ms.Put(ctx, store.ModelState{
		SHA256: sha, Key: "NF_LOAD/AMF/load_mean", ModelID: "m1", State: store.ModelSuspended,
		Reason: "coverage below the floor", At: time.Now(), By: "anlf",
	}); err != nil {
		t.Fatal(err)
	}
	run := func(state string, needKey bool, args ...string) error {
		var err error
		cmd := &cli.Command{Name: "x", Flags: []cli.Flag{
			&cli.StringFlag{Name: "sha"}, &cli.StringFlag{Name: "by"}, &cli.StringFlag{Name: "reason"}, &cli.StringFlag{Name: "key"},
		}, Action: func(ctx context.Context, c *cli.Command) error {
			err = putRequest(ctx, ms, c, state, needKey, &bytes.Buffer{})
			return nil
		}}
		if rerr := cmd.Run(ctx, append([]string{"x"}, args...)); rerr != nil {
			t.Fatal(rerr)
		}
		return err
	}
	if err := run(store.ModelReinstateApproved, false, "-sha", sha, "-by", "ops-1"); err != nil {
		t.Fatal(err)
	}
	if err := run(store.ModelRevoked, false, "-sha", strings.Repeat("cd", 32), "-by", "ops-1"); err == nil {
		t.Error("an unknown artefact was accepted")
	}
	if err := run(store.ModelRevoked, false, "-sha", sha, "-by", "anlf"); err == nil {
		t.Error("the operator wrote as anlf")
	}
	var out bytes.Buffer
	if err := listStates(ctx, ms, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), store.ModelSuspended) || !strings.Contains(out.String(), store.ModelReinstateApproved) {
		t.Fatalf("list:\n%s", out.String())
	}
}
