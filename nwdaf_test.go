// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	progName = "nwdaf"
	cfgFlag  = "-cfg"
)

func freePort(t *testing.T) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "nwdafcfg.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestCommandLine runs the CLI in-process. With a valid configuration the NWDAF serves
// until the context is cancelled (as SIGTERM does in main), then exits without error.
func TestCommandLine(t *testing.T) {
	t.Setenv("NF_ID", "")
	valid := writeConfig(t, fmt.Sprintf(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: http://127.0.0.1:29510
  sbi: {scheme: http, bindingIPv4: 127.0.0.1, port: %d}
  metricsPort: %d
  shutdownGracePeriod: 2s
  mongodb: {enabled: false}
`, freePort(t), freePort(t)))
	bad := writeConfig(t, "info: {version: 1.0.0}\nconfiguration: {}\n")

	cases := []struct {
		name    string
		args    []string
		wantErr bool
	}{
		{"valid config, stopped by context", []string{progName, cfgFlag, valid}, false},
		{"missing -cfg", []string{progName}, true},
		{"missing file", []string{progName, cfgFlag, "does-not-exist.yaml"}, true},
		{"invalid config", []string{progName, cfgFlag, bad}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			err := newApp().Run(ctx, tc.args)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Run(%v) error = %v, want error %t", tc.args, err, tc.wantErr)
			}
		})
	}
}
