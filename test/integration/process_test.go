// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration

package integration

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/test/fakenrf"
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

// TestBinaryStopsOnSIGTERM builds the nwdaf binary, runs it as Kubernetes would
// ("nwdaf -cfg <file>") against the in-process fake NRF, waits until it is ready (which
// includes NRF registration), sends SIGTERM and expects deregistration and a clean exit.
func TestBinaryStopsOnSIGTERM(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "nwdaf")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	// The fake takes as long as the TossiCore NRF to deregister (1 s before deleting).
	nrf := fakenrf.New(t, fakenrf.Options{Mode: fakenrf.TossiCore, DeregisterDelay: fakenrf.TossiCoreDeregisterDelay})
	sbiPort, metricsPort := freePort(t), freePort(t)
	cfgPath := filepath.Join(dir, "nwdafcfg.yaml")
	cfg := fmt.Sprintf(`
info: {version: 1.0.0}
configuration:
  plmnList: [{mcc: "001", mnc: "01"}]
  nrfUri: %s
  sbi: {scheme: http, bindingIPv4: 127.0.0.1, port: %d}
  nrf: {registrationRetry: 100ms}
  metricsPort: %d
  shutdownGracePeriod: 5s
  mongodb: {enabled: false}
`, nrf.URL(), sbiPort, metricsPort)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	cmd := exec.CommandContext(t.Context(), bin, "-cfg", cfgPath)
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.Env = append(os.Environ(), "NF_ID=")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	defer func() {
		if cmd.ProcessState == nil {
			if err := cmd.Process.Kill(); err != nil {
				t.Logf("kill: %v", err)
			}
		}
	}()

	waitFor(t, "the binary to become ready", func() bool {
		resp, err := get(t, http.DefaultClient, fmt.Sprintf("http://127.0.0.1:%d/readyz", metricsPort))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("exit after SIGTERM: %v\n%s", err, out.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("binary did not exit within 10s of SIGTERM\n%s", out.String())
	}
	if nrf.Count(http.MethodPut) == 0 || nrf.Count(http.MethodDelete) != 1 {
		t.Errorf("fake NRF saw %d PUT and %d DELETE; want a registration and one deregistration",
			nrf.Count(http.MethodPut), nrf.Count(http.MethodDelete))
	}
	// The binary waited for the NRF to answer the DELETE before exiting.
	if id := registeredID(t, nrf); nrf.Profile(id) != nil {
		t.Errorf("profile %s still in the NRF after the binary exited", id)
	}
	for _, want := range []string{
		"SBI server listening", "Registered with the NRF", "TossiCore NWDAF stopping",
		"Deregistered from the NRF", "TossiCore NWDAF stopped",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("log lacks %q:\n%s", want, out.String())
		}
	}
}
