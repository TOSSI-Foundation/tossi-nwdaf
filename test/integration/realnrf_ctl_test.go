// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && realnrf

package integration

import (
	"bytes"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/ctl"
)

// TestRealNRFNwdafctl: nwdafctl discovers the running NWDAF through the real TossiCore NRF
// (target NWDAF, requester AMF), and its
// Nnwdaf requests reach that NWDAF, whose ProblemDetails it prints.
func TestRealNRFNwdafctl(t *testing.T) {
	n := useCleanRealNRF(t)
	// A fixed port, as deployed (29520): with port 0 the profile is built before the bind and
	// carries no port.
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	rt := startOnRealNRF(t, n, time.Minute, false, func(c *factory.Configuration) { c.Sbi.Port = port })
	root := "http://" + rt.SBIAddr().String()

	run := func(args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		code := ctl.Main(t.Context(), args, &out, &errOut)
		return code, out.String(), errOut.String()
	}

	code, out, errOut := run("-nrf", n.url, "discover")
	t.Logf("discover:\n%s", out)
	if code != ctl.ExitOK || errOut != "" || !strings.Contains(out, "1 NWDAF instance(s)") ||
		!strings.Contains(out, "nnwdaf-eventssubscription "+root) || !strings.Contains(out, "nnwdaf-analyticsinfo "+root) {
		t.Errorf("discover: exit %d, stderr %q, stdout %q; want this NWDAF with both services at %s", code, errOut, out, root)
	}
	code, out, _ = run("-nrf", n.url, "discover", "-service", "nnwdaf-analyticsinfo")
	if code != ctl.ExitOK || !strings.Contains(out, "1 NWDAF instance(s)") {
		t.Errorf("discover with service-names: exit %d, %q", code, out)
	}

	code, out, _ = run("-nwdaf", root, "analytics", "-event-id", "UE_MOBILITY")
	if code != ctl.ExitResponse || !strings.Contains(out, "HTTP 400 Bad Request") || !strings.Contains(out, "MANDATORY_QUERY_PARAM_INCORRECT") {
		t.Errorf("analytics: exit %d, %q", code, out)
	}
	code, out, _ = run("-nwdaf", root, "unsubscribe", "sub-1")
	if code != ctl.ExitResponse || !strings.Contains(out, "SUBSCRIPTION_NOT_FOUND") {
		t.Errorf("unsubscribe: exit %d, %q", code, out)
	}
}
