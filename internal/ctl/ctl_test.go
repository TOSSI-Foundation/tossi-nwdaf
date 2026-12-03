// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ctl

// Golden tests against the NWDAF's own Nnwdaf handlers, served by httptest: the engine is
// built as service.NewRuntime builds it, with the Nnwdaf routers and producer. The whole
// runtime is driven in test/integration.

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analyticsinfo"
	"github.com/TOSSI-Foundation/tossi-nwdaf/eventssubscription"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/producer"
)

var update = flag.Bool("update", false, "rewrite the golden files")

// nwdaf serves the Nnwdaf services as the runtime does (h2c and HTTP/1.1).
func nwdaf(t *testing.T) string {
	t.Helper()
	e := sbi.NewEngine(sbi.Options{APIs: []sbi.API{
		{Name: eventssubscription.API, Versions: []string{"v1"}}, {Name: analyticsinfo.API, Versions: []string{"v1"}},
	}})
	p := producer.New(analytics.None{})
	eventssubscription.AddRoutes(sbi.Group(e, eventssubscription.API, "v1"), p)
	analyticsinfo.AddRoutes(sbi.Group(e, analyticsinfo.API, "v1"), p)
	srv := httptest.NewUnstartedServer(e)
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

func run(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := Main(t.Context(), args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name+".golden")
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("output differs from %s:\n--- got\n%s--- want\n%s", path, got, want)
	}
}

func writeFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "body.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Command and flag names.
const (
	cmdSubscribe   = "subscribe"
	cmdUpdate      = "update"
	cmdUnsubscribe = "unsubscribe"
	flagEventID    = "-event-id"
	flagNWDAF      = "-nwdaf"
	ueMobility     = "UE_MOBILITY"
	cmdAnalytics   = "analytics"
)

const validSubscription = `{"eventSubscriptions":[{"event":"UE_MOBILITY","tgtUe":{"anyUe":true}}],
  "notificationURI":"http://consumer.example.org:8080/notify","supportedFeatures":"0"}`

// TestCommands: each command against the NWDAF's handlers. With no analytics engine and an
// unsupported event, the NWDAF rejects every request, so the answers are ProblemDetails,
// printed with the status; exit status 1.
func TestCommands(t *testing.T) {
	root := nwdaf(t)
	valid := writeFile(t, validSubscription)
	missing := writeFile(t, `{"eventSubscriptions":[{"event":"UE_MOBILITY"}]}`)
	for _, tc := range []struct {
		name string
		args []string
		code int
	}{
		{cmdSubscribe, []string{cmdSubscribe, "-f", valid}, ExitResponse},
		{"subscribe-missing-ie", []string{cmdSubscribe, "-f", missing}, ExitResponse},
		{cmdUpdate, []string{cmdUpdate, "-f", valid, "sub-1"}, ExitResponse},
		{"update-uri", []string{cmdUpdate, "-f", valid, root + "/nnwdaf-eventssubscription/v1/subscriptions/sub-2"}, ExitResponse},
		{cmdUnsubscribe, []string{cmdUnsubscribe, "sub-1"}, ExitResponse},
		{cmdAnalytics, []string{cmdAnalytics, flagEventID, ueMobility, "-q", `tgt-ue={"anyUe":true}`}, ExitResponse},
		{"analytics-bad-features", []string{cmdAnalytics, flagEventID, ueMobility, "-q", "supported-features=xyz"}, ExitResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, h2c := range []string{"true", "false"} {
				code, out, errOut := run(t, append([]string{flagNWDAF, root, "-h2c=" + h2c}, tc.args...)...)
				if code != tc.code || errOut != "" {
					t.Fatalf("h2c=%s: exit %d (want %d), stderr %q, stdout %q", h2c, code, tc.code, errOut, out)
				}
				golden(t, tc.name, out)
			}
		})
	}
}

// TestUsageErrors: invalid arguments are refused before anything is sent (exit status 2).
func TestUsageErrors(t *testing.T) {
	root := nwdaf(t)
	notJSON := writeFile(t, `{"eventSubscriptions":`)
	twoValues := writeFile(t, validSubscription+validSubscription)
	wrongType := writeFile(t, `{"eventSubscriptions":"UE_MOBILITY"}`)
	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"no command", nil, "Usage: nwdafctl"},
		{"unknown command", []string{"status"}, `unknown command "status"`},
		{"unknown flag", []string{"-verbose", "subscribe"}, "flag provided but not defined"},
		{"subscribe without -f", []string{"subscribe"}, "-f is required"},
		{"subscribe with argument", []string{cmdSubscribe, "-f", notJSON, "extra"}, "takes no argument"},
		{"truncated JSON", []string{cmdSubscribe, "-f", notJSON}, "not an NnwdafEventsSubscription"},
		{"two JSON values", []string{cmdSubscribe, "-f", twoValues}, "more than one JSON value"},
		{"wrong JSON type", []string{cmdSubscribe, "-f", wrongType}, "not an NnwdafEventsSubscription"},
		{"missing file", []string{cmdSubscribe, "-f", "/nonexistent/body.json"}, "no such file"},
		{"update without ID", []string{cmdUpdate, "-f", notJSON}, "one subscription ID"},
		{"unsubscribe two IDs", []string{cmdUnsubscribe, "a", "b"}, "one subscription ID"},
		{"unsubscribe bad URI", []string{cmdUnsubscribe, "http://"}, "not a resource URI"},
		{"analytics without event", []string{"analytics"}, "-event-id is required"},
		{"analytics bad -q", []string{cmdAnalytics, flagEventID, ueMobility, "-q", "novalue"}, "not name=value"},
		{"bad -nwdaf", []string{flagNWDAF, "nwdaf:29520", cmdUnsubscribe, "x"}, "is not an http or https URI"},
		{"discover without -nrf", []string{"discover"}, "discover needs -nrf"},
		{"listen negative count", []string{cmdListen, "-n", "-1"}, "-n must not be negative"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := tc.args
			if len(args) == 0 || !strings.HasPrefix(args[0], flagNWDAF) {
				args = append([]string{flagNWDAF, root}, args...)
				if len(tc.args) == 0 {
					args = nil
				}
			}
			code, out, errOut := run(t, args...)
			if code != ExitUsage || !strings.Contains(errOut, tc.wantErr) || out != "" {
				t.Errorf("exit %d (want %d), stderr %q (want %q), stdout %q", code, ExitUsage, errOut, tc.wantErr, out)
			}
		})
	}
}

// TestConnectionFailure: no answer is exit status 3, reported on stderr.
func TestConnectionFailure(t *testing.T) {
	code, out, errOut := run(t, flagNWDAF, "http://127.0.0.1:1", "-timeout", "2s", cmdUnsubscribe, "sub-1")
	if code != ExitTransport || out != "" || !strings.Contains(errOut, "no answer") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
	code, _, errOut = run(t, "-nrf", "http://127.0.0.1:1", "-timeout", "2s", "discover")
	if code != ExitTransport || !strings.Contains(errOut, "NRF discovery") {
		t.Errorf("discover: exit %d, stderr %q", code, errOut)
	}
}

// TestListen: notifications (an array of NnwdafEventsSubscriptionNotification) are printed and
// answered 204; anything else is answered 400 ProblemDetails and not counted; the listener stops
// after -n notifications.
func TestListen(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var errOut bytes.Buffer
	result := make(chan int, 1)
	go func() {
		result <- Main(ctx, []string{cmdListen, "-addr", "127.0.0.1:0", "-n", "1"}, pw, &errOut)
		_ = pw.Close()
	}()
	lines := bufio.NewScanner(pr)
	if !lines.Scan() {
		t.Fatal("no listening line")
	}
	first := lines.Text()
	addr := strings.Fields(strings.TrimPrefix(first, "listening on "))[0]
	post := func(body string) int {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/nwdaf-notify/1", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := post(`[]`); code != http.StatusBadRequest {
		t.Errorf("empty array answered %d, want 400", code)
	}
	if code := post(`{"notifCorrId":"1"}`); code != http.StatusBadRequest {
		t.Errorf("an object answered %d, want 400", code)
	}
	if code := post(`[{"notifCorrId":"corr-1","eventNotifications":[{"event":"UE_MOBILITY"}]}]`); code != http.StatusNoContent {
		t.Errorf("a notification answered %d, want 204", code)
	}
	if code := <-result; code != ExitOK {
		t.Errorf("listen exit %d", code)
	}
	var rest strings.Builder
	for lines.Scan() {
		rest.WriteString(lines.Text() + "\n")
	}
	golden(t, cmdListen, rest.String())
	if !strings.Contains(errOut.String(), "rejected") {
		t.Errorf("stderr %q, want the rejected notifications reported", errOut.String())
	}
}

// cmdListen is the listen command.
const cmdListen = "listen"

// TestListenConcurrent: notifications that arrive at the same time are all
// counted, so `listen -n 3` ends after three of them.
func TestListenConcurrent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pr.Close() })
	result := make(chan int, 1)
	go func() {
		result <- Main(ctx, []string{cmdListen, "-addr", "127.0.0.1:0", "-n", "3"}, pw, io.Discard)
		_ = pw.Close()
	}()
	lines := bufio.NewScanner(pr)
	if !lines.Scan() {
		t.Fatal("no listening line")
	}
	addr := strings.Fields(strings.TrimPrefix(lines.Text(), "listening on "))[0]
	go func() { // drain stdout, so the listener never blocks on the pipe
		for lines.Scan() {
		}
	}()
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := fmt.Sprintf(`[{"notifCorrId":"corr-%d","eventNotifications":[{"event":"UE_MOBILITY"}]}]`, i)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/nwdaf-notify/1", strings.NewReader(body))
			if err != nil {
				t.Error(err)
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			_ = resp.Body.Close()
		}()
	}
	wg.Wait()
	select {
	case code := <-result:
		if code != ExitOK {
			t.Errorf("listen exit %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("listen -n 3 did not end after three notifications")
	}
}
