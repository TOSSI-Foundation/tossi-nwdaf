// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package ctl is nwdafctl, the NWDAF consumer CLI (cmd/nwdafctl). It acts as an
// NF service consumer of the NWDAF:
//   - Nnwdaf_EventsSubscription (TS 29.520 §5.1): subscribe (POST), update (PUT), unsubscribe
//     (DELETE);
//   - Nnwdaf_AnalyticsInfo (TS 29.520 §5.2): analytics (GET /analytics);
//   - listen: receives NnwdafEventsSubscriptionNotify (an array of
//     NnwdafEventsSubscriptionNotification, TS29520_Nnwdaf_EventsSubscription.yaml callbacks)
//     and prints each notification;
//   - discover: NRF NFDiscover of NWDAF instances (TS 29.510 §5.3.2.2).
//
// Every answer is printed: the status line, Location when present, and the body (a
// ProblemDetails for an error). Exit status: 0 success; 1 the peer answered with an error;
// 2 invalid usage; 3 no answer (connection failure, timeout).
package ctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

// Exit statuses.
const (
	ExitOK        = 0
	ExitResponse  = 1 // the peer answered with an error status
	ExitUsage     = 2
	ExitTransport = 3 // no answer
)

const (
	peerNWDAF          = "NWDAF"
	eventsSubscription = "/nnwdaf-eventssubscription/v1/subscriptions"
	analyticsInfo      = "/nnwdaf-analyticsinfo/v1/analytics"
)

const usage = `nwdafctl: an NF service consumer of the NWDAF (plan step S14)

Usage: nwdafctl [global flags] <command> [flags] [arguments]

Commands:
  subscribe   -f FILE                    POST an NnwdafEventsSubscription (JSON; - for stdin)
  update      -f FILE <id|resource URI>  PUT an NnwdafEventsSubscription
  unsubscribe <id|resource URI>          DELETE a subscription
  analytics   -event-id EVENT [-q name=value]...
                                         GET /analytics (TS 29.520 §5.2.2.2 query parameters;
                                         JSON-encoded values are passed as given)
  listen      [-addr host:port] [-n N]   receive notifications and print them (answer 204)
  discover    [-requester-nf-type T] [-service NAME]
                                         NRF discovery of NWDAF instances (needs -nrf)

Global flags:
`

type globals struct {
	nwdaf, nrf string
	timeout    time.Duration
	h2c        bool
	caFile     string
}

// Main runs nwdafctl with args (without the program name) and returns the exit status.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var g globals
	fs := flag.NewFlagSet("nwdafctl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&g.nwdaf, "nwdaf", "http://127.0.0.1:29520", "the NWDAF's API root ({scheme}://{host}:{port})")
	fs.StringVar(&g.nrf, "nrf", "", "the NRF's API root, for discover")
	fs.DurationVar(&g.timeout, "timeout", 10*time.Second, "time limit of each request")
	fs.BoolVar(&g.h2c, "h2c", true, "HTTP/2 with prior knowledge for http:// peers (else HTTP/1.1)")
	fs.StringVar(&g.caFile, "cacert", "", "extra trusted CA certificates (PEM) for https:// peers")
	fs.Usage = func() {
		fmt.Fprint(stderr, usage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return ExitUsage
	}
	cmd, rest := fs.Arg(0), fs.Args()[1:]
	c, err := client.New(client.Options{Timeout: g.timeout, H2C: g.h2c, CAFile: g.caFile})
	if err != nil {
		fmt.Fprintf(stderr, "nwdafctl: %v\n", err)
		return ExitUsage
	}
	r := &runner{g: g, c: c, out: stdout, err: stderr}
	switch cmd {
	case "subscribe":
		return r.subscribe(ctx, rest)
	case "update":
		return r.update(ctx, rest)
	case "unsubscribe":
		return r.unsubscribe(ctx, rest)
	case "analytics":
		return r.analytics(ctx, rest)
	case "listen":
		return r.listen(ctx, rest)
	case "discover":
		return r.discover(ctx, rest)
	}
	fmt.Fprintf(stderr, "nwdafctl: unknown command %q\n", cmd)
	fs.Usage()
	return ExitUsage
}

type runner struct {
	g   globals
	c   *client.Client
	out io.Writer
	err io.Writer
}

func (r *runner) usageError(format string, args ...any) int {
	fmt.Fprintf(r.err, "nwdafctl: "+format+"\n", args...)
	return ExitUsage
}

// apiRoot checks a root URI given on the command line.
func apiRoot(name, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("-%s %q is not an http or https URI", name, raw)
	}
	return strings.TrimRight(raw, "/"), nil
}

// subscriptionURI is the resource URI for an ID or a URI given as is.
func (r *runner) subscriptionURI(arg string) (string, error) {
	if strings.Contains(arg, "://") {
		u, err := url.Parse(arg)
		if err != nil || u.Host == "" {
			return "", fmt.Errorf("%q is not a resource URI", arg)
		}
		return arg, nil
	}
	root, err := apiRoot("nwdaf", r.g.nwdaf)
	if err != nil {
		return "", err
	}
	if arg == "" {
		return "", errors.New("empty subscription ID")
	}
	return root + eventsSubscription + "/" + url.PathEscape(arg), nil
}

// readBody reads an NnwdafEventsSubscription from file ("-": stdin). It must be a JSON object
// that decodes as the TS 29.520 type; the NWDAF checks the rest and answers ProblemDetails.
func readBody(file string, stdin io.Reader) (json.RawMessage, error) {
	if file == "" {
		return nil, errors.New("-f is required")
	}
	var (
		b   []byte
		err error
	)
	if file == "-" {
		b, err = io.ReadAll(stdin)
	} else {
		b, err = os.ReadFile(file)
	}
	if err != nil {
		return nil, err
	}
	var sub gen.NnwdafEventsSubscription
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(&sub); err != nil {
		return nil, fmt.Errorf("%s: not an NnwdafEventsSubscription: %w", file, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%s: more than one JSON value", file)
	}
	return json.RawMessage(bytes.TrimSpace(b)), nil
}

func (r *runner) subscribe(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("subscribe", flag.ContinueOnError)
	fs.SetOutput(r.err)
	file := fs.String("f", "", "NnwdafEventsSubscription JSON file (- for stdin)")
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 0 {
		return r.usageError("subscribe takes no argument, got %q", fs.Args())
	}
	root, err := apiRoot("nwdaf", r.g.nwdaf)
	if err != nil {
		return r.usageError("%v", err)
	}
	body, err := readBody(*file, os.Stdin)
	if err != nil {
		return r.usageError("%v", err)
	}
	return r.send(ctx, client.Request{
		Peer: peerNWDAF, Operation: "CreateNWDAFEventsSubscription", Method: http.MethodPost,
		URL: root + eventsSubscription, Body: body,
	})
}

func (r *runner) update(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("update", flag.ContinueOnError)
	fs.SetOutput(r.err)
	file := fs.String("f", "", "NnwdafEventsSubscription JSON file (- for stdin)")
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 1 {
		return r.usageError("update takes one subscription ID or resource URI")
	}
	uri, err := r.subscriptionURI(fs.Arg(0))
	if err != nil {
		return r.usageError("%v", err)
	}
	body, err := readBody(*file, os.Stdin)
	if err != nil {
		return r.usageError("%v", err)
	}
	return r.send(ctx, client.Request{
		Peer: peerNWDAF, Operation: "UpdateNWDAFEventsSubscription", Method: http.MethodPut, URL: uri, Body: body,
	})
}

func (r *runner) unsubscribe(ctx context.Context, args []string) int {
	if len(args) != 1 {
		return r.usageError("unsubscribe takes one subscription ID or resource URI")
	}
	uri, err := r.subscriptionURI(args[0])
	if err != nil {
		return r.usageError("%v", err)
	}
	return r.send(ctx, client.Request{
		Peer: peerNWDAF, Operation: "DeleteNWDAFEventsSubscription", Method: http.MethodDelete, URL: uri,
	})
}

// queryFlag collects -q name=value.
type queryFlag []string

func (q *queryFlag) String() string { return strings.Join(*q, "&") }

func (q *queryFlag) Set(v string) error {
	name, _, ok := strings.Cut(v, "=")
	if !ok || name == "" {
		return fmt.Errorf("%q is not name=value", v)
	}
	*q = append(*q, v)
	return nil
}

func (r *runner) analytics(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("analytics", flag.ContinueOnError)
	fs.SetOutput(r.err)
	event := fs.String("event-id", "", "event-id (TS 29.520 EventId, e.g. UE_MOBILITY)")
	var params queryFlag
	fs.Var(&params, "q", "further query parameter name=value (repeatable)")
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 0 {
		return r.usageError("analytics takes no argument, got %q", fs.Args())
	}
	if *event == "" {
		return r.usageError("-event-id is required")
	}
	root, err := apiRoot("nwdaf", r.g.nwdaf)
	if err != nil {
		return r.usageError("%v", err)
	}
	q := url.Values{}
	q.Set("event-id", *event)
	for _, p := range params {
		name, value, _ := strings.Cut(p, "=")
		q.Add(name, value)
	}
	return r.send(ctx, client.Request{
		Peer: peerNWDAF, Operation: "GetNWDAFAnalytics", Method: http.MethodGet, URL: root + analyticsInfo + "?" + q.Encode(),
	})
}

// send performs one request and prints the answer.
func (r *runner) send(ctx context.Context, req client.Request) int {
	resp, err := r.c.Do(ctx, req)
	if err != nil {
		fmt.Fprintf(r.err, "nwdafctl: %s %s: no answer: %v\n", req.Method, req.URL, err)
		return ExitTransport
	}
	r.print(resp)
	if resp.Outcome() != interop.Success {
		return ExitResponse
	}
	return ExitOK
}

func (r *runner) print(resp *client.Response) {
	fmt.Fprintf(r.out, "HTTP %d %s\n", resp.Status, http.StatusText(resp.Status))
	if loc := resp.Header.Get("Location"); loc != "" {
		fmt.Fprintf(r.out, "Location: %s\n", loc)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" && len(resp.Body) > 0 {
		fmt.Fprintf(r.out, "Content-Type: %s\n", ct)
	}
	if len(bytes.TrimSpace(resp.Body)) > 0 {
		fmt.Fprintln(r.out, indent(resp.Body))
	}
}

func indent(b []byte) string {
	var buf bytes.Buffer
	if err := json.Indent(&buf, bytes.TrimSpace(b), "", "  "); err != nil {
		return string(b)
	}
	return buf.String()
}

// listen serves the callback of NnwdafEventsSubscriptionNotify on addr, for any path (the
// notificationURI the consumer chose), until ctx ends or n notifications have arrived.
func (r *runner) listen(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("listen", flag.ContinueOnError)
	fs.SetOutput(r.err)
	addr := fs.String("addr", "127.0.0.1:0", "listen address (host:port)")
	n := fs.Int("n", 0, "stop after N notifications (0: until interrupted)")
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 0 || *n < 0 {
		return r.usageError("listen takes no argument and -n must not be negative")
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *addr)
	if err != nil {
		fmt.Fprintf(r.err, "nwdafctl: listen %s: %v\n", *addr, err)
		return ExitTransport
	}
	fmt.Fprintf(r.out, "listening on http://%s (HTTP/1.1 and h2c)\n", ln.Addr())
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Notifications can arrive concurrently (h2c streams, several connections): each is counted
	// and printed whole.
	var (
		count   atomic.Int64
		printMu sync.Mutex
	)
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeProblem(w, problem.New(http.StatusMethodNotAllowed, "", "only POST is served"))
			return
		}
		body, err := io.ReadAll(io.LimitReader(req.Body, 4<<20))
		if err != nil {
			writeProblem(w, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, err.Error()))
			return
		}
		var notifs []gen.NnwdafEventsSubscriptionNotification
		if err := json.Unmarshal(body, &notifs); err != nil || len(notifs) == 0 {
			// TS29520_Nnwdaf_EventsSubscription.yaml: an array with minItems 1.
			printMu.Lock()
			fmt.Fprintf(r.err, "nwdafctl: notification to %s rejected: not a non-empty array of NnwdafEventsSubscriptionNotification\n", req.URL.Path)
			printMu.Unlock()
			writeProblem(w, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat,
				"the body is not a non-empty array of NnwdafEventsSubscriptionNotification"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
		printMu.Lock()
		fmt.Fprintf(r.out, "notification %s %s\n%s\n", req.Method, req.URL.Path, indent(body))
		printMu.Unlock()
		if *n > 0 && count.Add(1) == int64(*n) {
			cancel()
		}
	})}
	srv.Protocols = new(http.Protocols)
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	<-ctx.Done()
	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	if err := srv.Shutdown(sctx); err != nil {
		fmt.Fprintf(r.err, "nwdafctl: stopping the listener: %v\n", err)
	}
	if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(r.err, "nwdafctl: listener: %v\n", err)
		return ExitTransport
	}
	return ExitOK
}

func writeProblem(w http.ResponseWriter, pd *gen.ProblemDetails) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(*pd.Status)
	_ = json.NewEncoder(w).Encode(pd) //nolint:errcheck // the consumer may have gone; nothing to do
}

// discover lists the NWDAF instances the NRF returns.
func (r *runner) discover(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("discover", flag.ContinueOnError)
	fs.SetOutput(r.err)
	requester := fs.String("requester-nf-type", "AMF", "requester-nf-type of the query")
	service := fs.String("service", "", "service-names filter (e.g. nnwdaf-eventssubscription)")
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 0 {
		return r.usageError("discover takes no argument, got %q", fs.Args())
	}
	if r.g.nrf == "" {
		return r.usageError("discover needs -nrf")
	}
	root, err := apiRoot("nrf", r.g.nrf)
	if err != nil {
		return r.usageError("%v", err)
	}
	res, err := consumer.NewNRF(root, r.c).DiscoverAs(ctx, gen.NFTypeNWDAF, gen.NFType(*requester), gen.ServiceName(*service), "")
	var se *client.StatusError
	switch {
	case errors.As(err, &se):
		fmt.Fprintf(r.out, "HTTP %d %s\n", se.Status, http.StatusText(se.Status))
		if se.Problem != nil {
			if b, merr := json.Marshal(se.Problem); merr == nil {
				fmt.Fprintln(r.out, indent(b))
			}
		}
		return ExitResponse
	case err != nil:
		fmt.Fprintf(r.err, "nwdafctl: NRF discovery: %v\n", err)
		return ExitTransport
	}
	fmt.Fprintf(r.out, "%d NWDAF instance(s)\n", len(res.Profiles))
	for _, p := range res.Profiles {
		fmt.Fprintf(r.out, "%s %s\n", p.NfInstanceId, p.NfStatus)
		for _, name := range []gen.ServiceName{gen.ServiceNameNnwdafEventssubscription, gen.ServiceNameNnwdafAnalyticsinfo} {
			if root, err := consumer.ServiceAPIRoot(p, name); err == nil {
				fmt.Fprintf(r.out, "  %s %s\n", name, root)
			}
		}
		if p.NwdafInfo != nil && p.NwdafInfo.EventIds != nil {
			fmt.Fprintf(r.out, "  nwdafInfo.eventIds %v\n", *p.NwdafInfo.EventIds)
		}
	}
	return ExitOK
}
