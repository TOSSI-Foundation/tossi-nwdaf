// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package fakenrf is an in-process fake of the NRF's Nnrf_NFManagement NF-instance
// operations (PUT, PATCH, DELETE, GET /nnrf-nfm/v1/nf-instances/{id}), NF discovery and
// status subscriptions (status.go), for tests only.
//
// It is NOT the TossiCore NRF. In TossiCore mode it reproduces these TossiCore NRF behaviours, as
// read from the tossi-nrf source (v3.1.2) (the NRF the TossiCore chart deploys,
// 5gc-nrf:rel-3.1.2):
//
//   - NF profiles in responses use Go field names and carry explicit nulls;
//   - nwdafInfo is dropped at NFRegister (a later PATCH can add it);
//   - NFRegister answers 201 with Location also when it replaces an existing profile
//     (producer/nf_management.go:68-87, :615-645);
//   - PATCH always answers 200 with the full profile, and 500 SYSTEM_FAILURE for an
//     unknown NF instance (:481-503, handler :98-119);
//   - DELETE answers 204 also for an unknown NF instance (:315-371);
//   - DELETE waits 1 s before deleting (:327); the fake waits only when
//     Options.DeregisterDelay is set (TossiCoreDeregisterDelay is the real value);
//   - PATCH requires Content-Type application/json-patch+json, PUT application/json.
//
// In 3GPP mode it answers like a conformant NRF (camelCase, 200 for a replacing PUT, 404
// for an unknown NF instance, 204 for PATCH when configured). Passing tests against this
// fake are not evidence of interoperability with a running TossiCore NRF.
package fakenrf

import (
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
)

// TossiCoreDeregisterDelay is how long the TossiCore NRF (v3.1.2) waits in NFDeregister
// before deleting the profile (producer/nf_management.go:327).
const TossiCoreDeregisterDelay = time.Second

// Mode selects the NRF behaviour to emulate.
type Mode int

const (
	ThreeGPP Mode = iota // conformant responses
	TossiCore               // the TossiCore NRF deviations listed in the package comment
)

// Request is one request the fake received.
type Request struct {
	Method, Path, ContentType, Proto string
	Body                             []byte
}

// NRF is a running fake NRF.
type NRF struct {
	srv  *httptest.Server
	mode Mode

	mu             sync.Mutex
	profiles       map[string]map[string]any
	requests       []Request
	heartBeatTimer int
	patchNoContent bool
	failNext       []int // statuses to answer with, one per request, before normal handling
	down           bool
	dropped        int // requests dropped while down
	rejectNwdafOps bool
	deleteDelay    time.Duration
	statusSubs     map[string]statusSubscription // status.go
}

// Options configures a fake NRF.
type Options struct {
	Mode           Mode
	HeartBeatTimer int  // seconds returned in profiles (default 60)
	PatchNoContent bool // 3GPP mode only: answer PATCH with 204 instead of 200 + profile
	TLS            bool // serve HTTPS (h2 + HTTP/1.1) with a test certificate
	// DeregisterDelay: TossiCore mode only, the time DELETE waits before deleting
	// (TossiCoreDeregisterDelay reproduces the TossiCore NRF). Zero answers at once.
	DeregisterDelay time.Duration
}

// New starts a fake NRF on a loopback port and stops it at the end of the test. Without
// TLS it accepts HTTP/1.1 and h2c, like the TossiCore NRF (util/http2_util).
func New(t *testing.T, opts Options) *NRF {
	t.Helper()
	f := &NRF{
		mode: opts.Mode, profiles: map[string]map[string]any{}, heartBeatTimer: opts.HeartBeatTimer,
		patchNoContent: opts.PatchNoContent, deleteDelay: opts.DeregisterDelay,
	}
	if f.heartBeatTimer == 0 {
		f.heartBeatTimer = 60
	}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /nnrf-nfm/v1/nf-instances/{id}", f.handle(f.put))
	mux.HandleFunc("PATCH /nnrf-nfm/v1/nf-instances/{id}", f.handle(f.patch))
	mux.HandleFunc("DELETE /nnrf-nfm/v1/nf-instances/{id}", f.handle(f.del))
	mux.HandleFunc("GET /nnrf-nfm/v1/nf-instances/{id}", f.handle(f.get))
	f.statusRoutes(mux)

	f.srv = httptest.NewUnstartedServer(mux)
	if opts.TLS {
		f.srv.EnableHTTP2 = true
		f.srv.StartTLS()
	} else {
		p := new(http.Protocols)
		p.SetHTTP1(true)
		p.SetUnencryptedHTTP2(true)
		f.srv.Config.Protocols = p
		f.srv.Start()
	}
	t.Cleanup(f.srv.Close)
	return f
}

// URL is the NRF's apiRoot, e.g. http://127.0.0.1:41234.
func (f *NRF) URL() string { return f.srv.URL }

// CAFile writes the fake's TLS certificate to a PEM file that clients can trust, as the
// TossiCore chart CA is trusted by the NFs. TLS mode only.
func (f *NRF) CAFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "nrf-ca.crt")
	cert := f.srv.Certificate()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TLSConfig returns a client TLS config trusting the fake (TLS mode only).
func (f *NRF) TLSConfig() *tls.Config {
	return f.srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
}

// SetDown makes the fake drop every connection without answering (or serve again).
func (f *NRF) SetDown(down bool) {
	f.mu.Lock()
	f.down = down
	f.mu.Unlock()
}

// Dropped returns how many requests were dropped while the fake was down.
func (f *NRF) Dropped() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dropped
}

// FailNext makes the next len(statuses) requests fail with those HTTP statuses.
func (f *NRF) FailNext(statuses ...int) {
	f.mu.Lock()
	f.failNext = append(f.failNext, statuses...)
	f.mu.Unlock()
}

// RejectNwdafInfo makes PATCH requests touching /nwdafInfo fail with 400.
func (f *NRF) RejectNwdafInfo(reject bool) {
	f.mu.Lock()
	f.rejectNwdafOps = reject
	f.mu.Unlock()
}

// Forget drops a stored profile, as an NRF restart or a profile expiry would.
func (f *NRF) Forget(id string) {
	f.mu.Lock()
	delete(f.profiles, id)
	f.mu.Unlock()
}

// Profile returns the stored profile (camelCase attribute names) or nil.
func (f *NRF) Profile(id string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return clone(f.profiles[id])
}

// Requests returns the requests received so far.
func (f *NRF) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.requests...)
}

// Count returns how many requests with this method were received.
func (f *NRF) Count(method string) int {
	n := 0
	for _, r := range f.Requests() {
		if r.Method == method {
			n++
		}
	}
	return n
}

type handler func(w http.ResponseWriter, r *http.Request, id string, body []byte)

func (f *NRF) handle(h handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			problem(w, http.StatusBadRequest, "INVALID_MSG_FORMAT")
			return
		}
		f.mu.Lock()
		down := f.down
		var fail int
		if !down && len(f.failNext) > 0 {
			fail, f.failNext = f.failNext[0], f.failNext[1:]
		}
		if down {
			f.dropped++
		} else {
			f.requests = append(f.requests, Request{r.Method, r.URL.Path, r.Header.Get("Content-Type"), r.Proto, body})
		}
		f.mu.Unlock()

		if down {
			panic(http.ErrAbortHandler) // close the connection without a response
		}
		if fail != 0 {
			problem(w, fail, "INJECTED_FAILURE")
			return
		}
		h(w, r, r.PathValue("id"), body)
	}
}

func mediaType(r *http.Request) string {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return ""
	}
	return mt
}

func (f *NRF) put(w http.ResponseWriter, r *http.Request, id string, body []byte) {
	if ct := mediaType(r); ct != "" && ct != "application/json" {
		problem(w, http.StatusUnsupportedMediaType, "")
		return
	}
	var p map[string]any
	if err := json.Unmarshal(body, &p); err != nil || p["nfInstanceId"] != id {
		problem(w, http.StatusBadRequest, "MANDATORY_IE_INCORRECT")
		return
	}
	if f.mode == TossiCore {
		delete(p, "nwdafInfo") // nrf/context/management_data.go:377-396
	}
	f.mu.Lock()
	p["heartBeatTimer"] = f.heartBeatTimer
	_, existed := f.profiles[id]
	f.profiles[id] = p
	out := clone(p)
	f.mu.Unlock()

	if existed && f.mode == ThreeGPP {
		f.writeProfile(w, http.StatusOK, out) // TS 29.510: 200 when an existing profile is replaced
		return
	}
	// TossiCore: 201 with Location for a new and for a replaced profile.
	w.Header().Set("Location", "http://"+r.Host+"/nnrf-nfm/v1/nf-instances/"+id)
	f.writeProfile(w, http.StatusCreated, out)
}

func (f *NRF) patch(w http.ResponseWriter, r *http.Request, id string, body []byte) {
	if mediaType(r) != "application/json-patch+json" {
		problem(w, http.StatusUnsupportedMediaType, "") // nrf/management/routers.go:63
		return
	}
	var ops []struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}
	if err := json.Unmarshal(body, &ops); err != nil || len(ops) == 0 {
		problem(w, http.StatusBadRequest, "INVALID_MSG_FORMAT")
		return
	}
	f.mu.Lock()
	p, ok := f.profiles[id]
	reject := f.rejectNwdafOps
	f.mu.Unlock()
	if !ok {
		if f.mode == TossiCore {
			problem(w, http.StatusInternalServerError, "SYSTEM_FAILURE") // "Update procedure failed"
			return
		}
		problem(w, http.StatusNotFound, "RESOURCE_CONTEXT_NOT_FOUND")
		return
	}
	for _, op := range ops {
		key := strings.TrimPrefix(op.Path, "/")
		if strings.Contains(key, "/") || (op.Op != "add" && op.Op != "replace" && op.Op != "remove") {
			problem(w, http.StatusBadRequest, "INVALID_MSG_FORMAT")
			return
		}
		if key == "nwdafInfo" && reject {
			problem(w, http.StatusBadRequest, "MANDATORY_IE_INCORRECT")
			return
		}
	}
	f.mu.Lock()
	for _, op := range ops {
		key := strings.TrimPrefix(op.Path, "/")
		if op.Op == "remove" {
			delete(p, key)
		} else {
			p[key] = op.Value
		}
	}
	out := clone(p)
	f.mu.Unlock()

	if f.mode == ThreeGPP && f.patchNoContent {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	f.writeProfile(w, http.StatusOK, out) // TossiCore: always 200 with the profile
}

func (f *NRF) del(w http.ResponseWriter, _ *http.Request, id string, _ []byte) {
	if f.mode == TossiCore && f.deleteDelay > 0 {
		time.Sleep(f.deleteDelay)
	}
	f.mu.Lock()
	_, ok := f.profiles[id]
	delete(f.profiles, id)
	f.mu.Unlock()
	if !ok && f.mode == ThreeGPP {
		problem(w, http.StatusNotFound, "RESOURCE_CONTEXT_NOT_FOUND")
		return
	}
	w.WriteHeader(http.StatusNoContent) // TossiCore: 204 also for an unknown instance
}

func (f *NRF) get(w http.ResponseWriter, _ *http.Request, id string, _ []byte) {
	f.mu.Lock()
	p, ok := f.profiles[id]
	out := clone(p)
	f.mu.Unlock()
	if !ok {
		problem(w, http.StatusNotFound, "RESOURCE_CONTEXT_NOT_FOUND")
		return
	}
	f.writeProfile(w, http.StatusOK, out)
}

// Store adds a profile directly, e.g. for an AMF that a test then looks up.
func (f *NRF) Store(profile map[string]any) {
	f.mu.Lock()
	f.profiles[profile["nfInstanceId"].(string)] = clone(profile)
	f.mu.Unlock()
}

func (f *NRF) writeProfile(w http.ResponseWriter, status int, p map[string]any) {
	var out any = p
	if f.mode == TossiCore {
		out = coreEncoding(p)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(out); err != nil {
		return // the client went away; nothing else to do in a fake
	}
}

// coreEncoding mimics how the TossiCore NRF serialises the untagged models.NFProfile:
// top-level keys become Go field names, and unset attributes appear as null.
func coreEncoding(p map[string]any) map[string]any {
	out := map[string]any{"Locality": nil, "Load": nil, "Priority": nil, "Capacity": nil, "RecoveryTime": nil}
	for k, v := range p {
		out[goFieldName(k)] = v
	}
	return out
}

func goFieldName(k string) string {
	if k == "sNssais" {
		return "SNssais"
	}
	r := []rune(k)
	r[0] = unicode.ToUpper(r[0])
	return string(r)
}

func problem(w http.ResponseWriter, status int, cause string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	pd := map[string]any{"status": status, "title": http.StatusText(status)}
	if cause != "" {
		pd["cause"] = cause
	}
	if err := json.NewEncoder(w).Encode(pd); err != nil {
		return
	}
}

func clone(p map[string]any) map[string]any {
	if p == nil {
		return nil
	}
	// The maps only ever hold decoded JSON, so a round trip cannot fail.
	b, err := json.Marshal(p)
	if err != nil {
		panic(err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		panic(err)
	}
	return out
}
