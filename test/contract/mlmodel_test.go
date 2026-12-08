// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/forecast"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/client"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store/memory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/mlmodel"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"go.yaml.in/yaml/v4"
)

const (
	mlProvFile   = "TS29520_Nnwdaf_MLModelProvision.yaml"
	mlEventNotif = "MLEventNotif"
)

// fakeMTLF serves Nnwdaf_MLModelProvision with one model per artefact and records the requests.
type fakeMTLF struct {
	srv       *httptest.Server
	mu        sync.Mutex
	artefacts map[string][]byte // sha -> body
	notifs    []mlmodel.MLEventNotif
	posted    [][]byte
	drop      bool   // if set, the POST's connection is closed without an answer
	status    int    // if set, the POST answers with it (no body)
	raw       string // if set, the 201's body
	onPost    func() // if set, run when a POST arrives, before it is answered
}

func newFakeMTLF(t *testing.T) *fakeMTLF {
	f := &fakeMTLF{artefacts: map[string][]byte{}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("fake MTLF: %v", err)
		}
		f.mu.Lock()
		hook := f.onPost
		f.mu.Unlock()
		if hook != nil && r.Method == http.MethodPost {
			hook()
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/nnwdaf-mlmodelprovision/v1/subscriptions":
			f.posted = append(f.posted, body)
			if f.drop {
				conn, _, herr := w.(http.Hijacker).Hijack()
				if herr != nil {
					t.Errorf("fake MTLF: %v", herr)
					return
				}
				if herr = conn.Close(); herr != nil {
					t.Errorf("fake MTLF: %v", herr)
				}
				return
			}
			if f.status != 0 {
				w.WriteHeader(f.status)
				return
			}
			if f.raw != "" {
				w.Header().Set("Location", f.srv.URL+"/nnwdaf-mlmodelprovision/v1/subscriptions/s1")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				if _, err = io.WriteString(w, f.raw); err != nil {
					t.Errorf("fake MTLF: %v", err)
				}
				return
			}
			var req mlmodel.NwdafMLModelProvSubsc
			if err = json.Unmarshal(body, &req); err != nil {
				t.Errorf("fake MTLF: %v", err)
			}
			req.MLEventNotifs = f.notifs
			w.Header().Set("Location", f.srv.URL+"/nnwdaf-mlmodelprovision/v1/subscriptions/s1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			if err = json.NewEncoder(w).Encode(req); err != nil {
				t.Errorf("fake MTLF: %v", err)
			}
		case r.Method == http.MethodGet:
			b, ok := f.artefacts[r.URL.Path[len("/models/"):len(r.URL.Path)-len(".json")]]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err = w.Write(b); err != nil {
				t.Errorf("fake MTLF: %v", err)
			}
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// add serves body as the artefact of (event, NF type, value) and returns its notification;
// served under the given digest (the real one unless tampered).
func (f *fakeMTLF) add(body []byte, nfType, value, digest string) mlmodel.MLEventNotif {
	if digest == "" {
		s := sha256.Sum256(body)
		digest = hex.EncodeToString(s[:])
	}
	f.mu.Lock()
	f.artefacts[digest] = body
	f.mu.Unlock()
	u := f.srv.URL + "/models/" + digest + ".json"
	types := []gen.NFType{gen.NFType(nfType)}
	id := 1
	return mlmodel.MLEventNotif{
		Event: gen.NwdafEventNFLOAD, MLFileAddr: &mlmodel.MLModelAddr{MLModelURL: &u}, ModelUniqueID: &id,
		UseCaseCxt: &value, MLEventFilter: &gen.EventFilter{NfTypes: &types},
	}
}

func goldenArtefact(t *testing.T, key, modelID string) []byte {
	t.Helper()
	b, err := os.ReadFile("../../analytics/forecast/testdata/golden_hw.json")
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		Artefact map[string]any `json:"artefact"`
	}
	if err = json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	g.Artefact["key"], g.Artefact["modelId"] = key, modelID
	out, err := json.Marshal(g.Artefact)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestMLModelProvisioning: the subscription the AnLF sends and the notifications it accepts
// conform to the Rel-18 YAML; a model from the 201 and a notified replacement are installed; an
// artefact whose digest is not the URL's, or whose key is not the one notified, is refused, as
// is a notification for another subscription or naming an artefact not on the MTLF.
func TestMLModelProvisioning(t *testing.T) {
	f := newFakeMTLF(t)
	good := f.add(goldenArtefact(t, "NF_LOAD/AMF/load_mean", "m-amf-1"), "AMF", "load_mean", "")
	f.notifs = []mlmodel.MLEventNotif{good}
	hc, err := client.New(client.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	sd := "010203"
	c := mlmodel.New(mlmodel.Options{
		APIRoot: f.srv.URL, HTTP: hc, NotifURI: "https://nwdaf.example.org:29520/nnwdaf-callback/v1/ml-model-notify/n1",
		CorrID: "n1", NFTypes: []gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF}, Slices: []gen.Snssai{{Sst: 1, Sd: &sd}},
		TAIs: []gen.Tai{{PlmnId: gen.PlmnId{Mcc: "001", Mnc: "01"}, Tac: "000001"}}, Resubscribe: time.Hour,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for c.Model("NF_LOAD/AMF/load_mean") == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if m := c.Model("NF_LOAD/AMF/load_mean"); m == nil || m.ID() != "m-amf-1" {
		t.Fatalf("model from the 201 not installed: %v", c.Installed())
	}
	f.mu.Lock()
	posted := f.posted[0]
	f.mu.Unlock()
	checkDeclared(t, "NwdafMLModelProvSubsc", posted)
	if !bytes.Contains(posted, []byte(`"mLEvent":"NETWORK_PERFORMANCE","mLEventFilter":{"networkArea":{"tais":`)) {
		t.Errorf("no NETWORK_PERFORMANCE subscription: %s", posted)
	}
	// A replacement, a tampered artefact and a key mismatch, notified together.
	newer := f.add(goldenArtefact(t, "NF_LOAD/AMF/load_mean", "m-amf-2"), "AMF", "load_mean", "")
	tampered := f.add(goldenArtefact(t, "NF_LOAD/SMF/load_mean", "m-smf-1"), "SMF", "load_mean",
		"0000000000000000000000000000000000000000000000000000000000000000")
	wrongKey := f.add(goldenArtefact(t, "NF_LOAD/UPF/load_mean", "m-upf-1"), "SMF", "load_max", "")
	n := mlmodel.NwdafMLModelProvNotif{EventNotifs: []mlmodel.MLEventNotif{newer, tampered, wrongKey}, SubscriptionID: "s1"}
	body, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	checkDeclared(t, "NwdafMLModelProvNotif", body)
	// Not for the current subscription, or naming an artefact elsewhere than the MTLF: refused.
	c.Notify(context.Background(), mlmodel.NwdafMLModelProvNotif{EventNotifs: []mlmodel.MLEventNotif{newer}, SubscriptionID: "other"})
	elsewhere := newer
	foreign := "http://elsewhere.example.org/models/" + path.Base(*newer.MLFileAddr.MLModelURL)
	elsewhere.MLFileAddr = &mlmodel.MLModelAddr{MLModelURL: &foreign}
	c.Notify(context.Background(), mlmodel.NwdafMLModelProvNotif{EventNotifs: []mlmodel.MLEventNotif{elsewhere}, SubscriptionID: "s1"})
	if m := c.Model("NF_LOAD/AMF/load_mean"); m == nil || m.ID() != "m-amf-1" {
		t.Errorf("a refused notification replaced the model: %v", c.Installed())
	}
	c.Notify(context.Background(), n)
	if m := c.Model("NF_LOAD/AMF/load_mean"); m == nil || m.ID() != "m-amf-2" {
		t.Errorf("replacement not installed: %v", c.Installed())
	}
	// A delayed notification of the older model (lower modelUniqueId) does not replace the newer.
	older := f.add(goldenArtefact(t, "NF_LOAD/AMF/load_mean", "m-amf-0"), "AMF", "load_mean", "")
	one := 1
	older.ModelUniqueID = &one
	newerUID := 2
	c.Install(context.Background(), []mlmodel.MLEventNotif{withUID(newer, newerUID)})
	c.Install(context.Background(), []mlmodel.MLEventNotif{older})
	if m := c.Model("NF_LOAD/AMF/load_mean"); m == nil || m.ID() != "m-amf-2" {
		t.Errorf("an older model replaced the newer: %v", c.Installed())
	}
	if c.Model("NF_LOAD/SMF/load_mean") != nil || c.Model("NF_LOAD/SMF/load_max") != nil {
		t.Errorf("a refused model was installed: %v", c.Installed())
	}
}

func withUID(n mlmodel.MLEventNotif, uid int) mlmodel.MLEventNotif {
	n.ModelUniqueID = &uid
	return n
}

// mlSchemas is the schema of each attribute of the MLModelProvision bodies this test checks.
var mlSchemas = map[string]map[string]string{
	"NwdafMLModelProvSubsc": {"mLEventSubscs": "MLEventSubscription", "mLEventNotifs": mlEventNotif},
	"NwdafMLModelProvNotif": {"eventNotifs": mlEventNotif},
	mlEventNotif:            {"mLFileAddr": "MLModelAddr"},
}

// checkDeclared checks body against the MLModelProvision YAML without resolving its references:
// kin-openapi cannot load TS29520_Nnwdaf_MLModelProvision.yaml (it resolves the document-local
// reference #/components/schemas/TsnPortNumber of TS29512 in the wrong document, deep in the
// TS29564 chain). Every attribute must be declared by its schema and every required one
// present; nested MLModel* objects are checked the same way, and mLEventFilter, an AnalyticsInfo
// EventFilter, is validated fully against that file.
func checkDeclared(t *testing.T, schema string, body []byte) {
	t.Helper()
	raw, err := os.ReadFile(spec.Dir() + "/" + mlProvFile)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `yaml:"properties"`
				Required   []string       `yaml:"required"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var check func(name string, v map[string]any, at string)
	check = func(name string, v map[string]any, at string) {
		s, ok := doc.Components.Schemas[name]
		if !ok {
			t.Fatalf("schema %s not in %s", name, mlProvFile)
		}
		for k, x := range v {
			if _, ok := s.Properties[k]; !ok {
				t.Errorf("%s/%s: not an attribute of %s", at, k, name)
				continue
			}
			if k == "mLEventFilter" {
				b, err := json.Marshal(x)
				if err != nil {
					t.Fatal(err)
				}
				if err := validate(schemaFor(t, spec.NnwdafAnalysis, "EventFilter"), b); err != nil {
					t.Errorf("%s/%s: %v", at, k, err)
				}
				continue
			}
			sub, ok := mlSchemas[name][k]
			if !ok {
				continue
			}
			switch y := x.(type) {
			case []any:
				for i, e := range y {
					if m, ok := e.(map[string]any); ok {
						check(sub, m, at+"/"+k+"/"+strconv.Itoa(i))
					}
				}
			case map[string]any:
				check(sub, y, at+"/"+k)
			}
		}
		for _, r := range s.Required {
			if _, ok := v[r]; !ok {
				t.Errorf("%s: required %s of %s missing", at, r, name)
			}
		}
	}
	var v map[string]any
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&v); err != nil {
		t.Fatal(err)
	}
	check(schema, v, "")
}

// Names of the reconcile test.
const (
	amfModel1 = "m-amf-1"
	loadMean  = "load_mean"
)

// countRecorder counts the results the client records.
type countRecorder struct {
	mu sync.Mutex
	n  map[string]int
}

func (r *countRecorder) ObserveMLModel(result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n[result]++
}

func (r *countRecorder) withdrawn() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n["withdrawn"]
}

// TestMLModelReconcile: after a successful resubscription, a model the MTLF no longer
// offers (it retired it) is withdrawn and the predictor answers with the baseline; a failed
// resubscription, an undecodable 201, a 201 with a model that names no key, or an offered model
// whose artefact cannot be fetched withdraws nothing; a model notified while the 201 was being
// answered is kept; a model offered again is installed again.
func TestMLModelReconcile(t *testing.T) {
	f := newFakeMTLF(t)
	amf := f.add(goldenArtefact(t, "NF_LOAD/AMF/load_mean", amfModel1), "AMF", "load_mean", "")
	smf := f.add(goldenArtefact(t, "NF_LOAD/SMF/load_mean", "m-smf-1"), "SMF", "load_mean", "")
	set := func(fn func()) {
		f.mu.Lock()
		defer f.mu.Unlock()
		fn()
	}
	set(func() { f.notifs = []mlmodel.MLEventNotif{amf, smf} })
	hc, err := client.New(client.Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	// The golden artefact's state is at 2026-11-04T00:00Z: a day before, inside the history window.
	clk := clock.NewManual(time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC))
	rec := &countRecorder{n: map[string]int{}}
	c := mlmodel.New(mlmodel.Options{
		APIRoot: f.srv.URL, HTTP: hc, NotifURI: "http://nwdaf.example.org/notify", NFTypes: []gen.NFType{gen.NFTypeAMF, gen.NFTypeSMF},
		Resubscribe: time.Hour, Clock: clk, Recorder: rec,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	// resubscribe fires the pending timer and waits until Run waits again (the subscription is
	// done); it returns the next delay: Resubscribe after a success, 1m after a failure.
	resubscribe := func() time.Duration {
		t.Helper()
		d, ok := clk.WaitForTimer(5 * time.Second)
		if !ok {
			t.Fatal("Run is not waiting")
		}
		clk.Advance(d)
		next, ok := clk.WaitForTimer(5 * time.Second)
		if !ok {
			t.Fatal("Run did not come back")
		}
		return next
	}
	installed := func(want ...string) {
		t.Helper()
		got := c.Installed()
		if len(got) != len(want) {
			t.Fatalf("installed %v, want %v", got, want)
		}
		for _, id := range want {
			found := false
			for _, g := range got {
				found = found || g == id
			}
			if !found {
				t.Fatalf("installed %v, want %v", got, want)
			}
		}
	}
	if _, ok := clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("no first subscription")
	}
	installed(amfModel1, "m-smf-1")

	// The connection to the MTLF breaks, the MTLF answers 503, or it sends a 201 that does not
	// decode: nothing withdrawn.
	set(func() { f.notifs = nil; f.drop = true })
	if next := resubscribe(); next != time.Minute {
		t.Errorf("after a broken connection the next try is in %s", next)
	}
	installed(amfModel1, "m-smf-1")
	set(func() { f.drop = false; f.status = http.StatusServiceUnavailable })
	if next := resubscribe(); next != time.Minute {
		t.Errorf("after a 503 the next try is in %s", next)
	}
	set(func() { f.status = 0; f.raw = `{"mLEventNotifs": [` })
	if next := resubscribe(); next != time.Minute {
		t.Errorf("after an undecodable 201 the next try is in %s", next)
	}
	installed(amfModel1, "m-smf-1")
	// Incomplete: one model of the 201 names no key (no useCaseCxt). Nothing withdrawn.
	nokey := smf
	nokey.UseCaseCxt = nil
	set(func() { f.raw = ""; f.notifs = []mlmodel.MLEventNotif{amf, nokey} })
	resubscribe()
	installed(amfModel1, "m-smf-1")
	// The SMF model is offered but its artefact cannot be fetched (404): it stays installed.
	gone := smf
	missing := f.srv.URL + "/models/" + strings.Repeat("ab", 32) + ".json"
	gone.MLFileAddr = &mlmodel.MLModelAddr{MLModelURL: &missing}
	set(func() { f.notifs = []mlmodel.MLEventNotif{amf, gone} })
	resubscribe()
	installed(amfModel1, "m-smf-1")
	if rec.withdrawn() != 0 {
		t.Fatalf("withdrawn %d, want 0", rec.withdrawn())
	}

	// The MTLF retired the SMF model: the next 201 offers only the AMF one.
	set(func() { f.notifs = []mlmodel.MLEventNotif{amf} })
	resubscribe()
	installed(amfModel1)
	if c.Model("NF_LOAD/SMF/load_mean") != nil || rec.withdrawn() != 1 {
		t.Errorf("SMF model not withdrawn: %v, withdrawn %d", c.Installed(), rec.withdrawn())
	}
	// The predictor uses the baseline for the withdrawn key and the model for the other.
	now := clk.Now()
	mem := memory.New(memory.Options{Clock: clk})
	var pts []store.HistoryPoint
	for i := 1; i <= 3*1440; i++ {
		at := now.Add(-time.Duration(i) * time.Minute)
		for _, nf := range []string{"AMF", "SMF"} {
			pts = append(pts, store.HistoryPoint{
				Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: nf, store.SubjectNFInstanceID: "913a2f38-d92d-428b-8af2-15cba6eb8d7e"},
				Start: at, Interval: time.Minute, Values: map[string]float64{loadMean: 20},
			})
		}
	}
	if err := mem.History().Put(context.Background(), pts); err != nil {
		t.Fatal(err)
	}
	p := forecast.New(forecast.Options{History: mem.History(), Clock: clk, Models: c})
	predict := func(nf string) string {
		t.Helper()
		out, err := p.Predict(context.Background(), forecast.Request{
			Key: "NF_LOAD/" + nf + "/load_mean", Series: store.SeriesNFLoad, Subject: map[string]string{store.SubjectNFType: nf},
			Value: loadMean, Window: analytics.Window{Start: clk.Now().Add(10 * time.Minute), End: clk.Now().Add(time.Hour)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return out.Model
	}
	if m := predict("SMF"); m != forecast.ModelSeasonalNaive {
		t.Errorf("SMF predicted with %s", m)
	}
	if m := predict("AMF"); m != amfModel1 { // the model still offered keeps working
		t.Errorf("AMF predicted with %s", m)
	}

	// A model notified while the 201 is answered (after the request was sent) is kept, although
	// that 201 does not list it.
	smf2 := withUID(f.add(goldenArtefact(t, "NF_LOAD/SMF/load_mean", "m-smf-2"), "SMF", "load_mean", ""), 5)
	set(func() {
		f.onPost = func() { c.Install(context.Background(), []mlmodel.MLEventNotif{smf2}) }
	})
	resubscribe()
	installed(amfModel1, "m-smf-2")
	set(func() { f.onPost = nil })

	// No models remain: every key uses the baseline.
	set(func() { f.notifs = nil })
	resubscribe()
	installed()
	if a, s := predict("AMF"), predict("SMF"); a != forecast.ModelSeasonalNaive || s != forecast.ModelSeasonalNaive {
		t.Errorf("no models: AMF %s, SMF %s", a, s)
	}
	// Recovery: the MTLF promotes a model again; the next 201 installs it.
	set(func() { f.notifs = []mlmodel.MLEventNotif{withUID(smf2, 6)} })
	resubscribe()
	installed("m-smf-2")
	if rec.withdrawn() != 3 {
		t.Errorf("withdrawn %d, want 3", rec.withdrawn())
	}
}
