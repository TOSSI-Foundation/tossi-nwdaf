// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

//go:build integration && realnrf

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
)

// patchNF sends an NFUpdate (heart-beat) the way the TossiCore NFs do: a JSON Patch body.
func (n *realNRF) patchNF(t *testing.T, id string, ops []map[string]any) (int, string) {
	t.Helper()
	b, err := json.Marshal(ops)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := contextWithTimeout(15 * time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, n.url+"/nnrf-nfm/v1/nf-instances/"+id, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json-patch+json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

// discoveredProfile returns the profile of id as NFDiscover returns it, or nil.
func (n *realNRF) discoveredProfile(t *testing.T, nfType, id string) map[string]any {
	t.Helper()
	status, body := n.do(t, http.MethodGet, "/nnrf-disc/v1/nf-instances?target-nf-type="+nfType+"&requester-nf-type=NWDAF", nil)
	if status != http.StatusOK {
		t.Fatalf("NFDiscover %s: %d %s", nfType, status, body)
	}
	var res struct {
		NfInstances []map[string]any `json:"nfInstances"`
	}
	if err := json.Unmarshal([]byte(body), &res); err != nil {
		t.Fatal(err)
	}
	for _, p := range res.NfInstances {
		if p["nfInstanceId"] == id {
			return p
		}
	}
	return nil
}

const (
	nfRegistered = "REGISTERED"
	keyPath      = "path"
	keyValue     = "value"
)

func heartbeat(load any, ts string) []map[string]any {
	ops := []map[string]any{{"op": "replace", keyPath: "/nfStatus", keyValue: nfRegistered}}
	if load != nil {
		ops = append(ops, map[string]any{"op": "add", keyPath: "/load", keyValue: load})
	}
	if ts != "" {
		ops = append(ops, map[string]any{"op": "add", keyPath: "/loadTimeStamp", keyValue: ts})
	}
	return ops
}

// TestRealNRFHeartbeatLoad (TS 29.510 V19.8.0 §5.2.2.3.2): the TossiCore NRF stores the load
// an NF adds to its heart-beat and returns it in NFDiscover:
//   - "add /load" and "add /loadTimeStamp" are accepted (200) and returned by discovery;
//   - a plain heart-beat keeps the latest load;
//   - load without loadTimeStamp keeps the old timestamp: the NRF does not set one, which
//     TS 29.510 says it should, so an NF must always send both.
func TestRealNRFHeartbeatLoad(t *testing.T) {
	n := useRealNRF(t)
	id := uuid.NewString()
	n.register(t, producer(id, "AMF", "namf-evts", "amf-load-test", 29518))
	defer n.deregister(t, id)

	if p := n.discoveredProfile(t, "AMF", id); p == nil || p["load"] != nil {
		t.Fatalf("registered profile %v: want it discoverable without load", p)
	}
	for _, step := range []struct {
		name     string
		ops      []map[string]any
		load     float64
		loadTime string
	}{
		{"load 37 with time", heartbeat(37, "2026-10-24T09:00:00Z"), 37, "2026-10-24T09:00:00Z"},
		{"load 52 again (add on an existing member)", heartbeat(52, "2026-10-24T09:00:10Z"), 52, "2026-10-24T09:00:10Z"},
		{"plain heart-beat keeps the load", heartbeat(nil, ""), 52, "2026-10-24T09:00:10Z"},
		{"load 0", heartbeat(0, "2026-10-24T09:00:20Z"), 0, "2026-10-24T09:00:20Z"},
		{"load 100", heartbeat(100, "2026-10-24T09:00:25Z"), 100, "2026-10-24T09:00:25Z"},
		{"load without time keeps the old time", heartbeat(41, ""), 41, "2026-10-24T09:00:25Z"},
	} {
		status, body := n.patchNF(t, id, step.ops)
		if status != http.StatusOK && status != http.StatusNoContent {
			t.Fatalf("%s: PATCH %d %.300s", step.name, status, body)
		}
		p := n.discoveredProfile(t, "AMF", id)
		if p == nil {
			t.Fatalf("%s: profile no longer discoverable", step.name)
		}
		if p["nfStatus"] != nfRegistered || p["load"] != step.load || p["loadTimeStamp"] != step.loadTime {
			t.Errorf("%s: discovery nfStatus=%v load=%v loadTimeStamp=%v, want REGISTERED %v %s",
				step.name, p["nfStatus"], p["load"], p["loadTimeStamp"], step.load, step.loadTime)
		}
	}
}

// TestRealNRFOutOfRangeLoadBreaksTheProfile records an NRF defect that constrains the load an
// NF reports: the NRF accepts a heart-beat with load 150 (200) and stores it, after which the
// profile is no longer discoverable, every later NFUpdate fails with 500, and NFDeregister
// fails with 500 ("load 150 out of range [0, 100]"). An NF must therefore never send a load
// outside 0..100. The instance is left in this throw-away NRF database.
func TestRealNRFOutOfRangeLoadBreaksTheProfile(t *testing.T) {
	n := useRealNRF(t)
	id := uuid.NewString()
	n.register(t, producer(id, "AMF", "namf-evts", "amf-badload-test", 29518))

	if status, body := n.patchNF(t, id, heartbeat(150, "2026-10-24T09:01:00Z")); status != http.StatusOK {
		t.Fatalf("PATCH load 150: %d %.300s (the defect may be fixed: re-assess the load clamp)", status, body)
	}
	if p := n.discoveredProfile(t, "AMF", id); p != nil {
		t.Errorf("profile with load 150 still discoverable: %v", p)
	}
	if status, _ := n.patchNF(t, id, heartbeat(10, "2026-10-24T09:01:10Z")); status != http.StatusInternalServerError {
		t.Errorf("a valid heart-beat after load 150: %d, want the observed 500", status)
	}
	if status, body := n.do(t, http.MethodDelete, "/nnrf-nfm/v1/nf-instances/"+id, nil); status != http.StatusInternalServerError {
		t.Errorf("NFDeregister after load 150: %d %.200s, want the observed 500", status, body)
	}
}
