// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package fakenrf

// NF discovery and status subscriptions. In TossiCore mode these reproduce the
// TossiCore NRF at tag v3.1.2 (tossi-nrf):
//   - discovery requires target-nf-type and requester-nf-type (400 otherwise), filters on
//     service-names, and answers 200 SearchResult{validityPeriod: 100} with camelCase
//     profiles (producer/nf_discovery.go:424-472; models.NFProfileDiscovery has JSON tags);
//   - NFStatusSubscribe refuses a subscrCond of only {"nfType": ...} with 400 "Malformed
//     request syntax": its decoder (the OpenAPI library v2.2.4, SubscrCond.UnmarshalJSON)
//     finds it to match NfTypeCond, NfGroupCond and NfGroupListCond. It answers 201 without
//     Location; the body echoes the request with a subscriptionId that is a UUID with
//     hyphens, and validityTime is stored as sent (management/api_subscriptions_collection.go:50;
//     producer/nf_management.go:192-236);
//   - NFStatusUnsubscribe answers 204, also for an unknown subscription (:164-173);
//   - NFStatusNotify carries only event and nfInstanceUri (completeNfProfile null), for
//     NF_REGISTERED on a new profile, NF_PROFILE_CHANGED on a replacing NFRegister and
//     NF_DEREGISTERED on NFDeregister, to subscriptions whose subscrCond.nfType matches or
//     whose subscrCond.serviceName the profile offers (:352-356, :656-683;
//     context/management_data.go:875-930), over HTTP/1.1;
//   - a profile that expires sends no notification.
// In ThreeGPP mode the NRF answers like TS 29.510: Location on 201, subscription IDs
// without hyphens, 404 for an unknown subscription, nfProfile in notifications.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type statusSubscription struct {
	id, notifyURI, nfType, serviceName string
}

func (f *NRF) statusRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /nnrf-disc/v1/nf-instances", f.handle(f.discover))
	mux.HandleFunc("POST /nnrf-nfm/v1/subscriptions", f.handle(f.subscribe))
	mux.HandleFunc("DELETE /nnrf-nfm/v1/subscriptions/{id}", f.handle(f.unsubscribe))
}

func (f *NRF) discover(w http.ResponseWriter, r *http.Request, _ string, _ []byte) {
	q := r.URL.Query()
	target, requester := q.Get("target-nf-type"), q.Get("requester-nf-type")
	if target == "" || requester == "" {
		problem(w, http.StatusBadRequest, "MANDATORY_IE_MISSING")
		return
	}
	service := q.Get("service-names")
	f.mu.Lock()
	out := []map[string]any{}
	for _, p := range f.profiles {
		if p["nfType"] != target || (service != "" && !offers(p, service)) {
			continue
		}
		out = append(out, clone(p))
	}
	f.mu.Unlock()
	validity := 3600
	if f.mode == TossiCore {
		validity = 100
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{"validityPeriod": validity, "nfInstances": out}); err != nil {
		return
	}
}

// offers reports whether a profile lists service in nfServices or nfServiceList.
func offers(p map[string]any, service string) bool {
	if list, ok := p["nfServices"].([]any); ok {
		for _, s := range list {
			if m, ok := s.(map[string]any); ok && m["serviceName"] == service {
				return true
			}
		}
	}
	if list, ok := p["nfServiceList"].(map[string]any); ok {
		for _, s := range list {
			if m, ok := s.(map[string]any); ok && m["serviceName"] == service {
				return true
			}
		}
	}
	return false
}

func (f *NRF) subscribe(w http.ResponseWriter, _ *http.Request, _ string, body []byte) {
	var sub map[string]any
	if err := json.Unmarshal(body, &sub); err != nil {
		problem(w, http.StatusBadRequest, "INVALID_MSG_FORMAT")
		return
	}
	uri, _ := sub["nfStatusNotificationUri"].(string)
	if uri == "" {
		problem(w, http.StatusBadRequest, "MANDATORY_IE_MISSING")
		return
	}
	nfType, serviceName := "", ""
	if cond, ok := sub["subscrCond"].(map[string]any); ok {
		nfType, _ = cond["nfType"].(string)
		serviceName, _ = cond["serviceName"].(string)
		if f.mode == TossiCore && len(cond) == 1 && nfType != "" {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusBadRequest)
			if err := json.NewEncoder(w).Encode(map[string]any{
				"title": "Malformed request syntax", "status": http.StatusBadRequest,
				"detail": "[Request Body] data matches more than one schema in oneOf(SubscrCond)",
			}); err != nil {
				return
			}
			return
		}
	}
	id := newUUID()
	if f.mode == ThreeGPP {
		id = strings.ReplaceAll(id, "-", "") // TS 29.510 pattern: no hyphens
	}
	sub["subscriptionId"] = id
	f.mu.Lock()
	if f.statusSubs == nil {
		f.statusSubs = map[string]statusSubscription{}
	}
	f.statusSubs[id] = statusSubscription{id: id, notifyURI: uri, nfType: nfType, serviceName: serviceName}
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if f.mode == ThreeGPP {
		w.Header().Set("Location", f.srv.URL+"/nnrf-nfm/v1/subscriptions/"+id)
	}
	w.WriteHeader(http.StatusCreated)
	if err := json.NewEncoder(w).Encode(sub); err != nil {
		return
	}
}

func (f *NRF) unsubscribe(w http.ResponseWriter, _ *http.Request, id string, _ []byte) {
	f.mu.Lock()
	_, ok := f.statusSubs[id]
	delete(f.statusSubs, id)
	f.mu.Unlock()
	if !ok && f.mode == ThreeGPP {
		problem(w, http.StatusNotFound, "SUBSCRIPTION_NOT_FOUND")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// StatusSubscriptions returns each subscription's condition by subscription ID:
// "nfType=..." or "serviceName=...".
func (f *NRF) StatusSubscriptions() map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]string{}
	for id, s := range f.statusSubs {
		if s.serviceName != "" {
			out[id] = "serviceName=" + s.serviceName
		} else {
			out[id] = "nfType=" + s.nfType
		}
	}
	return out
}

// ProducerProfile builds the profile of a producer NF instance offering service at
// http://host:port, as a test registers it.
func ProducerProfile(id, nfType, service, host string, port int) map[string]any {
	return map[string]any{
		"nfInstanceId": id, "nfType": nfType, "nfStatus": "REGISTERED", "ipv4Addresses": []any{host},
		"nfServices": []any{map[string]any{
			"serviceInstanceId": id + "-" + service, "serviceName": service, "scheme": "http",
			"nfServiceStatus": "REGISTERED", "versions": []any{map[string]any{"apiVersionInUri": "v1", "apiFullVersion": "1.0.0"}},
			"ipEndPoints": []any{map[string]any{"ipv4Address": host, "port": port}},
		}},
	}
}

// RegisterProducer stores a profile and notifies the matching subscriptions with
// NF_REGISTERED, or NF_PROFILE_CHANGED if the instance was registered already, as an
// NFRegister of that producer would. It returns the first notification error.
func (f *NRF) RegisterProducer(profile map[string]any) error {
	id := profile["nfInstanceId"].(string)
	f.mu.Lock()
	_, existed := f.profiles[id]
	f.profiles[id] = clone(profile)
	f.mu.Unlock()
	event := "NF_REGISTERED"
	if existed {
		event = "NF_PROFILE_CHANGED"
	}
	return f.notifyStatus(event, profile)
}

// DeregisterProducer removes a profile and notifies NF_DEREGISTERED.
func (f *NRF) DeregisterProducer(id string) error {
	f.mu.Lock()
	p, ok := f.profiles[id]
	delete(f.profiles, id)
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("no profile %s", id)
	}
	return f.notifyStatus("NF_DEREGISTERED", p)
}

// ExpireProducer removes a profile without any notification, as the TossiCore NRF does when
// a profile expires.
func (f *NRF) ExpireProducer(id string) {
	f.mu.Lock()
	delete(f.profiles, id)
	f.mu.Unlock()
}

// notifyStatus sends NFStatusNotify to every subscription for the profile's NF type, over
// HTTP/1.1 like the TossiCore NRF.
func (f *NRF) notifyStatus(event string, profile map[string]any) error {
	nfType, _ := profile["nfType"].(string)
	id, _ := profile["nfInstanceId"].(string)
	body := map[string]any{"event": event, "nfInstanceUri": f.srv.URL + "/nnrf-nfm/v1/nf-instances/" + id}
	if f.mode == TossiCore {
		body["completeNfProfile"] = nil
	} else if event != "NF_DEREGISTERED" {
		body["nfProfile"] = profile
	}
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	f.mu.Lock()
	var targets []string
	for _, s := range f.statusSubs {
		if (s.nfType != "" && s.nfType == nfType) || (s.serviceName != "" && offers(profile, s.serviceName)) {
			targets = append(targets, s.notifyURI)
		}
	}
	f.mu.Unlock()
	client := &http.Client{Timeout: 5 * time.Second}
	for _, uri := range targets {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, uri, bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("NFStatusNotify to %s: %w", uri, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("NFStatusNotify to %s: status %d", uri, resp.StatusCode)
		}
	}
	return nil
}

func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
