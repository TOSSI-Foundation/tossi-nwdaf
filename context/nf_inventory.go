// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package context holds the NWDAF's runtime state, as the TossiCore NFs do
// (the AMF's context package). This file is the inventory of producer NF instances: the
// AMF and SMF instances whose Event Exposure the NWDAF consumes.
package context

import (
	"slices"
	"sort"
	"sync"
)

// Source says how a producer became known.
type Source string

const (
	SourceDiscovery    Source = "discovery"    // NFDiscover result
	SourceNotification Source = "notification" // NFStatusNotify (NF_REGISTERED / NF_PROFILE_CHANGED)
	SourceStatic       Source = "static"       // dataCollection.staticProducers; never removed
)

// MissedReconcilesForGone is how many consecutive reconciliations a producer may be absent
// from discovery before it is GONE. It covers the TossiCore NRF, which sends no notification
// when a profile expires.
const MissedReconcilesForGone = 2

// Producer is one producer NF instance.
type Producer struct {
	NfInstanceID string
	NfType       string
	APIRoot      string // of the Event Exposure service
	Source       Source
	missed       int
}

// ChangeKind classifies an inventory change.
type ChangeKind string

const (
	Added   ChangeKind = "added"   // a new producer
	Changed ChangeKind = "changed" // NF_PROFILE_CHANGED, or a new API root
	Gone    ChangeKind = "gone"    // NF_DEREGISTERED, or missing from discovery
)

// Change is reported to the listeners of the inventory.
type Change struct {
	Kind     ChangeKind
	Producer Producer
}

// Inventory is safe for concurrent use. Listeners are called synchronously, outside the
// lock, in the order of the changes.
type Inventory struct {
	mu        sync.Mutex
	producers map[string]*Producer // by NF instance ID
	listeners []func(Change)
	// discovered: the NF types that have had a discovery result (Reconcile).
	discovered map[string]bool
}

func NewInventory() *Inventory {
	return &Inventory{producers: map[string]*Producer{}, discovered: map[string]bool{}}
}

// Discovered says whether nfType has had a discovery result. Until then, a producer that is
// not in the inventory is not known to be gone: discovery has not answered yet.
func (inv *Inventory) Discovered(nfType string) bool {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	return inv.discovered[nfType]
}

// OnChange registers a listener.
func (inv *Inventory) OnChange(f func(Change)) {
	inv.mu.Lock()
	inv.listeners = append(inv.listeners, f)
	inv.mu.Unlock()
}

func (inv *Inventory) notify(changes []Change) {
	inv.mu.Lock()
	ls := slices.Clone(inv.listeners)
	inv.mu.Unlock()
	for _, c := range changes {
		for _, f := range ls {
			f(c)
		}
	}
}

// Upsert records a producer that is known to be registered. profileChanged marks an
// NF_PROFILE_CHANGED notification, which is reported as Changed even when the API root
// is the same (the subscription is then recreated).
func (inv *Inventory) Upsert(p Producer, profileChanged bool) {
	var changes []Change
	inv.mu.Lock()
	cur, ok := inv.producers[p.NfInstanceID]
	switch {
	case !ok:
		cp := p
		inv.producers[p.NfInstanceID] = &cp
		changes = append(changes, Change{Added, cp})
	default:
		cur.missed = 0
		if cur.Source == SourceStatic {
			break // the configured producer is kept as configured
		}
		cur.Source = p.Source
		if profileChanged || cur.APIRoot != p.APIRoot {
			cur.APIRoot = p.APIRoot
			changes = append(changes, Change{Changed, *cur})
		}
	}
	inv.mu.Unlock()
	inv.notify(changes)
}

// Remove marks a producer GONE (NF_DEREGISTERED). Static producers stay.
func (inv *Inventory) Remove(nfInstanceID string) {
	var changes []Change
	inv.mu.Lock()
	if cur, ok := inv.producers[nfInstanceID]; ok && cur.Source != SourceStatic {
		delete(inv.producers, nfInstanceID)
		changes = append(changes, Change{Gone, *cur})
	}
	inv.mu.Unlock()
	inv.notify(changes)
}

// Reconcile applies one discovery result for nfType: present producers are added or
// updated, and producers of that type missing from it for MissedReconcilesForGone
// consecutive results become GONE. Static producers are never removed.
func (inv *Inventory) Reconcile(nfType string, present []Producer) {
	var changes []Change
	seen := map[string]bool{}
	inv.mu.Lock()
	inv.discovered[nfType] = true
	for _, p := range present {
		seen[p.NfInstanceID] = true
		cur, ok := inv.producers[p.NfInstanceID]
		if !ok {
			cp := p
			inv.producers[p.NfInstanceID] = &cp
			changes = append(changes, Change{Added, cp})
			continue
		}
		cur.missed = 0
		if cur.Source != SourceStatic && cur.APIRoot != p.APIRoot {
			cur.APIRoot = p.APIRoot
			changes = append(changes, Change{Changed, *cur})
		}
	}
	ids := make([]string, 0, len(inv.producers))
	for id := range inv.producers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		cur := inv.producers[id]
		if cur.NfType != nfType || seen[id] || cur.Source == SourceStatic {
			continue
		}
		cur.missed++
		if cur.missed >= MissedReconcilesForGone {
			delete(inv.producers, id)
			changes = append(changes, Change{Gone, *cur})
		}
	}
	inv.mu.Unlock()
	inv.notify(changes)
}

// Producers returns the producers of nfType (all types if empty), sorted by ID.
func (inv *Inventory) Producers(nfType string) []Producer {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	out := make([]Producer, 0, len(inv.producers))
	for _, p := range inv.producers {
		if nfType == "" || p.NfType == nfType {
			out = append(out, *p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NfInstanceID < out[j].NfInstanceID })
	return out
}
