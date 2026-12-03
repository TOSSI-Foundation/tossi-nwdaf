// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package context

import (
	"reflect"
	"sync"
	"testing"
)

type recorder struct {
	mu      sync.Mutex
	changes []string
}

func (r *recorder) add(c Change) {
	r.mu.Lock()
	r.changes = append(r.changes, string(c.Kind)+" "+c.Producer.NfInstanceID+" "+c.Producer.APIRoot)
	r.mu.Unlock()
}

func (r *recorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.changes
	r.changes = nil
	return out
}

func TestInventoryNotificationsAndReconcile(t *testing.T) {
	inv := NewInventory()
	var rec recorder
	inv.OnChange(rec.add)
	amf := func(id, root string) Producer {
		return Producer{NfInstanceID: id, NfType: "AMF", APIRoot: root, Source: SourceDiscovery}
	}

	inv.Reconcile("AMF", []Producer{amf("a1", "http://a1"), amf("a2", "http://a2")})
	if got, want := rec.take(), []string{"added a1 http://a1", "added a2 http://a2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first discovery: %v, want %v", got, want)
	}
	inv.Upsert(amf("a1", "http://a1"), false)
	if got := rec.take(); len(got) != 0 {
		t.Errorf("a repeated NF_REGISTERED changed something: %v", got)
	}
	inv.Upsert(amf("a1", "http://a1"), true)
	if got, want := rec.take(), []string{"changed a1 http://a1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("NF_PROFILE_CHANGED: %v, want %v (a change is reported even with the same API root)", got, want)
	}
	inv.Remove("a1")
	if got, want := rec.take(), []string{"gone a1 http://a1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("NF_DEREGISTERED: %v, want %v", got, want)
	}

	// a2 disappears from discovery: GONE only after MissedReconcilesForGone results.
	inv.Reconcile("AMF", nil)
	if got := rec.take(); len(got) != 0 || len(inv.Producers("AMF")) != 1 {
		t.Errorf("one missed discovery already removed a2: %v", got)
	}
	inv.Reconcile("AMF", nil)
	if got, want := rec.take(), []string{"gone a2 http://a2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("after two missed discoveries: %v, want %v", got, want)
	}

	// A miss is forgotten when the producer is seen again.
	inv.Reconcile("AMF", []Producer{amf("a3", "http://a3")})
	inv.Reconcile("AMF", nil)
	inv.Reconcile("AMF", []Producer{amf("a3", "http://a3:8080")})
	inv.Reconcile("AMF", nil)
	if got, want := rec.take(), []string{"added a3 http://a3", "changed a3 http://a3:8080"}; !reflect.DeepEqual(got, want) {
		t.Errorf("intermittent producer: %v, want %v", got, want)
	}
}

func TestInventoryStaticProducersAndTypes(t *testing.T) {
	const smf = "SMF"
	inv := NewInventory()
	inv.Upsert(Producer{NfInstanceID: "s1", NfType: smf, APIRoot: "http://emu", Source: SourceStatic}, false)
	inv.Upsert(Producer{NfInstanceID: "m1", NfType: smf, APIRoot: "http://m1", Source: SourceDiscovery}, false)
	inv.Reconcile("AMF", nil) // another type: the SMFs are untouched
	inv.Reconcile("AMF", nil)
	if n := len(inv.Producers(smf)); n != 2 {
		t.Fatalf("%d SMFs after AMF reconciliations, want 2", n)
	}
	// A discovered or notified instance with the static producer's ID does not change it.
	found := Producer{NfInstanceID: "s1", NfType: smf, APIRoot: "http://real-smf"}
	found.Source = SourceNotification
	inv.Upsert(found, true)
	found.Source = SourceDiscovery
	inv.Reconcile(found.NfType, []Producer{found})
	if p := inv.Producers(found.NfType); len(p) != 2 || rootOf(p, "s1") != "http://emu" {
		t.Errorf("static producer changed by discovery or notification: %+v", p)
	}
	inv.Reconcile(smf, nil)
	inv.Reconcile(smf, nil)
	inv.Remove("s1")
	got := inv.Producers("")
	if len(got) != 1 || got[0].NfInstanceID != "s1" || got[0].Source != SourceStatic {
		t.Errorf("static producer not kept, or discovered one not removed: %+v", got)
	}
}

func rootOf(ps []Producer, id string) string {
	for _, p := range ps {
		if p.NfInstanceID == id {
			return p.APIRoot
		}
	}
	return ""
}
