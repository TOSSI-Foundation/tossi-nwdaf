// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// The duplicate check keys the notification with a random per-epoch key. The
// notification bodies below carry a synthetic SUPI only.

import (
	"bytes"
	"crypto/sha256"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

var keyedSUPI = "imsi-00101" + strings.Repeat("9", 9) + "2"

func smfInput(t *testing.T, pduSeID string, at string) []byte {
	t.Helper()
	body := `{"notifId": "c1", "eventNotifs": [{"event": "PDU_SES_EST", "timeStamp": "` + at + `", "supi": "` + keyedSUPI + `", "dnn": "internet", "pduSeId": ` + pduSeID + `}]}`
	in, err := store.NotificationIDInput(store.KindSMFEventExposure, "c1", "smf-1", []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return in
}

// epochStart is the start of an epoch, so that offsets below stay inside or cross it on purpose.
var epochStart = time.Unix(0, (t0.UnixNano()/int64(duplicateWindow)+1)*int64(duplicateWindow))

func held(r *recent) []fingerprint {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]fingerprint, 0, len(r.at))
	for f := range r.at {
		out = append(out, f)
	}
	return out
}

// TestKeyedExactDuplicateAndDistinct: an exact resend is a duplicate; another event (another
// session ID, another time stamp) is not.
func TestKeyedExactDuplicateAndDistinct(t *testing.T) {
	r := newRecent()
	a := smfInput(t, "5", "2026-11-30T10:00:01.000000001Z")
	if !r.first(a, epochStart) || r.first(smfInput(t, "5", "2026-11-30T10:00:01.000000001Z"), epochStart.Add(time.Second)) {
		t.Fatal("an exact resend is not recognised")
	}
	if !r.first(smfInput(t, "6", "2026-11-30T10:00:01.000000001Z"), epochStart.Add(2*time.Second)) {
		t.Error("another PDU session ID was taken for a duplicate")
	}
	if !r.first(smfInput(t, "5", "2026-11-30T10:00:01.000000002Z"), epochStart.Add(3*time.Second)) {
		t.Error("another time stamp (1 ns) was taken for a duplicate")
	}
}

// TestKeyedAcrossEpochBoundary: a resend 1 minute later, across an epoch boundary, is still a
// duplicate (the previous epoch's key is held).
func TestKeyedAcrossEpochBoundary(t *testing.T) {
	r := newRecent()
	in := smfInput(t, "5", "2026-11-30T10:00:01Z")
	if !r.first(in, epochStart.Add(duplicateWindow-30*time.Second)) || r.first(in, epochStart.Add(duplicateWindow+30*time.Second)) {
		t.Error("a resend across the epoch boundary was not recognised")
	}
}

// TestKeyedUnlinkable: the same notification first seen in two epochs (or two processes) is held
// under unrelated fingerprints, and neither equals the plain SHA-256 of the input (the HEAD digest).
func TestKeyedUnlinkable(t *testing.T) {
	in := smfInput(t, "5", "2026-11-30T10:00:01Z")
	r1, r2 := newRecent(), newRecent()
	r1.first(in, epochStart)
	r2.first(in, epochStart) // another process: another key
	r1.first(in, epochStart.Add(3*duplicateWindow))
	f1, f2 := held(r1), held(r2)
	plain := fingerprint(sha256.Sum256(in))
	if len(f1) != 1 || len(f2) != 1 {
		t.Fatalf("held %d and %d fingerprints", len(f1), len(f2))
	}
	if f1[0] == f2[0] {
		t.Error("two processes hold the same fingerprint for one notification")
	}
	if f1[0] == plain || f2[0] == plain {
		t.Error("a fingerprint equals the unkeyed SHA-256 of the input")
	}
	r3 := newRecent()
	r3.first(in, epochStart)
	before := held(r3)[0]
	r3.first(in, epochStart.Add(2*duplicateWindow+time.Second)) // two epochs later: dropped, new key
	after := held(r3)
	if len(after) != 1 || after[0] == before {
		t.Errorf("the same notification two epochs apart gives the same fingerprint (%d held)", len(after))
	}
}

// TestKeyedKeysZeroedAndDropped: after two epochs the old key's bytes are zero and its
// fingerprints gone; nothing but fingerprints and times is held.
func TestKeyedKeysZeroedAndDropped(t *testing.T) {
	r := newRecent()
	r.first(smfInput(t, "5", "2026-11-30T10:00:01Z"), epochStart)
	r.mu.Lock()
	k0 := r.keys[0]
	r.mu.Unlock()
	if bytes.Equal(k0, make([]byte, 32)) {
		t.Fatal("the key is zero from the start")
	}
	r.first(smfInput(t, "6", "2026-11-30T10:20:01Z"), epochStart.Add(2*duplicateWindow))
	if !bytes.Equal(k0, make([]byte, 32)) {
		t.Error("the key of an expired epoch was not zeroed")
	}
	if n := len(held(r)); n != 1 {
		t.Errorf("%d fingerprints held after two epochs, want 1 (the new one)", n)
	}
	// The held state's types: fingerprints and times only (no body, no input, no SUPI).
	if reflect.TypeFor[fingerprint]().Kind() != reflect.Array || reflect.TypeFor[seen]().NumField() != 2 {
		t.Error("the held state has more than fingerprints, times and epochs")
	}
}

// TestKeyedCapacity: at most maxRecent are held; the oldest go first.
func TestKeyedCapacity(t *testing.T) {
	r := newRecent()
	for i := range maxRecent + 10 {
		r.first([]byte{byte(i), byte(i >> 8), byte(i >> 16)}, epochStart)
	}
	if n := len(held(r)); n > maxRecent {
		t.Errorf("%d held, bound %d", n, maxRecent)
	}
}
