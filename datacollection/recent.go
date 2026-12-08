// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"sync"
	"time"
)

// Bounds of the in-memory duplicate detection: a notification is recognised as a resend for
// duplicateWindow after it was first received, and at most maxRecent fingerprints are held (the
// oldest go first). Nothing about a notification is kept beyond them, and nothing is written
// to the store (privacy rule: no raw UE-level payload at rest).
const (
	duplicateWindow = 10 * time.Minute
	maxRecent       = 100_000
)

// fingerprint is HMAC-SHA-256(k_e, store.NotificationIDInput) under the key of epoch e.
type fingerprint [sha256.Size]byte

type seen struct {
	at    time.Time
	epoch int64
}

// recent holds the fingerprints of the notifications received within the duplicate window.
//
// The input (store.NotificationIDInput) is the whole canonical notification, which carries the
// SUPI of an SMF event; it is used at once and never kept. A fingerprint is keyed: time is cut into
// epochs of duplicateWindow, each with its own random 32-byte key (crypto/rand) that exists only in
// memory. The key of the current and of the previous epoch are held (a resend that straddles an
// epoch boundary is still recognised); an older key is zeroed and its fingerprints dropped. So a
// fingerprint cannot be recomputed from a guessed notification without the key, and the same
// notification in two epochs, or in two processes, gives unrelated fingerprints. Fingerprints
// are ephemeral pseudonymous data, not anonymous: while its key exists, a guessed notification
// can be checked against them by whoever holds this process's memory.
type recent struct {
	mu    sync.Mutex
	epoch int64
	keys  [2][]byte // [0] the current epoch's, [1] the previous epoch's; nil before the first use
	at    map[fingerprint]seen
	order []fingerprint // arrival order, for expiry
}

func newRecent() *recent { return &recent{at: map[fingerprint]seen{}} }

func newKey() []byte {
	k := make([]byte, 32)
	_, _ = rand.Read(k) // crypto/rand.Read never fails (Go 1.24+: it aborts the program instead)
	return k
}

func zero(k []byte) { clear(k) }

// rotate moves to the epoch of now: a new key; the previous one kept for one epoch; anything
// older zeroed with its fingerprints. A clock that goes back keeps the current epoch. r.mu held.
func (r *recent) rotate(now time.Time) {
	e := now.UnixNano() / int64(duplicateWindow)
	switch {
	case r.keys[0] == nil:
		r.keys[0], r.keys[1], r.epoch = newKey(), newKey(), e
		return
	case e <= r.epoch:
		return
	case e == r.epoch+1:
		zero(r.keys[1])
		r.keys[1], r.keys[0] = r.keys[0], newKey()
	default:
		zero(r.keys[0])
		zero(r.keys[1])
		r.keys[0], r.keys[1] = newKey(), newKey()
	}
	r.epoch = e
}

func mac(key, input []byte) fingerprint {
	m := hmac.New(sha256.New, key)
	m.Write(input)
	var f fingerprint
	copy(f[:], m.Sum(nil))
	return f
}

// first records the notification (input: store.NotificationIDInput) at now and reports whether
// it was not already held.
func (r *recent) first(input []byte, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rotate(now)
	for len(r.order) > 0 {
		s := r.at[r.order[0]]
		if len(r.order) < maxRecent && now.Sub(s.at) < duplicateWindow && s.epoch >= r.epoch-1 {
			break
		}
		delete(r.at, r.order[0])
		r.order = r.order[1:]
	}
	cur := mac(r.keys[0], input)
	if _, ok := r.at[cur]; ok {
		return false
	}
	if _, ok := r.at[mac(r.keys[1], input)]; ok {
		return false // first seen in the previous epoch, under its key
	}
	r.at[cur] = seen{at: now, epoch: r.epoch}
	r.order = append(r.order, cur)
	return true
}
