// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"sync"
	"time"
)

// Bounds of the in-memory duplicate detection: a notification is recognised as a resend for
// duplicateWindow after it was first received, and at most maxRecent digests are held (the
// oldest go first). Nothing about a notification is kept beyond them, and nothing is written
// to the store (D-ALL-7 P1).
const (
	duplicateWindow = 10 * time.Minute
	maxRecent       = 100_000
)

// recent holds the digests (store.NotificationID) of the notifications received within the
// duplicate window. A digest is a SHA-256 of the body: it cannot be turned back into the UE
// identity the body held.
type recent struct {
	mu    sync.Mutex
	at    map[string]time.Time
	order []string // digests in arrival order, for expiry
}

func newRecent() *recent { return &recent{at: map[string]time.Time{}} }

// first records digest at now and reports whether it was not already held.
func (r *recent) first(digest string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(r.order) > 0 && (len(r.order) >= maxRecent || now.Sub(r.at[r.order[0]]) >= duplicateWindow) {
		delete(r.at, r.order[0])
		r.order = r.order[1:]
	}
	if _, ok := r.at[digest]; ok {
		return false
	}
	r.at[digest] = now
	r.order = append(r.order, digest)
	return true
}
