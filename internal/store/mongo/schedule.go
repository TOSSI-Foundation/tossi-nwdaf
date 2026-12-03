// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import "time"

// checkResult is the outcome of an index check.
type checkResult int

const (
	checkOK         checkResult = iota // every index ensured, key_unique finished
	checkDuplicates                    // duplicate keys block key_unique: needs a manual fix
	checkFailed                        // any other failure: repeated soon
)

// schedule holds the manager's timing decisions for one published client, apart from any
// I/O so that they can be tested on a manual clock.
//
//   - The primary is probed every probeEvery. Requests for an index check never move the
//     next probe (client replacement must keep working under Create traffic).
//   - An index check runs when it is asked for (Create, Meta.Init, a primary that is back),
//     or every checkEvery, but never before the back-off of the previous check allows:
//     right away after a success, after checkEvery when duplicates block the unique index,
//     after probeEvery for any other failure. Requests cannot shorten a back-off.
//   - The client is replaced when probes have failed without a break for recoverAfter. Only
//     a confirmed usable primary (a successful probe or index check) ends a run of
//     failures, so time spent inside a long check is not counted as an outage by itself.
type schedule struct {
	probeEvery, checkEvery, recoverAfter time.Duration

	nextProbe  time.Time
	periodicAt time.Time // next regular index check
	allowedAt  time.Time // no index check before this
	wanted     bool      // an index check was asked for
	failing    time.Time // first failed probe of the current run of failures; zero if none
}

func newSchedule(o Options, now time.Time, first checkResult) *schedule {
	sc := &schedule{
		probeEvery: o.ProbeInterval, checkEvery: o.IndexCheckInterval, recoverAfter: o.RecoverAfter,
		nextProbe: now.Add(o.ProbeInterval),
	}
	sc.checked(now, first)
	return sc
}

// request records that an index check was asked for.
func (sc *schedule) request() { sc.wanted = true }

// checkAt is when the next index check is due.
func (sc *schedule) checkAt() time.Time {
	if sc.wanted || sc.allowedAt.After(sc.periodicAt) {
		return sc.allowedAt
	}
	return sc.periodicAt
}

// next is when the manager has something to do.
func (sc *schedule) next() time.Time {
	if at := sc.checkAt(); at.Before(sc.nextProbe) {
		return at
	}
	return sc.nextProbe
}

func (sc *schedule) probeDue(now time.Time) bool { return !now.Before(sc.nextProbe) }
func (sc *schedule) checkDue(now time.Time) bool { return !now.Before(sc.checkAt()) }

// probed records a probe and reports whether the client is to be replaced, with the length
// of the run of failures.
func (sc *schedule) probed(now time.Time, ok bool) (replace bool, down time.Duration) {
	sc.nextProbe = now.Add(sc.probeEvery)
	if ok {
		if !sc.failing.IsZero() {
			sc.failing = time.Time{}
			sc.wanted = true // a primary is back: it may be a set that came back empty
		}
		return false, 0
	}
	if sc.failing.IsZero() {
		sc.failing = now
	}
	down = now.Sub(sc.failing)
	return down >= sc.recoverAfter, down
}

// checked records the outcome of an index check.
func (sc *schedule) checked(now time.Time, r checkResult) {
	sc.wanted = false
	switch r {
	case checkOK:
		sc.allowedAt = now
		sc.periodicAt = now.Add(sc.checkEvery)
		sc.failing = time.Time{} // the check ran on a usable primary
	case checkDuplicates:
		sc.allowedAt = now.Add(sc.checkEvery)
		sc.periodicAt = sc.allowedAt
	default:
		sc.allowedAt = now.Add(sc.probeEvery)
		sc.periodicAt = sc.allowedAt
	}
}
