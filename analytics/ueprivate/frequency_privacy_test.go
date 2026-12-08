// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package ueprivate

// The window fingerprints are per DNN and go with the DNN's T; capacity fails closed;
// nothing a caller can read carries a UE identifier. All identities are synthetic (testids).

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
)

const dnnC = "ims"

// TestFingerprintsPerDNNReleasedAtOnce: releasing DNN A's T mid-window drops A's fingerprints at
// once (and frees their capacity); DNN C's are kept; an exact duplicate of a C event is still
// recognised; an A event after the release is not evaluated (A left the window for good).
func TestFingerprintsPerDNNReleasedAtOnce(t *testing.T) {
	x := newFx(t)
	relA := activate(t, x.f)
	relC, err := x.f.Activate(dnnC, tenMin)
	if err != nil {
		t.Fatal(err)
	}
	defer relC()
	x.now = x.at(10 * time.Minute)
	for i := range 3 {
		x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnA, x.at(time.Minute+time.Duration(i)*time.Second)))
		x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnC, x.at(time.Minute+time.Duration(i)*time.Second)))
	}
	w := x.f.open[len(x.f.open)-1]
	if len(w.fps[dnnA]) != 3 || len(w.fps[dnnC]) != 3 || w.nfps != 6 {
		t.Fatalf("fingerprints A %d, C %d, total %d; want 3, 3, 6", len(w.fps[dnnA]), len(w.fps[dnnC]), w.nfps)
	}
	relA()
	if _, ok := w.fps[dnnA]; ok || w.nfps != 3 || len(w.fps[dnnC]) != 3 {
		t.Errorf("after A's release: A held %v, C %d, total %d; want gone, 3, 3", ok, len(w.fps[dnnC]), w.nfps)
	}
	dups := x.f.Stats().Duplicates
	x.f.ObserveEstablishment(ev(testids.SUPI(0), dnnC, x.at(time.Minute)))
	if x.f.Stats().Duplicates != dups+1 {
		t.Error("an exact duplicate of a kept DNN's event was not recognised after another DNN's release")
	}
	x.f.ObserveEstablishment(ev(testids.SUPI(0), dnnA, x.at(time.Minute)))
	if _, ok := w.fps[dnnA]; ok {
		t.Error("a released DNN's event was fingerprinted again in the same window")
	}
}

// TestFingerprintsDistinctPerDNN: the same UE, session ID and time in two DNNs are two events.
func TestFingerprintsDistinctPerDNN(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	if _, err := x.f.Activate(dnnC, tenMin); err != nil {
		t.Fatal(err)
	}
	x.now = x.at(10 * time.Minute)
	x.f.ObserveEstablishment(ev(testids.SUPI(1), dnnA, x.at(time.Minute)))
	x.f.ObserveEstablishment(ev(testids.SUPI(1), dnnC, x.at(time.Minute)))
	if d := x.f.Stats().Duplicates; d != 0 {
		t.Errorf("one event per DNN merged: duplicates %d", d)
	}
}

// TestFingerprintCapacityFailsClosed: with room for 4 fingerprints across both DNNs, the 5th
// event marks the window incomplete for every DNN; nothing about it is kept.
func TestFingerprintCapacityFailsClosed(t *testing.T) {
	x := newFx(t)
	x.f = x.prime(NewFrequency(FrequencyOptions{Window: quarter, Grace: 2 * time.Minute, MaxFingerprints: 4, Now: func() time.Time { return x.now }}))
	activate(t, x.f)
	if _, err := x.f.Activate(dnnC, tenMin); err != nil {
		t.Fatal(err)
	}
	x.now = x.at(10 * time.Minute)
	for i := range 3 {
		x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnA, x.at(time.Minute)))
		x.f.ObserveEstablishment(ev(testids.SUPI(i), dnnC, x.at(time.Minute)))
	}
	w := x.f.open[len(x.f.open)-1]
	if w.nfps != 4 || !w.marked[reasonFingerprintFull] || x.f.Stats().FingerprintFull != 2 {
		t.Fatalf("held %d, marked %v, refused %d; want 4, true, 2", w.nfps, w.marked[reasonFingerprintFull], x.f.Stats().FingerprintFull)
	}
	x.closeAndAttest(0)
	for _, dnn := range []string{dnnA, dnnC} {
		if c := x.f.Released(dnn, tenMin, x.at(0), x.at(time.Hour)); c.Windows != 0 || c.Reasons[reasonFingerprintFull] != 1 {
			t.Errorf("%s: released %d windows, reasons %v; want 0, fingerprint-capacity", dnn, c.Windows, c.Reasons)
		}
	}
}

// TestNothingReadableCarriesAnIdentity: with a released window (trusted reconciliation, package
// test only) every value a caller can read (counts, reasons, pending reconciliation, statistics,
// establishment counts) is printed and searched for the SUPIs and their digits.
func TestNothingReadableCarriesAnIdentity(t *testing.T) {
	x := newFx(t)
	activate(t, x.f)
	x.population(6, 7)
	pending := fmt.Sprintf("%+v", x.f.PendingReconciliation())
	x.closeAndAttest(0)
	c := x.f.Released(dnnA, tenMin, x.at(0), x.at(time.Hour))
	if c.Windows != 1 {
		t.Fatalf("released %d windows, want 1 (the scenario must release)", c.Windows)
	}
	n, ok := x.f.Establishments(dnnA, x.at(0))
	out := strings.Join([]string{
		fmt.Sprintf("%+v", c), pending, fmt.Sprintf("%+v", x.f.PendingReconciliation()),
		fmt.Sprintf("%+v", x.f.Stats()), fmt.Sprint(n, ok),
	}, "\n")
	for i := range 20 {
		supi := testids.SUPI(i)
		if strings.Contains(out, supi) || strings.Contains(out, strings.TrimPrefix(supi, "imsi-")) {
			t.Errorf("FINDING: a readable value carries %s's identity", "UE "+fmt.Sprint(i))
		}
	}
}
