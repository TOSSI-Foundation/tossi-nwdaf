// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
)

var (
	errTransient = errors.New("transient")
	errUnknown   = errors.New("unknown outcome")
	errDuplicate = errors.New("duplicate")
	errPermanent = errors.New("permanent")
)

func classifyTest(err error) Class {
	switch {
	case errors.Is(err, errTransient):
		return Transient
	case errors.Is(err, errUnknown):
		return UnknownOutcome
	case errors.Is(err, errDuplicate):
		return Duplicate
	default:
		return Permanent
	}
}

type doResult struct {
	attempts int
	err      error
}

// runDo starts r.Do in a goroutine with a manual clock and returns its result channel.
func runDo(ctx context.Context, r Retry, op func(context.Context) error) <-chan doResult {
	out := make(chan doResult, 1)
	go func() {
		n, err := r.Do(ctx, classifyTest, op)
		out <- doResult{n, err}
	}()
	return out
}

// errorsThen returns an op failing with errs in turn and succeeding afterwards.
func errorsThen(calls *atomic.Int32, errs ...error) func(context.Context) error {
	return func(context.Context) error {
		i := int(calls.Add(1)) - 1
		if i < len(errs) {
			return errs[i]
		}
		return nil
	}
}

func half() float64 { return 0.5 } // jitter factor exactly 1

func TestRetryBacksOffExponentiallyThenSucceeds(t *testing.T) {
	clk := clock.NewManual(time.Now())
	var calls atomic.Int32
	r := Retry{MaxAttempts: 4, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 150 * time.Millisecond, Clock: clk, Rand: half}
	done := runDo(context.Background(), r, errorsThen(&calls, errTransient, errUnknown, errTransient))

	for _, want := range []time.Duration{100 * time.Millisecond, 150 * time.Millisecond, 150 * time.Millisecond} {
		got, ok := clk.WaitForTimer(5 * time.Second)
		if !ok || got != want {
			t.Fatalf("back-off: got %s (pending %t), want %s", got, ok, want)
		}
		clk.Advance(got)
	}
	res := <-done
	if res.err != nil || res.attempts != 4 || calls.Load() != 4 {
		t.Fatalf("got attempts=%d err=%v calls=%d, want 4 attempts and success", res.attempts, res.err, calls.Load())
	}
}

func TestRetryStopsOnPermanentAndDuplicate(t *testing.T) {
	for _, stop := range []error{errPermanent, errDuplicate} {
		var calls atomic.Int32
		n, err := Retry{Clock: clock.NewManual(time.Now())}.Do(context.Background(), classifyTest, errorsThen(&calls, stop, nil))
		if !errors.Is(err, stop) || n != 1 || calls.Load() != 1 {
			t.Fatalf("%v: got attempts=%d err=%v, want one attempt", stop, n, err)
		}
	}
}

func TestRetryStopsAtMaxAttempts(t *testing.T) {
	clk := clock.NewManual(time.Now())
	var calls atomic.Int32
	done := runDo(context.Background(), Retry{MaxAttempts: 2, Clock: clk, Rand: half},
		errorsThen(&calls, errTransient, errTransient, errTransient))
	d, _ := clk.WaitForTimer(5 * time.Second)
	clk.Advance(d)
	res := <-done
	if !errors.Is(res.err, errTransient) || res.attempts != 2 || calls.Load() != 2 {
		t.Fatalf("got attempts=%d err=%v calls=%d, want 2 attempts and the last error", res.attempts, res.err, calls.Load())
	}
}

// TestRetryRespectsDeadlineBudget: with 700 ms left, a 100 ms back-off plus a 500 ms
// minimum attempt budget fits once, the next 200 ms back-off does not.
func TestRetryRespectsDeadlineBudget(t *testing.T) {
	start := time.Now()
	clk := clock.NewManual(start)
	// The context's deadline is an hour away in real time, so it does not expire during the
	// test; the policy compares it with the manual clock, moved to 700 ms before it.
	ctx, cancel := context.WithDeadline(context.Background(), start.Add(time.Hour))
	defer cancel()
	clk.Advance(time.Hour - 700*time.Millisecond)

	var calls atomic.Int32
	r := Retry{MaxAttempts: 10, InitialBackoff: 100 * time.Millisecond, MinAttemptBudget: 500 * time.Millisecond, Clock: clk, Rand: half}
	done := runDo(ctx, r, errorsThen(&calls, errUnknown, errUnknown, errUnknown, errUnknown))
	d, ok := clk.WaitForTimer(5 * time.Second)
	if !ok || d != 100*time.Millisecond {
		t.Fatalf("first back-off %s (pending %t), want 100ms", d, ok)
	}
	clk.Advance(d)
	res := <-done
	if res.attempts != 2 || !errors.Is(res.err, errUnknown) {
		t.Fatalf("got attempts=%d err=%v, want 2 attempts within the budget", res.attempts, res.err)
	}
	if pending := clk.Pending(); len(pending) != 0 {
		t.Fatalf("a back-off was started without budget: %v", pending)
	}
}

func TestRetryNoAttemptWithoutBudget(t *testing.T) {
	start := time.Now()
	clk := clock.NewManual(start)
	ctx, cancel := context.WithDeadline(context.Background(), start.Add(300*time.Millisecond))
	defer cancel()
	var calls atomic.Int32
	n, err := Retry{Clock: clk, Rand: half}.Do(ctx, classifyTest, errorsThen(&calls, errTransient, nil))
	if n != 1 || !errors.Is(err, errTransient) {
		t.Fatalf("got attempts=%d err=%v, want no second attempt with 300ms left", n, err)
	}
}

func TestRetryCancelledDuringBackoff(t *testing.T) {
	clk := clock.NewManual(time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	done := runDo(ctx, Retry{Clock: clk, Rand: half}, errorsThen(&calls, errTransient, nil))
	if _, ok := clk.WaitForTimer(5 * time.Second); !ok {
		t.Fatal("no back-off started")
	}
	cancel()
	res := <-done
	if res.attempts != 1 || !errors.Is(res.err, errTransient) || calls.Load() != 1 {
		t.Fatalf("got attempts=%d err=%v calls=%d, want to stop after cancel", res.attempts, res.err, calls.Load())
	}
}

func TestRetryStopsWhenContextAlreadyDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls atomic.Int32
	n, err := Retry{Clock: clock.NewManual(time.Now())}.Do(ctx, classifyTest, errorsThen(&calls, errTransient, nil))
	if n != 1 || !errors.Is(err, errTransient) {
		t.Fatalf("got %d attempts and %v, want 1 attempt and its error when the context is already done", n, err)
	}
}

func TestRetryJitterBounds(t *testing.T) {
	r := Retry{Jitter: 0.2}.withDefaults()
	for _, x := range []float64{0, 0.25, 0.5, 0.999999} {
		r.Rand = func() float64 { return x }
		got := r.jittered(time.Second)
		if got < 800*time.Millisecond || got > 1200*time.Millisecond {
			t.Errorf("rand %v: jittered %s outside ±20%%", x, got)
		}
	}
}

// TestRetryZeroValueJitters: the zero value uses DefaultJitter, as documented.
func TestRetryZeroValueJitters(t *testing.T) {
	r := Retry{}.withDefaults()
	if r.Jitter != DefaultJitter {
		t.Fatalf("zero-value jitter %v, want %v", r.Jitter, DefaultJitter)
	}
	r.Rand = func() float64 { return 0 }
	if got := r.jittered(time.Second); got != 800*time.Millisecond {
		t.Fatalf("jittered(1s) with rand 0 = %s, want 800ms", got)
	}
}

func TestRetryOnRetryHook(t *testing.T) {
	clk := clock.NewManual(time.Now())
	var calls atomic.Int32
	var seen []Class
	r := Retry{Clock: clk, Rand: half, OnRetry: func(attempt int, c Class, _ error) {
		if attempt != len(seen)+2 {
			t.Errorf("OnRetry attempt %d, want %d", attempt, len(seen)+2)
		}
		seen = append(seen, c)
	}}
	done := runDo(context.Background(), r, errorsThen(&calls, errTransient, errUnknown))
	for range 2 {
		d, _ := clk.WaitForTimer(5 * time.Second)
		clk.Advance(d)
	}
	if res := <-done; res.err != nil {
		t.Fatal(res.err)
	}
	if len(seen) != 2 || seen[0] != Transient || seen[1] != UnknownOutcome {
		t.Fatalf("OnRetry classes %v", seen)
	}
}

func TestClassString(t *testing.T) {
	for c, want := range map[Class]string{Permanent: "permanent", Transient: "transient", UnknownOutcome: "unknown_outcome", Duplicate: "duplicate"} {
		if c.String() != want {
			t.Errorf("%d.String() = %s", c, c.String())
		}
	}
}
