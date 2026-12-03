// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
)

// Class says what an error means for a retry.
type Class int

const (
	// Permanent: repeating the operation cannot help.
	Permanent Class = iota
	// Transient: the operation did not run, so repeating it is safe.
	Transient
	// UnknownOutcome: a write may have been applied. Only an idempotent operation may be
	// repeated, and it must verify by reading back. Every store write is built that way.
	UnknownOutcome
	// Duplicate: the identity already exists. This is an idempotency signal for the
	// caller, not a failure to retry.
	Duplicate
)

func (c Class) String() string {
	switch c {
	case Transient:
		return "transient"
	case UnknownOutcome:
		return "unknown_outcome"
	case Duplicate:
		return "duplicate"
	default:
		return "permanent"
	}
}

// Classifier maps an implementation's error to a Class.
type Classifier func(error) Class

// Retry policy defaults.
const (
	DefaultMaxAttempts      = 3
	DefaultInitialBackoff   = 100 * time.Millisecond
	DefaultMaxBackoff       = time.Second
	DefaultMinAttemptBudget = 500 * time.Millisecond
	DefaultJitter           = 0.2
)

// Retry repeats a store operation after Transient and UnknownOutcome errors, with
// exponential back-off and jitter, within the caller's deadline. It never starts an attempt
// unless the time left before the context deadline covers the back-off plus
// MinAttemptBudget, so with a short deadline it makes fewer than MaxAttempts attempts.
// The zero value uses the defaults above.
type Retry struct {
	MaxAttempts      int
	InitialBackoff   time.Duration
	MaxBackoff       time.Duration
	MinAttemptBudget time.Duration
	// Jitter is the fraction by which each back-off varies up or down, in (0, 1); other
	// values, zero included, mean DefaultJitter.
	Jitter float64
	Clock  clock.Clock
	// Rand returns a number in [0, 1); math/rand/v2 when nil.
	Rand func() float64
	// OnRetry, when set, is called before each repeated attempt (for metrics).
	OnRetry func(attempt int, class Class, err error)
}

func (r Retry) withDefaults() Retry {
	if r.MaxAttempts < 1 {
		r.MaxAttempts = DefaultMaxAttempts
	}
	if r.InitialBackoff <= 0 {
		r.InitialBackoff = DefaultInitialBackoff
	}
	if r.MaxBackoff < r.InitialBackoff {
		r.MaxBackoff = max(DefaultMaxBackoff, r.InitialBackoff)
	}
	if r.MinAttemptBudget <= 0 {
		r.MinAttemptBudget = DefaultMinAttemptBudget
	}
	if r.Jitter <= 0 || r.Jitter >= 1 {
		r.Jitter = DefaultJitter
	}
	if r.Clock == nil {
		r.Clock = clock.Real{}
	}
	if r.Rand == nil {
		r.Rand = rand.Float64
	}
	return r
}

// Do runs op until it succeeds, fails with an error that is neither Transient nor
// UnknownOutcome, MaxAttempts is reached, the context ends, or too little time is left. It
// returns the number of attempts made and the last error (nil on success).
func (r Retry) Do(ctx context.Context, classify Classifier, op func(context.Context) error) (attempts int, err error) {
	r = r.withDefaults()
	backoff := r.InitialBackoff
	for attempts = 1; ; attempts++ {
		if err = op(ctx); err == nil {
			return attempts, nil
		}
		class := classify(err)
		if class != Transient && class != UnknownOutcome {
			return attempts, err
		}
		if attempts >= r.MaxAttempts || ctx.Err() != nil {
			return attempts, err
		}
		wait := r.jittered(backoff)
		if deadline, ok := ctx.Deadline(); ok && deadline.Sub(r.Clock.Now()) < wait+r.MinAttemptBudget {
			return attempts, err
		}
		if r.OnRetry != nil {
			r.OnRetry(attempts+1, class, err)
		}
		select {
		case <-ctx.Done():
			return attempts, err
		case <-r.Clock.After(wait):
		}
		backoff = min(2*backoff, r.MaxBackoff)
	}
}

// jittered spreads d by ±Jitter.
func (r Retry) jittered(d time.Duration) time.Duration {
	f := 1 + r.Jitter*(2*r.Rand()-1)
	return time.Duration(float64(d) * f)
}
