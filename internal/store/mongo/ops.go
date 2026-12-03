// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"fmt"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// errNoMatch reports that a conditional write matched no document. It is not a driver
// error: the caller decides by reading back.
var errNoMatch = errors.New("no document matched")

// classifyWrite is Classify, with errNoMatch and errors already mapped to store errors
// treated as final.
func classifyWrite(err error) store.Class {
	if errors.Is(err, errNoMatch) {
		return store.Permanent
	}
	return Classify(err)
}

// runWrite runs attempt under the retry policy. uncertain reports whether any attempt
// failed in a way that leaves its outcome unknown (store.UnknownOutcome), so that the
// caller does not report "not applied" when it cannot prove it.
func (s *Store) runWrite(ctx context.Context, op string, attempt func(context.Context) error) (err error, uncertain bool) {
	r := s.opts.Retry
	r.OnRetry = func(_ int, c store.Class, _ error) {
		s.retried(op)
		if c == store.UnknownOutcome {
			uncertain = true
		}
	}
	_, err = r.Do(ctx, classifyWrite, func(ctx context.Context) error {
		if s.beforeWrite != nil {
			if e := s.beforeWrite(op); e != nil {
				return e
			}
		}
		e := attempt(ctx)
		if e == nil && s.afterWrite != nil {
			e = s.afterWrite(op)
		}
		return e
	})
	if err != nil && classifyWrite(err) == store.UnknownOutcome {
		uncertain = true
	}
	return err, uncertain
}

// readBack runs a read-back, honouring the test hook. It does not start once ctx has
// ended: the driver can still spend server-selection time on an expired context, which
// would overrun the caller's deadline; the caller then reports an unknown outcome.
func (s *Store) readBack(ctx context.Context, op string, read func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.beforeRead != nil {
		if err := s.beforeRead(op); err != nil {
			return err
		}
	}
	return read(ctx)
}

// writeFailure is the error for a write that did not succeed and whose read-back showed
// it was not applied, or could not be done (readErr non-nil).
func writeFailure(op string, err error, uncertain bool, readErr error) error {
	switch {
	case readErr != nil:
		return fmt.Errorf("%w: %s: %w (read-back: %w)", store.ErrUnknownOutcome, op, err, readErr)
	case uncertain:
		// Not visible to a majority read, but a write that timed out may still be
		// applied, or be applied and not yet majority-committed.
		return fmt.Errorf("%w: %s: %w", store.ErrUnknownOutcome, op, err)
	default:
		return readFailure(op, err)
	}
}

// readFailure maps a failed read, or a write that certainly did not run, to a store
// error.
func readFailure(op string, err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %s: %w", store.ErrUnavailable, op, err)
	case errors.Is(err, mongodriver.ErrClientDisconnected):
		return fmt.Errorf("%w: %s: %w", store.ErrUnavailable, op, err)
	}
	switch Classify(err) {
	case store.Transient, store.UnknownOutcome:
		return fmt.Errorf("%w: %s: %w", store.ErrUnavailable, op, err)
	default:
		return fmt.Errorf("mongo store: %s: %w", op, err)
	}
}

// classifyRead is Classify for reads: no document is a final answer.
func classifyRead(e error) store.Class {
	if errors.Is(e, mongodriver.ErrNoDocuments) {
		return store.Permanent
	}
	return Classify(e)
}

// readBackRetry is readBack under the retry policy. It returns the driver's error
// unmapped, for callers that choose the store error themselves.
func (s *Store) readBackRetry(ctx context.Context, op string, fn func(context.Context) error) error {
	_, err := s.readRetry(op).Do(ctx, classifyRead, func(ctx context.Context) error { return s.readBack(ctx, op, fn) })
	return err
}

// readRetry is the retry policy for a read, counting its retries.
func (s *Store) readRetry(op string) store.Retry {
	r := s.opts.Retry
	r.OnRetry = func(int, store.Class, error) { s.retried(op) }
	return r
}

// read runs a read under the retry policy and maps a final failure. ErrNoDocuments
// becomes store.ErrNotFound.
func (s *Store) read(ctx context.Context, op string, fn func(context.Context) error) error {
	_, err := s.readRetry(op).Do(ctx, classifyRead, fn)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, mongodriver.ErrNoDocuments):
		return fmt.Errorf("%w: %s", store.ErrNotFound, op)
	default:
		return readFailure(op, err)
	}
}
