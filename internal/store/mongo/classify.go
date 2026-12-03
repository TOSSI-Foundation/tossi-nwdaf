// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package mongo is the MongoDB implementation of store.Store. This file classifies driver
// errors for store.Retry.
package mongo

import (
	"context"
	"errors"
	"slices"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// notAppliedCodes are server error codes of the primary check a node makes before it
// runs an operation, so the operation was certainly not applied and repeating it is safe.
var notAppliedCodes = []int{
	10107, // NotWritablePrimary
	13435, // NotPrimaryNoSecondaryOk
	13436, // NotPrimaryOrSecondary
}

// unknownOutcomeCodes are server error codes that can interrupt an operation after it
// started, or report that a write could not be confirmed: the write may have landed.
// HostUnreachable and HostNotFound are here too: they come from a node's own outgoing
// connections, which do not prove that the operation had not started.
var unknownOutcomeCodes = []int{
	6,     // HostUnreachable
	7,     // HostNotFound
	50,    // MaxTimeMSExpired
	64,    // WriteConcernTimeout
	89,    // NetworkTimeout
	91,    // ShutdownInProgress
	189,   // PrimarySteppedDown
	262,   // ExceededTimeLimit
	9001,  // SocketException
	11600, // InterruptedAtShutdown
	11602, // InterruptedDueToReplStateChange
}

// retryablePoolError is the driver's x/mongo/driver.RetryablePoolError. Its only
// implementation, the unexported poolClearedError, is returned when a connection cannot
// be checked out of a pool that was cleared, so the operation was never sent. The driver
// repeats it once itself and, if a previous attempt failed, returns that attempt's error
// instead; it carries no error label.
type retryablePoolError interface{ Retryable() bool }

// unknownOutcomeLabels are error labels the server or the driver attach to errors that
// are worth repeating; for a write they do not say whether it was applied.
var unknownOutcomeLabels = []string{"RetryableWriteError", "TransientTransactionError", "NetworkError"}

// Classify maps a driver error to a store.Class.
//
// It is conservative: whenever an error does not prove that a write was not applied, it
// returns UnknownOutcome rather than Transient. Server selection failures are reported by
// the driver as timeouts and are therefore UnknownOutcome too, although nothing was sent;
// the store repeats both classes the same way, with read-back.
func Classify(err error) store.Class {
	switch {
	case err == nil:
		return store.Permanent
	case mongodriver.IsDuplicateKeyError(err):
		return store.Duplicate
	case errors.Is(err, mongodriver.ErrClientDisconnected):
		return store.Permanent
	case errors.Is(err, context.Canceled):
		// Cancelled by the caller: the request may already have been sent.
		return store.UnknownOutcome
	}

	var we mongodriver.WriteException
	if errors.As(err, &we) && we.WriteConcernError != nil {
		// Applied on the primary, but not acknowledged by enough members.
		return store.UnknownOutcome
	}
	var pe retryablePoolError
	if hasCode(err, notAppliedCodes) || errors.As(err, &pe) && pe.Retryable() {
		return store.Transient
	}
	if mongodriver.IsTimeout(err) || mongodriver.IsNetworkError(err) || hasCode(err, unknownOutcomeCodes) {
		return store.UnknownOutcome
	}
	var le mongodriver.LabeledError
	if errors.As(err, &le) && slices.ContainsFunc(unknownOutcomeLabels, le.HasErrorLabel) {
		return store.UnknownOutcome
	}
	return store.Permanent
}

func hasCode(err error, codes []int) bool {
	var se mongodriver.ServerError
	if !errors.As(err, &se) {
		return false
	}
	return slices.ContainsFunc(codes, se.HasErrorCode)
}
