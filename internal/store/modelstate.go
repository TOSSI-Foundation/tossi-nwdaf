// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"context"
	"fmt"
	"regexp"
	"time"
)

// Model states (mlmodel lifecycle). One record per artefact
// (SHA-256): what this AnLF decided about it, and the operator's requests. Aggregates only: a key
// names an analytics, an NF type, slice or tracking area and a value; nothing of a UE.
const (
	// ModelSuspended: the AnLF's own evidence showed it untrustworthy; it does not serve, it is
	// evaluated in shadow; only an operator approval with fresh evidence reinstates it.
	ModelSuspended = "SUSPENDED"
	// ModelRevoked: revoked by the MTLF or the operator, or invalid: never used again.
	ModelRevoked = "REVOKED"
	// ModelReinstated: an operator-approved reinstatement took effect (fresh shadow evidence).
	ModelReinstated = "REINSTATED"
	// ModelReinstateApproved: the operator approves the reinstatement of a suspended artefact;
	// the AnLF reinstates it only when its fresh shadow evidence also allows it.
	ModelReinstateApproved = "REINSTATE_APPROVED"
	// ModelShadowRequested: the operator asks the AnLF to fetch the artefact from its MTLF and
	// evaluate it in shadow (a candidate the MTLF validated but did not promote).
	ModelShadowRequested = "SHADOW_REQUESTED"
)

// ModelState is one artefact's lifecycle record.
type ModelState struct {
	SHA256  string // the artefact's SHA-256 (64 lower-case hex)
	Key     string // model key
	ModelID string
	State   string
	Reason  string
	At      time.Time
	By      string // "anlf", "mtlf", or the operator's name
}

// ModelStateID is a record's identity: one record per artefact for this AnLF's (and the MTLF's)
// decisions, and a separate one for the operator's requests, so that neither overwrites the
// other.
func ModelStateID(s ModelState) string {
	if s.By == "anlf" || s.By == "mtlf" {
		return s.SHA256 + "|anlf"
	}
	return s.SHA256 + "|operator"
}

// ModelStates keeps the model states (collection ml_model_states).
type ModelStates interface {
	Put(ctx context.Context, s ModelState) error
	All(ctx context.Context) ([]ModelState, error)
}

var (
	sha256Hex  = regexp.MustCompile(`^[0-9a-f]{64}$`)
	stateActor = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$`)
)

// ValidateModelState checks a record before it is stored.
func ValidateModelState(s ModelState) error {
	switch {
	case !sha256Hex.MatchString(s.SHA256):
		return fmt.Errorf("%w: model state sha256 %q", ErrInvalid, s.SHA256)
	case !accuracyKey.MatchString(s.Key):
		return fmt.Errorf("%w: model state key %q", ErrInvalid, s.Key)
	case s.ModelID != "" && (!accuracyModel.MatchString(s.ModelID) || ueIdentityLike.MatchString(s.ModelID)):
		return fmt.Errorf("%w: model state model ID %q", ErrInvalid, s.ModelID)
	case !stateActor.MatchString(s.By) || ueIdentityLike.MatchString(s.By):
		return fmt.Errorf("%w: model state actor %q", ErrInvalid, s.By)
	case len(s.Reason) > 512 || ueIdentityLike.MatchString(s.Reason):
		return fmt.Errorf("%w: model state reason", ErrInvalid)
	}
	switch s.State {
	case ModelSuspended, ModelRevoked, ModelReinstated, ModelReinstateApproved, ModelShadowRequested:
		return nil
	}
	return fmt.Errorf("%w: model state %q", ErrInvalid, s.State)
}
