// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"
)

// PendingPrediction is a prediction waiting for its validity period to end, to be judged by the
// accuracy monitor (analytics/accuracy), kept so that an NWDAF restart does not lose it.
// Aggregates only: the key and subject name an NF type, a slice or a tracking area (the history
// subjects), the values are forecast means and bounds; nothing of a UE.
type PendingPrediction struct {
	Key, Series, Value, Model  string
	Subject                    map[string]string
	Made, ValidStart, ValidEnd time.Time
	Mean, AvgLo, AvgHi         float64
	HasInterval                bool
	// Shadow: a shadow model's prediction, never served (it is judged for the lifecycle
	// evidence only, and kept out of the served metrics). Base is the baseline's prediction for
	// the same bins (the paired comparison); Resolution the step the value is served in.
	Shadow     bool
	Base       *PendingBase
	Resolution float64
}

// PendingBase is the baseline's prediction paired with a pending prediction.
type PendingBase struct {
	Model              string
	Mean, AvgLo, AvgHi float64
	HasInterval        bool
}

// PendingPredictions keeps the pending predictions.
type PendingPredictions interface {
	Put(ctx context.Context, ps []PendingPrediction) error
	Delete(ctx context.Context, ids []string) error
	All(ctx context.Context) ([]PendingPrediction, error)
}

// PendingID is the identity of a pending prediction: the same key, model and period are one
// prediction (the accuracy monitor de-duplicates them the same way).
func PendingID(key, model string, start, end time.Time) string {
	return key + "|" + model + "|" + strconv.FormatInt(start.Unix(), 10) + "|" + strconv.FormatInt(end.Unix(), 10)
}

// ID returns PendingID of p.
func (p PendingPrediction) ID() string { return PendingID(p.Key, p.Model, p.ValidStart, p.ValidEnd) }

// ValidatePendingPrediction checks that p names a model and subject of an aggregate series.
func ValidatePendingPrediction(p PendingPrediction) error {
	if _, ok := seriesSubjects[p.Series]; !ok {
		return fmt.Errorf("%w: pending prediction series %q", ErrInvalid, p.Series)
	}
	if !accuracyKey.MatchString(p.Key) {
		return fmt.Errorf("%w: pending prediction key %q", ErrInvalid, p.Key)
	}
	if !accuracyModel.MatchString(p.Model) || ueIdentityLike.MatchString(p.Model) {
		return fmt.Errorf("%w: pending prediction model %q", ErrInvalid, p.Model)
	}
	if !valueName.MatchString(p.Value) {
		return fmt.Errorf("%w: pending prediction value %q", ErrInvalid, p.Value)
	}
	if len(p.Subject) == 0 || len(p.Subject) > len(seriesSubjects[p.Series]) {
		return fmt.Errorf("%w: pending prediction subject %v", ErrInvalid, p.Subject)
	}
	for k, v := range p.Subject {
		pat, ok := subjectPatterns[k]
		if !ok || !pat.MatchString(v) {
			return fmt.Errorf("%w: pending prediction subject %s=%q", ErrInvalid, k, v)
		}
	}
	if p.Made.IsZero() || !p.ValidStart.Before(p.ValidEnd) {
		return fmt.Errorf("%w: pending prediction period %s..%s", ErrInvalid, p.ValidStart, p.ValidEnd)
	}
	vals := []float64{p.Mean, p.AvgLo, p.AvgHi, p.Resolution}
	if b := p.Base; b != nil {
		if !accuracyModel.MatchString(b.Model) || ueIdentityLike.MatchString(b.Model) {
			return fmt.Errorf("%w: pending prediction baseline model %q", ErrInvalid, b.Model)
		}
		vals = append(vals, b.Mean, b.AvgLo, b.AvgHi)
	}
	for _, v := range vals {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w: pending prediction value %v", ErrInvalid, v)
		}
	}
	if p.Resolution < 0 {
		return fmt.Errorf("%w: pending prediction resolution %v", ErrInvalid, p.Resolution)
	}
	return nil
}
