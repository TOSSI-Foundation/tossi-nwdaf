// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"time"
)

// AccuracyGroup is the recent evaluated predictions of one model key, model and horizon bucket
// (analytics/accuracy), kept so that a restart does not lose the confidence. Aggregates only: the
// key names an analytics, an NF type, slice or tracking area and a value; nothing of a UE.
type AccuracyGroup struct {
	Key      string // model key, e.g. "NF_LOAD/AMF/load_mean"
	Model    string // the model ID, or a baseline name
	Bucket   time.Duration
	Outcomes []AccuracyOutcome // oldest first
	Updated  time.Time
}

// AccuracyOutcome is one evaluated prediction.
type AccuracyOutcome struct {
	Correct bool
	AbsErr  float64
	// At is when the prediction was judged (zero for outcomes kept before it was recorded).
	At time.Time
	// Pair is the paired comparison with the baseline's prediction for the same period, when the
	// prediction was a model's (served or in shadow); nil for outcomes without one (the baseline's
	// own, and older records stored without one).
	Pair *AccuracyPair
}

// AccuracyPair compares a model's prediction with the baseline's for the same period: the
// interval scores (alpha 0.2, of the period mean against the averaged bounds) and the absolute
// errors of the served point values (as consumers receive them), model minus baseline; and
// whether the baseline's interval covered the observed mean.
type AccuracyPair struct {
	DIS, DAE    float64
	BaseCorrect bool
}

// Accuracy keeps the accuracy groups.
type Accuracy interface {
	Put(ctx context.Context, g AccuracyGroup) error
	All(ctx context.Context) ([]AccuracyGroup, error)
}

// MaxAccuracyOutcomes bounds a group.
const MaxAccuracyOutcomes = 1000

var (
	// A model key: analytics / subject / value; the subject is an NF type, an S-NSSAI key or a
	// tracking area key (the same values the history subjects allow).
	accuracyKey   = regexp.MustCompile(`^[A-Z][A-Z_]{1,31}/([A-Z][A-Z0-9_]{1,15}|[0-9]{1,3}(-[0-9a-f]{6})?|[0-9]{3}-[0-9]{2,3}-([0-9a-f]{4}|[0-9a-f]{6}))/[a-z][a-z0-9_]{0,31}$`)
	accuracyModel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_./:-]{0,127}$`)
	// What a UE identity in a model ID would look like: an identity prefix, a run of ten or more
	// digits (IMSI, MSISDN), or an IPv4 address.
	ueIdentityLike = regexp.MustCompile(`(?i)imsi|supi|suci|gpsi|msisdn|nai-|[0-9]{10}|[0-9]{1,3}(\.[0-9]{1,3}){3}`)
)

// ValidateAccuracyGroup checks that g names a model of an aggregate series and holds finite
// outcomes.
func ValidateAccuracyGroup(g AccuracyGroup) error {
	switch {
	case !accuracyKey.MatchString(g.Key):
		return fmt.Errorf("%w: accuracy key %q", ErrInvalid, g.Key)
	case !accuracyModel.MatchString(g.Model) || ueIdentityLike.MatchString(g.Model):
		return fmt.Errorf("%w: accuracy model %q", ErrInvalid, g.Model)
	case g.Bucket <= 0:
		return fmt.Errorf("%w: accuracy bucket %s", ErrInvalid, g.Bucket)
	case len(g.Outcomes) > MaxAccuracyOutcomes:
		return fmt.Errorf("%w: %d accuracy outcomes", ErrInvalid, len(g.Outcomes))
	}
	for _, o := range g.Outcomes {
		if math.IsNaN(o.AbsErr) || math.IsInf(o.AbsErr, 0) || o.AbsErr < 0 {
			return fmt.Errorf("%w: accuracy error %v", ErrInvalid, o.AbsErr)
		}
		if p := o.Pair; p != nil && (math.IsNaN(p.DIS) || math.IsInf(p.DIS, 0) || math.IsNaN(p.DAE) || math.IsInf(p.DAE, 0)) {
			return fmt.Errorf("%w: accuracy pair %v", ErrInvalid, *p)
		}
	}
	return nil
}

// AccuracyID is the identity of a group.
func AccuracyID(key, model string, bucket time.Duration) string {
	return key + "|" + model + "|" + bucket.String()
}
