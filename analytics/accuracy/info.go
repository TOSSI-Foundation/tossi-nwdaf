// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package accuracy

import (
	"math"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
)

// The analytics accuracy information of TS 29.520 (feature AnalyticsAccuracy: 47 in
// Nnwdaf_EventsSubscription, 36 in Nnwdaf_AnalyticsInfo). The NWDAF containing the AnLF checks
// the accuracy of the predictions it provided against the later statistics (Monitor); how a
// prediction is judged correct is left to the implementation (Table 5.1.6.2.89-1 NOTE). The
// accuracy of an output pools the evaluated predictions of every model it used.

// Tallier is the accuracy source (Monitor implements it).
type Tallier interface {
	Tally(refs []analytics.ModelRef, from, to time.Time) (evaluated, correct int)
}

// CheckReq validates an AccuracyReq. info is true for Nnwdaf_AnalyticsInfo, where only accuTimeWin
// and minNum apply (TS 29.520 clause 5.2.6, NOTE 21 of the EventFilter table). Updated analytics (updatedAnaFlg,
// correctionInterval) are not provided: asked for, they are refused, not ignored. The params are
// relative to the AccuracyReq.
func CheckReq(r *gen.AccuracyReq, info bool) []gen.InvalidParam {
	var bad []gen.InvalidParam
	if r == nil {
		return nil
	}
	if r.AccuTimeWin != nil && !r.AccuTimeWin.StartTime.Before(r.AccuTimeWin.StopTime) {
		bad = append(bad, problem.Param("accuTimeWin", "startTime must be before stopTime"))
	}
	if info {
		if r.AccuPeriod != nil || r.AccuDevThr != nil || r.UpdatedAnaFlg != nil || r.CorrectionInterval != nil {
			bad = append(bad, problem.Param("", "only accuTimeWin and minNum apply to Nnwdaf_AnalyticsInfo"))
		}
		return bad
	}
	if r.AccuDevThr != nil && *r.AccuDevThr > 100 {
		bad = append(bad, problem.Param("accuDevThr", "must be between 0 and 100"))
	}
	if r.AccuPeriod != nil && *r.AccuPeriod <= 0 {
		bad = append(bad, problem.Param("accuPeriod", "must be positive"))
	}
	if r.UpdatedAnaFlg != nil && *r.UpdatedAnaFlg {
		bad = append(bad, problem.Param("updatedAnaFlg", "updated analytics are not provided by this NWDAF"))
	}
	if r.CorrectionInterval != nil {
		bad = append(bad, problem.Param("correctionInterval", "updated analytics are not provided by this NWDAF"))
	}
	return bad
}

// AccuracyInfo is the accuracy information of an output that used the models refs: accuracyVal is the
// percentage of correct predictions among the evaluated ones (accuSampleNbr), within accuTimeWin
// when given. With fewer than minNum (at least 1) evaluated predictions the accuracy is not
// known yet and AccuracyInfo returns nil: an accuracy of 0 would claim the opposite. anaAccuInd is MEET
// when accuDevThr is given and accuracyVal reaches it, NOT_MEET when below.
func AccuracyInfo(t Tallier, refs []analytics.ModelRef, r *gen.AccuracyReq) *gen.AccuracyInfo {
	if t == nil || r == nil || len(refs) == 0 {
		return nil
	}
	var from, to time.Time
	if r.AccuTimeWin != nil {
		from, to = r.AccuTimeWin.StartTime, r.AccuTimeWin.StopTime
	}
	n, c := t.Tally(refs, from, to)
	minNum := 1
	if r.MinNum != nil && *r.MinNum > 1 {
		minNum = *r.MinNum
	}
	if n < minNum {
		return nil
	}
	val := int(math.Round(100 * float64(c) / float64(n)))
	samples := n
	info := &gen.AccuracyInfo{AccuracyVal: val, AccuSampleNbr: &samples}
	if r.AccuDevThr != nil {
		ind := gen.MEET
		if val < *r.AccuDevThr {
			ind = gen.NOTMEET
		}
		info.AnaAccuInd = &ind
	}
	return info
}
