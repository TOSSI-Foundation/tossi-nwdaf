// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package problem builds and writes the ProblemDetails error bodies of TS 29.571, with
// the causes of TS 29.500 Table 5.2.7.2-1 and TS 29.520 §5.1.7 / §5.2.7.
package problem

import (
	"encoding/json"
	"net/http"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/gin-gonic/gin"
)

// ContentType is the media type of every error body (TS 29.500 §5.2.7.1).
const ContentType = "application/problem+json"

// Protocol and application error causes common to SBI APIs (TS 29.500 Table 5.2.7.2-1).
const (
	InvalidAPI                     = "INVALID_API"
	InvalidMsgFormat               = "INVALID_MSG_FORMAT"
	InvalidQueryParam              = "INVALID_QUERY_PARAM"
	MandatoryQueryParamIncorrect   = "MANDATORY_QUERY_PARAM_INCORRECT"
	OptionalQueryParamIncorrect    = "OPTIONAL_QUERY_PARAM_INCORRECT"
	MandatoryQueryParamMissing     = "MANDATORY_QUERY_PARAM_MISSING"
	MandatoryIEIncorrect           = "MANDATORY_IE_INCORRECT"
	OptionalIEIncorrect            = "OPTIONAL_IE_INCORRECT"
	MandatoryIEMissing             = "MANDATORY_IE_MISSING"
	UnspecifiedMsgFailure          = "UNSPECIFIED_MSG_FAILURE"
	ModificationNotAllowed         = "MODIFICATION_NOT_ALLOWED"
	SubscriptionNotFound           = "SUBSCRIPTION_NOT_FOUND"
	ResourceURIStructureNotFound   = "RESOURCE_URI_STRUCTURE_NOT_FOUND"
	IncorrectLength                = "INCORRECT_LENGTH"
	MaxJSONSizeExceeded            = "MAX_JSON_SIZE_EXCEEDED"
	InsufficientResources          = "INSUFFICIENT_RESOURCES"
	UnspecifiedNFFailure           = "UNSPECIFIED_NF_FAILURE"
	SystemFailure                  = "SYSTEM_FAILURE"
	NFCongestion                   = "NF_CONGESTION"
	ResourceContextNotFoundInNotif = "RESOURCE_CONTEXT_NOT_FOUND"
)

// NWDAF application errors (TS 29.520 Table 5.1.7.3-1, NwdafFailureCode).
const (
	BothStatPredNotAllowed  = "BOTH_STAT_PRED_NOT_ALLOWED"
	PredictionNotAllowed    = "PREDICTION_NOT_ALLOWED"
	UserConsentNotGranted   = "USER_CONSENT_NOT_GRANTED"
	UnavailableData         = "UNAVAILABLE_DATA"
	NoRoamingSupport        = "NO_ROAMING_SUPPORT"
	UeAggregationNotAllowed = "UE_AGGREGATION_NOT_ALLOWED"
)

// Param describes one offending parameter or attribute (TS 29.571 InvalidParam).
// For body attributes the name is a JSON pointer such as "/eventSubscriptions/0/event".
func Param(name, reason string) gen.InvalidParam {
	p := gen.InvalidParam{Param: name}
	if reason != "" {
		p.Reason = &reason
	}
	return p
}

// New builds a ProblemDetails. cause may be empty: TS 29.500 §5.2.7.2 does not require
// one for 405 and 501, whose status code already says enough.
func New(status int, cause, detail string, params ...gen.InvalidParam) *gen.ProblemDetails {
	title := http.StatusText(status)
	pd := &gen.ProblemDetails{Status: &status, Title: &title}
	if cause != "" {
		pd.Cause = &cause
	}
	if detail != "" {
		pd.Detail = &detail
	}
	if len(params) > 0 {
		pd.InvalidParams = &params
	}
	return pd
}

// Write sends pd with its status code and the problem+json media type.
func Write(w http.ResponseWriter, pd *gen.ProblemDetails) {
	status := http.StatusInternalServerError
	if pd.Status != nil {
		status = *pd.Status
	}
	body, err := json.Marshal(pd)
	if err != nil {
		logger.SbiLog.Errorw("Problem details could not be encoded", "error", err)
		body = []byte(`{"status":500,"cause":"` + SystemFailure + `"}`)
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", ContentType)
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		logger.SbiLog.Debugw("Write ProblemDetails", "problem_details", err)
	}
}

// Abort writes pd and stops the gin handler chain.
func Abort(c *gin.Context, pd *gen.ProblemDetails) {
	Write(c.Writer, pd)
	c.Abort()
}
