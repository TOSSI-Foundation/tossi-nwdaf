// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package hand

import "encoding/json"

// TS 29.571 common data types.

type PlmnId struct {
	Mcc string `json:"mcc"`
	Mnc string `json:"mnc"`
}

type Snssai struct {
	Sst int    `json:"sst"`
	Sd  string `json:"sd,omitempty"`
}

type InvalidParam struct {
	Param  string `json:"param"`
	Reason string `json:"reason,omitempty"`
}

// ProblemDetails is the error body of every SBI API (TS 29.571, TS 29.500 §5.2.7).
type ProblemDetails struct {
	Type              string         `json:"type,omitempty"`
	Title             string         `json:"title,omitempty"`
	Status            int            `json:"status,omitempty"`
	Detail            string         `json:"detail,omitempty"`
	Instance          string         `json:"instance,omitempty"`
	Cause             string         `json:"cause,omitempty"`
	InvalidParams     []InvalidParam `json:"invalidParams,omitempty"`
	SupportedFeatures string         `json:"supportedFeatures,omitempty"`
}

// PatchOperation values of PatchItem.op (RFC 6902 subset used by 3GPP).
type PatchOperation string

const (
	PatchAdd     PatchOperation = "add"
	PatchRemove  PatchOperation = "remove"
	PatchReplace PatchOperation = "replace"
)

// PatchItem is one JSON Patch instruction (TS 29.571 PatchItem).
type PatchItem struct {
	Op    PatchOperation  `json:"op"`
	Path  string          `json:"path"`
	From  string          `json:"from,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
}
