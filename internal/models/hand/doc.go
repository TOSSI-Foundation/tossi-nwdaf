// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package hand is the hand-written fallback for the 3GPP Rel-18 wire types.
//
// It covers only these messages: NRF management, discovery and status notification
// (TS 29.510), AMF and SMF event exposure (TS 29.518, TS 29.508), the Nnwdaf
// subscription resource (TS 29.520) and ProblemDetails (TS 29.571). Attribute names
// follow the Rel-18 OpenAPI files; everything else is our own code.
//
// Attributes this package does not model are dropped on decode. That is acceptable
// for requests the NWDAF builds itself and for reading the parts of responses it
// uses; callers that must keep a received document intact (for example raw
// notifications) store the original bytes instead.
//
// The contract tests (test/contract) decode the same documents with this package and
// with the generated one (internal/models/gen), which the production code uses.
package hand
