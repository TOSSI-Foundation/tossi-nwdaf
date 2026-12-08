// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

//go:build !tfsa_vm_trust

package ueprivate

// vmTrustBuild is false in every ordinary build: a matching reconciliation never releases a
// window (reasonUnverified). Nothing at run time (configuration, environment, Helm value) changes it.
const vmTrustBuild = false
