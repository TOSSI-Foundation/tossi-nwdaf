// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

//go:build !tfsa_vm_recon_exp

package service

import (
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/sessionrecon"
	"github.com/TOSSI-Foundation/tossi-nwdaf/analytics/ueprivate"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// Ordinary builds: the reconciliation experiments are off (no per-SMF reconciliation, no
// producer-set check, no PastSkew). Nothing at run time turns them on.
const (
	reconExperiments               = false
	reconExpPastSkew time.Duration = 0
)

func reconTargetOf(f *ueprivate.Frequency) sessionrecon.Target { return frequencyTarget{f} }

func reportSMFProducers(*ueprivate.Frequency, func() []store.Subscription, time.Time) {}
