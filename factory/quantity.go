// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import "github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/kubemetrics"

// ParseQuantity parses a Kubernetes quantity ("500m", "1Gi"), as the resource metrics do.
func ParseQuantity(s string) (float64, error) { return kubemetrics.ParseQuantity(s) }
