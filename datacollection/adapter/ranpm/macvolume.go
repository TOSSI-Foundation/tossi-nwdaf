// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package ranpm

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"go.yaml.in/yaml/v4"
)

// gnbMetricsConfig is the part of an OCUDU gNB YAML configuration the MAC volume needs.
type gnbMetricsConfig struct {
	Metrics struct {
		Periodicity struct {
			DUReportPeriod *int `yaml:"du_report_period"`
		} `yaml:"periodicity"`
	} `yaml:"metrics"`
}

// GNBReportPeriod reads metrics.periodicity.du_report_period (ms) from an OCUDU gNB YAML
// configuration. The key must be present: no default is assumed.
func GNBReportPeriod(content []byte) (time.Duration, error) {
	var c gnbMetricsConfig
	if err := yaml.NewDecoder(bytes.NewReader(content)).Decode(&c); err != nil {
		return 0, fmt.Errorf("ranpm: gNB configuration: %w", err)
	}
	p := c.Metrics.Periodicity.DUReportPeriod
	if p == nil {
		return 0, errors.New("ranpm: gNB configuration has no metrics.periodicity.du_report_period")
	}
	if *p <= 0 {
		return 0, fmt.Errorf("ranpm: gNB du_report_period %d ms", *p)
	}
	return time.Duration(*p) * time.Millisecond, nil
}

// MacVolumeConfig builds the MAC volume options from the explicit radio report period (ms, 0 when
// not given), the gNB configuration content (nil when not given) and the wall-clock max report
// gap (required). At least one period source is required; when both are given they must agree,
// so a mismatch cannot go unnoticed. The period reconstructs the volume; the gap only judges
// completeness: they are different quantities.
func MacVolumeConfig(periodMs int, gnbConfig []byte, maxGap time.Duration) (*MacVolumeOptions, error) {
	var fromCfg time.Duration
	if gnbConfig != nil {
		p, err := GNBReportPeriod(gnbConfig)
		if err != nil {
			return nil, err
		}
		fromCfg = p
	}
	explicit := time.Duration(periodMs) * time.Millisecond
	switch {
	case maxGap <= 0:
		return nil, errors.New("ranpm: --max-report-gap is required: the wall-clock report cadence measured on the radio in use")
	case periodMs < 0:
		return nil, fmt.Errorf("ranpm: report period %d ms", periodMs)
	case periodMs == 0 && gnbConfig == nil:
		return nil, errors.New("ranpm: the MAC volume needs the gNB report period (explicit or from the gNB configuration)")
	case periodMs > 0 && gnbConfig != nil && explicit != fromCfg:
		return nil, fmt.Errorf("ranpm: report period %s differs from the gNB configuration's du_report_period %s", explicit, fromCfg)
	}
	p := explicit
	if p == 0 {
		p = fromCfg
	}
	return &MacVolumeOptions{ReportPeriod: p, MaxReportGap: maxGap}, nil
}
