// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package service wires the NWDAF together, following the TossiCore pattern
// (omec-project/amf/service): Initialize loads the configuration and log levels,
// Run serves the network function until it is told to stop.
package service

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/TOSSI-Foundation/tossi-nwdaf/factory"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/urfave/cli/v3"
)

type NWDAF struct{}

var nwdafCli = []cli.Flag{
	&cli.StringFlag{
		Name:  "cfg",
		Usage: "nwdaf config file (required)",
	},
}

func (*NWDAF) GetCliCmd() []cli.Flag {
	return nwdafCli
}

// Initialize loads and validates the configuration file named by -cfg and applies
// the log levels it sets.
func (*NWDAF) Initialize(_ context.Context, c *cli.Command) error {
	// Not Required on the flag: that would also be enforced for the subcommands.
	if c.String("cfg") == "" {
		return errors.New("-cfg <nwdaf_config_file.yaml> is required")
	}
	absPath, err := filepath.Abs(c.String("cfg"))
	if err != nil {
		return err
	}
	if err = factory.InitConfigFactory(absPath); err != nil {
		return err
	}
	setLogLevel(factory.NwdafConfig.Logger)
	factory.LogEffective(&factory.NwdafConfig)
	return nil
}

func setLogLevel(cfg *utilLogger.Logger) {
	if cfg == nil {
		logger.InitLog.Warnln("NWDAF config without log level setting")
		return
	}
	utilLogger.ApplyLogSetting("NWDAF", cfg.NWDAF, logger.InitLog, logger.SetLogLevel)
	utilLogger.ApplyLogSetting("Util", cfg.Util, utilLogger.UtilLog, utilLogger.SetLogLevel)
}

// Run serves until ctx is cancelled, then shuts down gracefully. It registers with the
// NRF once the SBI listener is up, and starts data collection once the NWDAF is ready.
func (*NWDAF) Run(ctx context.Context, version string) error {
	rt, err := NewRuntime(factory.NwdafConfig.Configuration, version)
	if err != nil {
		return err
	}
	return rt.Run(ctx)
}
