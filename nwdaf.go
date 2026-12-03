// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Command nwdaf is the TossiCore Network Data Analytics Function.
//
// Usage, as for the other TossiCore network functions: nwdaf -cfg <nwdafcfg.yaml>
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/TOSSI-Foundation/tossi-nwdaf/service"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/urfave/cli/v3"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

var NWDAF = &service.NWDAF{}

func newApp() *cli.Command {
	app := &cli.Command{}
	app.Name = "nwdaf"
	app.Usage = "Network Data Analytics Function"
	app.UsageText = "nwdaf -cfg <nwdaf_config_file.yaml>"
	app.Version = version
	app.Action = action
	app.Flags = NWDAF.GetCliCmd()
	return app
}

func main() {
	tossilog.LogStart(logger.AppLog, "NWDAF")
	// SIGTERM (Kubernetes) and SIGINT start the graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := newApp().Run(ctx, os.Args); err != nil {
		logger.AppLog.Errorw("NWDAF stopped with an error", "error", err)
		os.Exit(1)
	}
}

func action(ctx context.Context, c *cli.Command) error {
	if err := NWDAF.Initialize(ctx, c); err != nil {
		logger.CfgLog.Errorw("Initialization failed", "error", err)
		return fmt.Errorf("failed to initialize")
	}
	tossilog.StartStatus(logger.AppLog, "NWDAF", nil)
	return NWDAF.Run(ctx, version)
}
