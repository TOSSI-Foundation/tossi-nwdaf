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
	app.Commands = []*cli.Command{exportHistoryCommand(), modelStateCommand()}
	return app
}

func main() {
	logger.AppLog.Infoln("nwdaf", version)
	// SIGTERM (Kubernetes) and SIGINT start the graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := newApp().Run(ctx, os.Args); err != nil {
		logger.AppLog.Errorf("NWDAF run error: %v", err)
		os.Exit(1)
	}
}

func action(ctx context.Context, c *cli.Command) error {
	if err := NWDAF.Initialize(ctx, c); err != nil {
		logger.CfgLog.Errorf("%+v", err)
		return fmt.Errorf("failed to initialize")
	}
	return NWDAF.Run(ctx, version)
}
