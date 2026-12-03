// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package logger provides the NWDAF's zap loggers, one per category, with the same
// encoder settings as the TossiCore network functions (e.g. tossi-amf/logger).
package logger

import (
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	log         *zap.Logger
	atomicLevel zap.AtomicLevel

	AppLog       *zap.SugaredLogger
	InitLog      *zap.SugaredLogger
	CfgLog       *zap.SugaredLogger
	ContextLog   *zap.SugaredLogger
	SbiLog       *zap.SugaredLogger
	GinLog       *zap.SugaredLogger
	NrfLog       *zap.SugaredLogger
	ConsumerLog  *zap.SugaredLogger
	CallbackLog  *zap.SugaredLogger
	EeLog        *zap.SugaredLogger
	ProducerLog  *zap.SugaredLogger
	DbLog        *zap.SugaredLogger
	TelemetryLog *zap.SugaredLogger
)

func init() {
	atomicLevel = zap.NewAtomicLevelAt(zap.InfoLevel)
	log = tossilog.NewTossiLogger(atomicLevel)

	category := func(name string) *zap.SugaredLogger {
		return log.Sugar().With("component", "NWDAF", "category", name)
	}
	AppLog = category("App")
	InitLog = category("Init")
	CfgLog = category("CFG")
	ContextLog = category("Context")
	SbiLog = category("SBI")
	GinLog = category("GIN")
	NrfLog = category("NRF")
	ConsumerLog = category("Consumer")
	CallbackLog = category("Callback")
	EeLog = category("EventExposure")
	ProducerLog = category("Producer")
	DbLog = category("DB")
	TelemetryLog = category("Telemetry")
}

// SetLogLevel sets the level of every NWDAF logger (panic|fatal|error|warn|info|debug).
func SetLogLevel(level zapcore.Level) {
	CfgLog.Infow("Log level set", "level", level)
	atomicLevel.SetLevel(level)
}
