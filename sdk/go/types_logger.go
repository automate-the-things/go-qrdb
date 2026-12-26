// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package sdk

import (
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
)

// LogConfig holds configuration for the structured logger.
type LogConfig = logger.LogConfig

// ConcreteLogger is the concrete structured logger implementation.
// Use this when a concrete type (not the Logger interface) is required.
type ConcreteLogger = logger.Logger

// InvalidLogLevelError is returned when an unsupported log level is specified.
type InvalidLogLevelError = logger.InvalidLogLevelError

// NewLogger creates a new Logger with the given configuration.
var NewLogger = logger.New

// NewLoggerAdapter wraps a concrete *logger.Logger as an interfaces.Logger.
var NewLoggerAdapter = logger.NewAdapter

// NewLoggerWithHandler creates a Logger that emits through a caller-supplied
// slog.Handler — the injection seam for custom sinks (test writers,
// multi-handler fan-outs, JSON-line stores). Output/Format/File in the
// config are ignored; the handler owns rendering.
var NewLoggerWithHandler = logger.NewWithHandler

// NilLoggerHandlerError is returned by NewLoggerWithHandler for a nil handler.
type NilLoggerHandlerError = logger.NilHandlerError

// DefaultLogConfig returns a LogConfig with sensible defaults applied.
var DefaultLogConfig = logger.Default

// ContextWithLogger returns a context with the given logger attached.
// Retrieve it with LoggerFromContext. A nil context is treated as
// context.Background().
var ContextWithLogger = logger.WithContext

// LoggerFromContext retrieves the logger stored in a context.
// If no logger is found, a default logger is returned.
var LoggerFromContext = logger.FromContext

// Log level constants for use outside the logger package.
const (
	LevelTrace = slog.Level(-8)
	LevelFatal = slog.Level(12)
	LevelPanic = slog.Level(16)
)
