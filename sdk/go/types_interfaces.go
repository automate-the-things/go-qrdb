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

import "github.com/jeremyhahn/go-qrdb/pkg/interfaces"

// ---------------------------------------------------------------------------
// Logger adapter
// ---------------------------------------------------------------------------

// Logger is the logging interface used throughout go-qrdb. Implementations
// adapt concrete loggers (slog, zerolog, etc.) to this interface.
type Logger = interfaces.Logger

// LogLevel identifies the severity of a log message.
type LogLevel = interfaces.LogLevel

// LogLevel constants.
const (
	LogLevelDebug = interfaces.LogLevelDebug
	LogLevelInfo  = interfaces.LogLevelInfo
	LogLevelWarn  = interfaces.LogLevelWarn
	LogLevelError = interfaces.LogLevelError
	LogLevelFatal = interfaces.LogLevelFatal
)

// ---------------------------------------------------------------------------
// HNSW vector index
// ---------------------------------------------------------------------------

// HNSWIndex is the interface for HNSW approximate nearest-neighbor indexes.
type HNSWIndex = interfaces.HNSWIndex

// HNSWSearchResult holds a single search result from an HNSW index.
type HNSWSearchResult = interfaces.HNSWSearchResult

// HNSWStats holds statistics about an HNSW index.
type HNSWStats = interfaces.HNSWStats

// HNSWIndexFactory creates HNSW index instances.
type HNSWIndexFactory = interfaces.HNSWIndexFactory

// HNSWConfig configures HNSW index parameters.
type HNSWConfig = interfaces.HNSWConfig

// DefaultHNSWConfig returns the default HNSW configuration.
var DefaultHNSWConfig = interfaces.DefaultHNSWConfig

// ---------------------------------------------------------------------------
// Raft node
// ---------------------------------------------------------------------------

// RaftNode is the interface for Raft consensus node operations.
type RaftNode = interfaces.RaftNode
