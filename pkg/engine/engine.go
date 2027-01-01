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

// Package engine provides store engine implementations that sit between the
// storage backends (memory, file, pebble) and the state machine layer. Engines
// handle binary wire protocol decoding, typed API dispatch, and subsystem
// integration (indexes, leases, watches, time-series). State machines wrap
// engines for Raft distributed consensus; local mode uses engines directly
// via the LocalBackend.
package engine

import (
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
)

// Engine is the store engine interface that both KV and MVCC engines implement.
// It extends backend.SMAdapter with an engine type identifier. State machines
// wrap engines for Raft; local mode uses engines directly via LocalBackend.
type Engine interface {
	backend.SMAdapter

	// Type returns the engine type identifier ("kv" or "mvcc").
	Type() string
}

// EntityRegisterer allows entity types to register their index definitions
// with an engine. Engines that implement this interface create storage-backed
// indexes automatically and maintain them atomically during Put/Delete.
type EntityRegisterer interface {
	RegisterEntityType(entityType string, indexes []EntityIndex) error
}
