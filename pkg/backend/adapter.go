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

// Package backend provides a direct storage backend that implements the
// service.Host interface without Raft consensus. This enables QRDB to
// operate in memory, file, or direct PebbleDB modes where distributed
// consensus is not required.
package backend

import (
	"context"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// SMAdapter is the minimal interface that a state machine must implement
// to be used with LocalBackend. Both store.PebbleStateMachine and
// SimpleStateMachine satisfy this interface via structural typing.
type SMAdapter interface {
	// Update applies a batch of entries to the state machine.
	Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error

	// Lookup performs a read query against the state machine.
	Lookup(ctx context.Context, query interface{}) (interface{}, error)

	// Close releases all resources held by the state machine.
	Close(ctx context.Context) error
}
