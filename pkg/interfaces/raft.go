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

package interfaces

import "context"

// RaftNode defines the minimal interface for Raft consensus operations
// needed by service implementations. The concrete implementation is
// provided by the application layer (e.g., qrdb's RaftNode).
type RaftNode interface {
	// SyncPropose proposes data to the specified Raft shard and waits
	// for consensus. Returns the result and any error.
	SyncPropose(ctx context.Context, shardID uint64, data []byte) (interface{}, error)
}
