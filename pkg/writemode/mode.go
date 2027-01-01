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

// Package writemode re-exports write durability modes from go-quicraft.
//
// Applications should import this package rather than go-quicraft directly.
// Three modes are accepted: Sync, WALDurable and Batched. qrdb serves all three
// the same way: the write is proposed on its own through Raft and acknowledged
// once it is committed by a quorum and applied (a standalone node, which has no
// Raft, applies it directly). WALDurable and Batched are neither faster nor less
// durable than Sync.
package writemode

import (
	qcwritemode "github.com/jeremyhahn/go-quicraft/pkg/writemode"
)

// Mode represents the durability guarantee level for write operations.
type Mode = qcwritemode.Mode

// Write mode constants.
const (
	// Sync waits for the write to be replicated to a quorum and committed.
	// Uses Host.SyncPropose(). This is the default.
	Sync = qcwritemode.Sync

	// WALDurable is served exactly like Sync: it waits for the quorum commit,
	// not only for the local WAL.
	WALDurable = qcwritemode.WALDurable

	// Batched is served exactly like Sync: each write is its own proposal and
	// is not grouped with others. To group writes into one Raft entry, use
	// batch.Aggregator.
	Batched = qcwritemode.Batched
)

// FromString parses a Mode from its string representation.
// An empty string defaults to Sync. The following aliases are accepted:
//   - "wal" and "async" for WALDurable
//   - "batch" for Batched
func FromString(s string) (Mode, error) {
	return qcwritemode.FromString(s)
}
