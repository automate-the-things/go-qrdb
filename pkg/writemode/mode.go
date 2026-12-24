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
// Three modes are supported:
//   - Sync: waits for quorum commit (strongest durability).
//   - WALDurable: waits only for local WAL persistence (lower latency).
//   - Batched: collects writes and proposes as a single Raft entry (amortized cost).
package writemode

import (
	qcwritemode "github.com/jeremyhahn/go-quicraft/pkg/writemode"
)

// Mode represents the durability guarantee level for write operations.
type Mode = qcwritemode.Mode

// Write mode constants.
const (
	// Sync waits for the write to be replicated to a quorum and committed.
	// Strongest durability (~10-30ms per write). Uses Host.SyncPropose().
	Sync = qcwritemode.Sync

	// WALDurable waits only for local WAL persistence.
	// Faster (~1-2ms) but risks data loss if leader crashes before replication.
	// Uses Host.Propose() + RequestState.CommittedC().
	WALDurable = qcwritemode.WALDurable

	// Batched collects writes and proposes as a single Raft entry.
	// Same durability as Sync but amortized cost (~0.1-0.3ms per op).
	// Uses batch.Aggregator.Submit().
	Batched = qcwritemode.Batched
)

// FromString parses a Mode from its string representation.
// An empty string defaults to Sync. The following aliases are accepted:
//   - "wal" and "async" for WALDurable
//   - "batch" for Batched
func FromString(s string) (Mode, error) {
	return qcwritemode.FromString(s)
}
