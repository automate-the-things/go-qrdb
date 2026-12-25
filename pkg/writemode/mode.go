// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
