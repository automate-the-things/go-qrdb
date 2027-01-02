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

// Package shardconfig turns the per-shard settings of the "raft" section into
// the go-quicraft configuration of a shard. The system shard and every tenant
// shard, on the daemon and on an embedded node, take the settings from here,
// so a setting an operator makes holds for all of them.
package shardconfig

import (
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// FromRaft returns a shard configuration that carries raft's per-shard
// settings: snapshot_entries, compaction_overhead, max_in_mem_log_size,
// lease_read and check_quorum. Zero takes go-quicraft's default for the
// first three; an unset lease_read or check_quorum is on.
//
// The caller adds what names the shard: its ID, replica, directory, members
// and election tuning. go-quicraft refuses a shard with lease_read on and
// check_quorum off when it starts.
func FromRaft(raft qrdbconfig.RaftConfig) quicraftconfig.Config {
	return quicraftconfig.Config{
		SnapshotEntries:    raft.SnapshotEntries,
		CompactionOverhead: raft.CompactionOverhead,
		MaxInMemLogSize:    raft.MaxInMemLogSize,
		LeaseRead:          raft.LeaseRead == nil || *raft.LeaseRead,
		CheckQuorum:        quicraftconfig.BoolPtr(raft.CheckQuorum == nil || *raft.CheckQuorum),
	}
}
