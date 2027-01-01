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

package config

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// A node's own raft.shard_id is the system group's: it must sit below the
// user range, whose IDs the cluster issues to databases. A node configured
// into the user range could run its system group on an ID a database holds.
func TestValidate_RaftShardIDBelowTheUserRange(t *testing.T) {
	for _, id := range []uint64{shard.UserMin, shard.UserMin + 1} {
		cfg := validConfig()
		cfg.Raft.ShardID = id
		err := cfg.Validate()
		var ve *ValidationError
		if !errors.As(err, &ve) || ve.Field != "raft.shard_id" {
			t.Fatalf("raft.shard_id %d = %v, want a ValidationError on raft.shard_id", id, err)
		}
	}
	cfg := validConfig()
	cfg.Raft.ShardID = shard.UserMin - 1
	if err := cfg.Validate(); err != nil {
		t.Fatalf("raft.shard_id %d: %v", shard.UserMin-1, err)
	}
}
