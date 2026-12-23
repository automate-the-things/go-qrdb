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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// User-range shard IDs are issued by the cluster to databases; an admin
// start of one would run a group the claimer may hand to another database.
// StartShard refuses one before touching the host. Below the user range it
// starts as before.
func TestAdminService_StartShard_RefusesUserRangeIDs(t *testing.T) {
	for _, id := range []uint64{shard.UserMin, shard.UserMin + 7} {
		host := &mockHost{}
		started := false
		host.startShardFn = func(map[uint64]string, bool, sm.CreateFunc, config.Config) error {
			started = true
			return nil
		}
		svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))
		err := svc.StartShard(context.Background(), &StartShardRequest{ShardID: id, ReplicaID: 1})
		var userRange *UserRangeShardError
		if !errors.As(err, &userRange) || userRange.ShardID != id {
			t.Fatalf("StartShard(%d) = %v, want *UserRangeShardError", id, err)
		}
		if userRange.Error() == "" {
			t.Fatal("empty error text")
		}
		if started {
			t.Fatalf("StartShard(%d) reached the host", id)
		}
	}

	host := &mockHost{}
	host.startShardFn = func(map[uint64]string, bool, sm.CreateFunc, config.Config) error { return nil }
	svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))
	if err := svc.StartShard(context.Background(), &StartShardRequest{ShardID: shard.UserMin - 1, ReplicaID: 1}); err != nil {
		t.Fatalf("StartShard below the user range: %v", err)
	}
}
