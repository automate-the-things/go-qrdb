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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_PlatformBackupConsultsStrictShards: the node's backup
// service is given the strict-shard resolver over the node's own placement
// table and tenant service (DS-11434, #1576). A placement the tenant
// service cannot name is strict (the resolver fails closed), so a platform
// backup naming its shard is refused before any shard is read.
func TestBuildServices_PlatformBackupConsultsStrictShards(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	host := newLocalHost()
	defer func() { _ = host.Close() }()
	hub := watch.NewHub()
	defer hub.Close()

	node, err := lifecycle.BuildServices(ctx, lifecycle.Infra{Host: host, WatchHub: hub, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(ctx) }()
	if node.PlacementStore == nil {
		t.Fatal("the node built no placement table")
	}

	const shardID = 4242
	p := &placement.Placement{
		TenantID: "ghost", DatabaseID: "ledger", Database: "ledger", ShardID: shardID, DedicatedWAL: true,
		RF: 1, Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1"}},
	}
	if err := node.PlacementStore.Put(ctx, p); err != nil {
		t.Fatalf("placement Put: %v", err)
	}

	_, err = node.Backup.CreateBackup(ctx, service.BackupOptions{
		Destination: "/backups/platform", Encryption: service.EncryptionNone, ShardIDs: []uint64{shardID},
	})
	var refused *service.BackupStrictTenantError
	if !errors.As(err, &refused) {
		t.Fatalf("CreateBackup naming shard %d = %v, want *service.BackupStrictTenantError", shardID, err)
	}
	if refused.ShardID != shardID {
		t.Fatalf("refusal = %+v, want shard %d", refused, shardID)
	}
}
