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

//go:build integration

package integration_test

// A platform (operator-keyed) backup on a running node never reads a strict
// tenant's shards (DS-11434, #1576): it leaves them out when it lists the
// node's shards and refuses a request that names one. The node is built by
// the production composer (sdk/go/node -> lifecycle.BuildServices), so the
// strict-shard resolver under test is the one a running node wires.

import (
	"context"
	"errors"
	"fmt"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

const (
	backupStrictTenant = "vault"
	backupOpenTenant   = "ledger"
)

func TestBackup_PlatformBackupLeavesStrictTenantShardsOut(t *testing.T) {
	modes := []struct {
		homeNodeMode
		isolation tenant.IsolationType
	}{
		{
			homeNodeMode: homeNodeMode{
				name:   "standalone",
				config: backupStrictNodeConfig,
				open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
					return qrdbnode.NewStandaloneNode(ctx, cfg, nil, homeNodeOptions()...)
				},
			},
			isolation: tenant.IsolationVolume,
		},
		{
			homeNodeMode: homeNodeMode{
				name:       "raft",
				raft:       true,
				passphrase: "backup-strict-shards-secret",
				config: func(t *testing.T) *qrdbconfig.Config {
					cfg := backupStrictNodeConfig(t)
					cfg.Seal.Strategy = string(seal.StrategyPassphrase)
					addr := fmt.Sprintf("127.0.0.1:%d", allocatePorts(t, 1)[0])
					cfg.Raft.ReplicaID = 1
					cfg.Raft.RaftAddress = addr
					cfg.Raft.ListenAddress = addr
					return cfg
				},
				open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
					members := map[uint64]string{1: cfg.Raft.RaftAddress}
					return qrdbnode.NewClusteredNode(ctx, cfg, members, nil, homeNodeOptions()...)
				},
			},
			isolation: tenant.IsolationRaft,
		},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			n := openHomeNode(t, mode.homeNodeMode, mode.config(t))
			svc := n.Services()
			pools, ok := n.BarrierRegistry().VolumeService()
			if !ok {
				t.Fatal("the node attached no volume catalog")
			}
			if _, err := pools.CreatePool(ctx, volume.CreatePoolRequest{Name: "default"}); err != nil {
				t.Fatalf("CreatePool: %v", err)
			}
			for _, id := range []string{backupOpenTenant, backupStrictTenant} {
				onboardHomeTenant(t, n, id, mode.isolation)
				writeHomeRecords(t, n, id)
			}
			shards := tenantPlacements(t, svc)
			t.Logf("placements by tenant: %v", shards)

			// Before the tightening neither tenant is strict: the listing
			// backup reads every shard the node serves.
			before, beforeErr := platformBackup(ctx, svc)

			if _, err := svc.Tenant.UpdateTenant(ctx, backupStrictTenant, tenant.TenantPatch{
				IsolationPolicy: tenant.TenantIsolationPolicyStrict,
			}); err != nil {
				t.Fatalf("UpdateTenant(%s, strict): %v", backupStrictTenant, err)
			}

			strict := shards[backupStrictTenant]
			if mode.raft && len(strict) == 0 {
				t.Fatalf("the strict tenant has no placed shard; the test cannot fail (placements %v)", shards)
			}
			// Named: refused before any shard is read, in either mode.
			for _, shardID := range strict {
				_, err := svc.Backup.CreateBackup(ctx, service.BackupOptions{
					Destination: "/backups/platform", Encryption: service.EncryptionNone, ShardIDs: []uint64{shardID},
				})
				var refused *service.StrictTenantShardBackupError
				if !errors.As(err, &refused) {
					t.Fatalf("backup naming strict shard %d = %v, want *service.StrictTenantShardBackupError", shardID, err)
				}
				if refused.ShardID != shardID || refused.Tenant != backupStrictTenant {
					t.Fatalf("refusal = %+v, want shard %d tenant %s", refused, shardID, backupStrictTenant)
				}
			}

			after, afterErr := platformBackup(ctx, svc)
			if beforeErr != nil || afterErr != nil {
				t.Fatalf("platform backup before=%v after=%v", beforeErr, afterErr)
			}
			if !mode.raft {
				// Standalone keeps a tenant's home in its own local store
				// (LocalHomes), never a placed Raft shard: no shard a
				// platform backup lists belongs to a tenant, so the
				// tightening leaves the backup's shard set as it was.
				if len(shards) != 0 {
					t.Fatalf("standalone placed tenant shards %v; a platform backup could list them", shards)
				}
				if after.ShardCount != before.ShardCount {
					t.Fatalf("standalone listing backup read %d shards after the tightening, %d before", after.ShardCount, before.ShardCount)
				}
				return
			}
			if want := before.ShardCount - len(strict); after.ShardCount != want {
				t.Fatalf("listing backup read %d shards after the tightening, want %d (%d before, strict shards %v)",
					after.ShardCount, want, before.ShardCount, strict)
			}
			// The non-strict tenant's shards are still backed up.
			open := shards[backupOpenTenant]
			if len(open) == 0 {
				t.Fatalf("the non-strict tenant has no placed shard (placements %v)", shards)
			}
			info, err := svc.Backup.CreateBackup(ctx, service.BackupOptions{
				Destination: "/backups/platform", Encryption: service.EncryptionNone, ShardIDs: open,
			})
			if err != nil || info.ShardCount != len(open) {
				t.Fatalf("backup of non-strict shards %v = %+v, %v; want %d shards", open, info, err, len(open))
			}
		})
	}
}

// backupStrictNodeConfig is the home suite's node config with authentication
// enabled: the test tightens a tenant to strict, which a node run with
// authentication disabled refuses (tenant.StrictIsolationAuthDisabledError).
func backupStrictNodeConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := homeNodeConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	return cfg
}

// platformBackup takes a plaintext platform backup of every shard the node
// lists.
func platformBackup(ctx context.Context, svc *lifecycle.Node) (*service.BackupInfo, error) {
	return svc.Backup.CreateBackup(ctx, service.BackupOptions{
		Destination: "/backups/platform", Encryption: service.EncryptionNone,
	})
}

// tenantPlacements reads the node's placement table: shard IDs by tenant.
func tenantPlacements(t *testing.T, svc *lifecycle.Node) map[string][]uint64 {
	t.Helper()
	out := make(map[string][]uint64)
	if svc.PlacementStore == nil {
		t.Fatal("the node built no placement table")
	}
	list, err := svc.PlacementStore.List(context.Background())
	if err != nil {
		t.Fatalf("placement List: %v", err)
	}
	for _, p := range list {
		out[p.TenantID] = append(out[p.TenantID], p.ShardID)
	}
	return out
}
