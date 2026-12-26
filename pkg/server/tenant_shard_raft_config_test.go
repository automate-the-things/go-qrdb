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

package server

import (
	"context"
	"errors"
	"testing"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestTenantShards_TakeRaftSettings reads the go-quicraft configuration a
// dedicated shard and a volume tenant's shard start with: it carries every
// per-shard setting of the node's raft section, and keeps the shard's own
// identity.
func TestTenantShards_TakeRaftSettings(t *testing.T) {
	on, off := qrdbconfig.BoolPtr(true), qrdbconfig.BoolPtr(false)
	for _, tc := range []struct {
		name                  string
		raft                  qrdbconfig.RaftConfig
		wantLease, wantQuorum bool
	}{
		{name: "unset", wantLease: true, wantQuorum: true},
		{name: "on", raft: qrdbconfig.RaftConfig{SnapshotEntries: 40, CompactionOverhead: 10, MaxInMemLogSize: 1 << 20, LeaseRead: on, CheckQuorum: on}, wantLease: true, wantQuorum: true},
		{name: "lease off", raft: qrdbconfig.RaftConfig{LeaseRead: off}, wantQuorum: true},
		{name: "both off", raft: qrdbconfig.RaftConfig{LeaseRead: off, CheckQuorum: off}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The section also names the node's own shard and replica, which
			// must not reach a tenant shard.
			tc.raft.ShardID, tc.raft.ReplicaID = 7, 9
			plan := &shardStartPlan{shardID: 1000, replicaID: 3, isObserver: true, identities: map[uint64]string{3: "spki:aa"}}
			dir := t.TempDir()
			f := NewRaftBackendFactory(nil, 3, "", nil, nil, volTestLogger(), withRaftConfig(tc.raft))
			dedicated := f.shardConfig(plan, dir)
			if dedicated.ShardID != 1000 || dedicated.ReplicaID != 3 || dedicated.DataDir != dir ||
				!dedicated.IsObserver || dedicated.MemberIdentities[3] != "spki:aa" {
				t.Errorf("dedicated shard configuration = %+v, want the plan's identity, directory and members", dedicated)
			}
			_, volume := buildTenantRaftConfigs(t.TempDir(), tc.raft)
			if volume.ShardID != tenantHostShardID || volume.ReplicaID != 1 {
				t.Errorf("volume shard = %d/%d, want %d/1", volume.ShardID, volume.ReplicaID, tenantHostShardID)
			}
			for kind, got := range map[string]quicraftconfig.Config{"dedicated": dedicated, "volume": volume} {
				if got.SnapshotEntries != tc.raft.SnapshotEntries || got.CompactionOverhead != tc.raft.CompactionOverhead || got.MaxInMemLogSize != tc.raft.MaxInMemLogSize {
					t.Errorf("%s: snapshot, overhead, in-memory log = %d, %d, %d; want the raft section's", kind, got.SnapshotEntries, got.CompactionOverhead, got.MaxInMemLogSize)
				}
				if got.LeaseRead != tc.wantLease || got.CheckQuorum == nil || *got.CheckQuorum != tc.wantQuorum {
					t.Errorf("%s: LeaseRead = %v, CheckQuorum = %v; want %v, %v", kind, got.LeaseRead, got.CheckQuorum, tc.wantLease, tc.wantQuorum)
				}
			}
		})
	}
}

// TestTenantShards_StartWithRaftSettings starts real tenant shards, so the
// settings are seen to reach the host: with lease_read and check_quorum both
// off a shard starts and serves, and with lease_read alone go-quicraft
// refuses it, as it refuses the system shard.
func TestTenantShards_StartWithRaftSettings(t *testing.T) {
	off := qrdbconfig.BoolPtr(false)
	bothOff := qrdbconfig.RaftConfig{LeaseRead: off, CheckQuorum: off}
	leaseAlone := qrdbconfig.RaftConfig{CheckQuorum: off}

	ctx := context.Background()
	host, _ := newSharedTestHost(t)
	reg := newVolumePooledRegistry(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rs")
	volRoot, volTenant := registerVolumeTenant(t, reg, "vs")
	dedicated := func(cfg qrdbconfig.RaftConfig) (*DatabaseServices, error) {
		src := newFakeRaftInfoSource()
		src.add("rs", "db", 1000, dataRoot)
		f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src, volTestLogger(), withRaftConfig(cfg))
		t.Cleanup(func() { _ = f.CloseAll() })
		return f.Services(ctx, "rs", "db")
	}
	volume := func(cfg qrdbconfig.RaftConfig) (*DatabaseServices, error) {
		th, err := newTenantHost(ctx, "vs", volRoot, volTenant, qrdbconfig.ImportSessionConfig{}, qrdbconfig.IndexConfig{}, qrdbconfig.TimeSeriesConfig{}, cfg, nil, volTestLogger())
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = th.Close() })
		return th.services, nil
	}

	for kind, start := range map[string]func(qrdbconfig.RaftConfig) (*DatabaseServices, error){"dedicated": dedicated, "volume": volume} {
		t.Run(kind, func(t *testing.T) {
			if _, err := start(leaseAlone); err == nil {
				t.Fatal("a shard with lease_read on and check_quorum off started")
			} else if !errors.Is(err, quicraftconfig.ErrLeaseReadRequiresCheckQuorum) {
				t.Fatalf("refusal = %T (%v), want ErrLeaseReadRequiresCheckQuorum", err, err)
			}
			svcs, err := start(bothOff)
			if err != nil {
				t.Fatalf("start with lease_read and check_quorum off: %v", err)
			}
			if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("KV.Put: %v", err)
			}
			if got, err := svcs.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
				t.Fatalf("KV.Get = %q, %v; want v", got, err)
			}
		})
	}
}
