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

package service

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A platform backup reads shards through the Raft host's snapshot provider,
// which exists only on a clustered (raft) node; a standalone node's backup
// reports BackupUnsupportedError per shard and holds no group to exclude.
// These tests run the production CreateBackup and NewPlacementStrictShards
// over a real placement.Store; only the snapshot source is recorded.

// recordingSnapshotProvider records every shard a backup reads.
type recordingSnapshotProvider struct {
	*mockSnapshotProvider
	mu   sync.Mutex
	read []uint64
}

func (p *recordingSnapshotProvider) SnapshotShard(ctx context.Context, shardID uint64) ([]byte, error) {
	p.mu.Lock()
	p.read = append(p.read, shardID)
	p.mu.Unlock()
	return p.mockSnapshotProvider.SnapshotShard(ctx, shardID)
}

func (p *recordingSnapshotProvider) reads() []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := append([]uint64(nil), p.read...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

type strictShardTenants struct {
	infos map[string]*tenant.TenantInfo
	err   error
}

func (l *strictShardTenants) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if l.err != nil {
		return nil, l.err
	}
	info, ok := l.infos[tenantID]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

type strictShardFloor tenant.ClusterIsolationPolicy

func (f strictShardFloor) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return tenant.ClusterIsolationPolicy(f), nil
}

// strictShardFixture places shard 1 for raft tenant "ot" (policy inherit),
// and shards 2 (home group) and 3 for raft tenant "st" (policy strict); the
// provider also serves shard 4, the system shard, which has no placement.
func strictShardFixture(t *testing.T) (*recordingSnapshotProvider, *placement.Store, *strictShardTenants) {
	t.Helper()
	ctx := context.Background()
	store, err := placement.NewStore(newMemPlacementKV())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	for _, p := range []*placement.Placement{
		{TenantID: "ot", DatabaseID: "orders", Database: "orders", ShardID: 1},
		{TenantID: "st", DatabaseID: database.TenantHomeName, Database: database.TenantHomeName, ShardID: 2, DedicatedWAL: true},
		{TenantID: "st", DatabaseID: "ledger", Database: "ledger", ShardID: 3, DedicatedWAL: true},
	} {
		p.RF = 1
		p.Replicas = []placement.Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1"}}
		if err := store.Put(ctx, p); err != nil {
			t.Fatalf("Put %d: %v", p.ShardID, err)
		}
	}
	tenants := &strictShardTenants{infos: map[string]*tenant.TenantInfo{
		"ot": {ID: "ot", IsolationType: tenant.IsolationRaft, IsolationPolicy: tenant.TenantIsolationPolicyInherit},
		"st": {ID: "st", IsolationType: tenant.IsolationRaft, IsolationPolicy: tenant.TenantIsolationPolicyStrict},
	}}
	mock := newMockSnapshotProvider()
	mock.shards[4] = []byte("shard-4-data")
	return &recordingSnapshotProvider{mockSnapshotProvider: mock}, store, tenants
}

func newStrictShardBackupService(t *testing.T, provider ShardSnapshotProvider, r StrictShardResolver) BackupServicer {
	t.Helper()
	svc, err := NewBackupService(provider, WithStrictShardResolver(r))
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	return svc
}

func plaintextPlatformBackup(shardIDs ...uint64) BackupOptions {
	return BackupOptions{Destination: "/backups/platform", Encryption: EncryptionNone, ShardIDs: shardIDs}
}

func equalShards(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestCreateBackup_PlatformBackupExcludesStrictTenantShards(t *testing.T) {
	provider, store, tenants := strictShardFixture(t)
	svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, nil))

	info, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup())
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if got, want := provider.reads(), []uint64{1, 4}; !equalShards(got, want) {
		t.Fatalf("platform backup read shards %v, want %v (strict tenant's home and database shards excluded)", got, want)
	}
	if info.ShardCount != 2 {
		t.Fatalf("ShardCount = %d, want 2", info.ShardCount)
	}
}

func TestCreateBackup_PlatformBackupNamingStrictShardRefused(t *testing.T) {
	for _, shardID := range []uint64{2, 3} {
		provider, store, tenants := strictShardFixture(t)
		svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, nil))

		_, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup(1, shardID))
		var refused *StrictTenantShardBackupError
		if !errors.As(err, &refused) {
			t.Fatalf("shard %d: err = %v, want *StrictTenantShardBackupError", shardID, err)
		}
		if refused.ShardID != shardID || refused.Tenant != "st" {
			t.Fatalf("refusal = %+v, want shard %d tenant st", refused, shardID)
		}
		if got := provider.reads(); len(got) != 0 {
			t.Fatalf("shard %d: refused backup read shards %v", shardID, got)
		}
	}
}

func TestCreateBackup_StrictFloorExcludesIsolatedTenantShards(t *testing.T) {
	provider, store, tenants := strictShardFixture(t)
	floor := strictShardFloor(tenant.ClusterIsolationPolicyStrict)
	svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, floor))

	if _, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup()); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if got, want := provider.reads(), []uint64{4}; !equalShards(got, want) {
		t.Fatalf("platform backup under a strict floor read %v, want %v", got, want)
	}
}

func TestCreateBackup_StrictShardLookupFailureRefusesBackup(t *testing.T) {
	provider, store, tenants := strictShardFixture(t)
	tenants.err = errors.New("tenant store unavailable")
	svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, nil))

	_, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup())
	var lookup *StrictShardLookupError
	if !errors.As(err, &lookup) {
		t.Fatalf("err = %v, want *StrictShardLookupError", err)
	}
	if got := provider.reads(); len(got) != 0 {
		t.Fatalf("backup read shards %v though the strict set was unknown", got)
	}
}

func TestCreateBackup_PlacementOfUnknownTenantExcluded(t *testing.T) {
	provider, store, tenants := strictShardFixture(t)
	delete(tenants.infos, "st")
	svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, nil))

	if _, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup()); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if got, want := provider.reads(), []uint64{1, 4}; !equalShards(got, want) {
		t.Fatalf("platform backup read %v, want %v (a group whose owner is unknown is never read)", got, want)
	}
}

// hookedSnapshotProvider runs onList inside AvailableShards and onSnapshot
// inside SnapshotShard: the moment a strict group starts or a tenant
// tightens while a platform backup runs.
type hookedSnapshotProvider struct {
	*recordingSnapshotProvider
	onList     func()
	onSnapshot func(shardID uint64)
}

func (p *hookedSnapshotProvider) AvailableShards(ctx context.Context) ([]uint64, error) {
	if p.onList != nil {
		p.onList()
	}
	return p.recordingSnapshotProvider.AvailableShards(ctx)
}

func (p *hookedSnapshotProvider) SnapshotShard(ctx context.Context, shardID uint64) ([]byte, error) {
	if p.onSnapshot != nil {
		p.onSnapshot(shardID)
	}
	return p.recordingSnapshotProvider.SnapshotShard(ctx, shardID)
}

// TestCreateBackup_StrictShardStartedBetweenReadsExcluded places and starts
// a strict tenant's group while the backup lists the host's shards: the
// strict set is read after that listing, so the new group is never read.
func TestCreateBackup_StrictShardStartedBetweenReadsExcluded(t *testing.T) {
	recording, store, tenants := strictShardFixture(t)
	provider := &hookedSnapshotProvider{recordingSnapshotProvider: recording}
	provider.onList = func() {
		p := &placement.Placement{TenantID: "st", DatabaseID: "late", Database: "late", ShardID: 5, DedicatedWAL: true, RF: 1,
			Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1"}}}
		if err := store.Put(context.Background(), p); err != nil {
			t.Errorf("Put 5: %v", err)
		}
		recording.shards[5] = []byte("shard-5-data")
	}
	svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, nil))

	if _, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup()); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if got, want := provider.reads(), []uint64{1, 4}; !equalShards(got, want) {
		t.Fatalf("platform backup read %v, want %v (a strict group started during the backup is never read)", got, want)
	}
}

// TestCreateBackup_TenantTighteningDuringCaptureRefused tightens a tenant to
// strict while its shard is captured: the backup is refused and stores
// nothing.
func TestCreateBackup_TenantTighteningDuringCaptureRefused(t *testing.T) {
	recording, store, tenants := strictShardFixture(t)
	provider := &hookedSnapshotProvider{recordingSnapshotProvider: recording}
	provider.onSnapshot = func(shardID uint64) {
		if shardID == 1 {
			tenants.infos["ot"].IsolationPolicy = tenant.TenantIsolationPolicyStrict
		}
	}
	svc := newStrictShardBackupService(t, provider, NewPlacementStrictShards(store, tenants, nil))

	info, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup())
	var refused *StrictTenantShardBackupError
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v, want *StrictTenantShardBackupError", err)
	}
	if refused.ShardID != 1 || refused.Tenant != "ot" {
		t.Fatalf("refusal = %+v, want shard 1 tenant ot", refused)
	}
	if info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup info = %+v, want status failed", info)
	}
}

func TestBackupService_SetStrictShardResolverAfterConstruction(t *testing.T) {
	provider, store, tenants := strictShardFixture(t)
	svc, err := NewBackupService(provider)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	svc.(*BackupService).SetStrictShardResolver(NewPlacementStrictShards(store, tenants, nil))

	if _, err := svc.CreateBackup(context.Background(), plaintextPlatformBackup()); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if got, want := provider.reads(), []uint64{1, 4}; !equalShards(got, want) {
		t.Fatalf("platform backup read %v, want %v", got, want)
	}
}

func TestNewPlacementStrictShards_Unwired(t *testing.T) {
	_, err := NewPlacementStrictShards(nil, nil, nil).StrictTenantShards(context.Background())
	var unwired *StrictShardResolverUnwiredError
	if !errors.As(err, &unwired) {
		t.Fatalf("err = %v, want *StrictShardResolverUnwiredError", err)
	}
}

// dropRaceLogReclaimer runs race once, from the drop's log check: after the
// drop resolved its database and before it fences that database's placement.
type dropRaceLogReclaimer struct {
	race func()
}

func (r *dropRaceLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error {
	return nil
}

func (r *dropRaceLogReclaimer) CheckCreateDatabaseLogs(context.Context, string, string) error {
	return nil
}

func (r *dropRaceLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	if race := r.race; race != nil {
		r.race = nil
		race()
	}
	return nil
}

// TestDropForTenant_StaleDropLeavesTheRecreatedDatabase: a drop that resolved
// database A, paused, and resumed after another request dropped A and created
// the name again as B is refused as superseded. B, its catalog record and its
// live placement are left alone: the stale drop fenced no placement of B's,
// so it must not delete B either.
func TestDropForTenant_StaleDropLeavesTheRecreatedDatabase(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
	svc, store, _ := newFlakyPlacementDatabaseService(t, raftTenant(t), f, healthyNodes("n1"))
	ds, ok := svc.(*DatabaseService)
	if !ok {
		t.Fatalf("newFlakyPlacementDatabaseService returned %T, want *DatabaseService", svc)
	}
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := testDBConfig("orders")
	cfg.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant A: %v", err)
	}
	a, err := store.GetByName(ctx, "rt", "orders")
	if err != nil {
		t.Fatalf("GetByName A: %v", err)
	}

	reclaimer := &dropRaceLogReclaimer{}
	ds.SetLogReclaimer(reclaimer)
	var bID string
	reclaimer.race = func() {
		if err := svc.DropForTenant(ctx, "orders"); err != nil {
			t.Fatalf("racing drop of A: %v", err)
		}
		recfg := testDBConfig("orders")
		recfg.Replicas = 1
		if _, err := svc.CreateForTenant(ctx, recfg); err != nil {
			t.Fatalf("re-create as B: %v", err)
		}
		b, err := store.GetByName(ctx, "rt", "orders")
		if err != nil {
			t.Fatalf("GetByName B: %v", err)
		}
		bID = b.DatabaseID
	}

	err = svc.DropForTenant(ctx, "orders")
	var superseded *database.DropSupersededError
	if !errors.As(err, &superseded) {
		t.Fatalf("stale drop of A = %v, want *database.DropSupersededError", err)
	}
	if bID == "" || bID == a.DatabaseID {
		t.Fatalf("re-created id %q, want a new database id other than A's %q", bID, a.DatabaseID)
	}

	db, err := ds.manager.GetForTenant(ctx, "orders")
	if err != nil {
		t.Fatalf("B after the stale drop: %v", err)
	}
	if db.Info().ID != bID {
		t.Fatalf("orders resolves to %q after the stale drop, want B %q", db.Info().ID, bID)
	}
	p, err := store.Get(ctx, "rt", bID)
	if err != nil {
		t.Fatalf("B's placement after the stale drop: %v", err)
	}
	if p.Dropping {
		t.Fatal("B's placement is fenced by the stale drop of A")
	}
}
