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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	guardStrictShard   = uint64(1001)
	guardOperatorShard = uint64(1002)
	guardSharedShard   = uint64(1003)
	guardSystemShard   = uint64(1004)
	guardUnknownShard  = uint64(1999)
)

type guardOwners map[uint64]string

func (o guardOwners) ShardTenant(shardID uint64) (string, bool) {
	id, ok := o[shardID]
	return id, ok
}

type guardTenants struct {
	floor     tenant.ClusterIsolationPolicy
	floorErr  error
	tenantErr error
	infos     map[string]*tenant.TenantInfo
}

func (g *guardTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return g.floor, g.floorErr
}

func (g *guardTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	return g.infos[id], g.tenantErr
}

// recordingProvider records the shards a backup captured and restored.
type recordingProvider struct {
	*mockSnapshotProvider
	captured []uint64
	restored []uint64
}

func (p *recordingProvider) SnapshotShard(ctx context.Context, shardID uint64) ([]byte, error) {
	p.captured = append(p.captured, shardID)
	return p.mockSnapshotProvider.SnapshotShard(ctx, shardID)
}

func (p *recordingProvider) RestoreShard(ctx context.Context, shardID uint64, data []byte) error {
	p.restored = append(p.restored, shardID)
	return p.mockSnapshotProvider.RestoreShard(ctx, shardID, data)
}

func newGuardFixture(t *testing.T) (BackupServicer, *recordingProvider, guardOwners, *guardTenants) {
	t.Helper()
	provider := &recordingProvider{mockSnapshotProvider: &mockSnapshotProvider{shards: map[uint64][]byte{
		shard.ShardKV:      []byte("system"),
		guardStrictShard:   []byte("strict"),
		guardOperatorShard: []byte("operator"),
		guardSharedShard:   []byte("shared"),
		guardSystemShard:   []byte("system-db"),
	}}}
	owners := guardOwners{
		guardStrictShard:   "strict.example",
		guardOperatorShard: "operator.example",
		guardSharedShard:   "shared.example",
		guardSystemShard:   tenantid.System,
	}
	tenants := &guardTenants{
		floor: tenant.ClusterIsolationPolicyOperatorAccess,
		infos: map[string]*tenant.TenantInfo{
			"strict.example": {
				ID: "strict.example", IsolationType: tenant.IsolationRaft,
				IsolationPolicy: tenant.TenantIsolationPolicyStrict,
			},
			"operator.example": {ID: "operator.example", IsolationType: tenant.IsolationRaft},
			"shared.example":   {ID: "shared.example", IsolationType: tenant.IsolationPrefix},
		},
	}
	svc, err := NewBackupService(provider)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	return svc, provider, owners, tenants
}

func guardBackup(svc BackupServicer, shardIDs ...uint64) (*BackupInfo, error) {
	return svc.CreateBackup(context.Background(), BackupOptions{
		Destination: "guard", Encryption: EncryptionNone, ShardIDs: shardIDs,
	})
}

func TestPlatformBackupGuard_CreateRefusesStrictTenantShard(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	SetPlatformBackupGuard(svc, owners, tenants)

	_, err := guardBackup(svc, shard.ShardKV, guardStrictShard)
	var strict *BackupStrictTenantError
	if !errors.As(err, &strict) || strict.ShardID != guardStrictShard {
		t.Fatalf("CreateBackup err = %v, want *BackupStrictTenantError for shard %d", err, guardStrictShard)
	}
	if len(provider.captured) != 0 {
		t.Fatalf("a refused backup captured shards %v", provider.captured)
	}
}

func TestPlatformBackupGuard_CreateAdmitsWhatIsNotStrict(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	SetPlatformBackupGuard(svc, owners, tenants)

	want := []uint64{shard.ShardKV, guardOperatorShard, guardSharedShard, guardSystemShard}
	if _, err := guardBackup(svc, slices.Clone(want)...); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	slices.Sort(want)
	if !slices.Equal(provider.captured, want) {
		t.Fatalf("captured %v, want %v", provider.captured, want)
	}
}

func TestPlatformBackupGuard_AllShardsLeavesStrictTenantOut(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	SetPlatformBackupGuard(svc, owners, tenants)

	info, err := guardBackup(svc)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if info.ShardCount != 4 || slices.Contains(provider.captured, guardStrictShard) {
		t.Fatalf("captured %v (count %d), want every shard but %d", provider.captured, info.ShardCount, guardStrictShard)
	}
}

// The strict floor makes an isolated tenant strict whatever its own policy
// says; a shared tenant is not governed by it.
func TestPlatformBackupGuard_StrictFloor(t *testing.T) {
	svc, _, owners, tenants := newGuardFixture(t)
	tenants.floor = tenant.ClusterIsolationPolicyStrict
	SetPlatformBackupGuard(svc, owners, tenants)

	_, err := guardBackup(svc, guardOperatorShard)
	var strict *BackupStrictTenantError
	if !errors.As(err, &strict) {
		t.Fatalf("CreateBackup under a strict floor: err = %v, want *BackupStrictTenantError", err)
	}
	if _, err := guardBackup(svc, guardSharedShard); err != nil {
		t.Fatalf("CreateBackup of a shared tenant's shard: %v", err)
	}
}

// A backup taken before the tenant became strict is not restored into it.
func TestPlatformBackupGuard_RestoreRefusesStrictTenantShard(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	info, err := guardBackup(svc)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	SetPlatformBackupGuard(svc, owners, tenants)

	for _, targets := range [][]uint64{nil, {guardStrictShard}} {
		_, err = svc.RestoreBackup(context.Background(), RestoreOptions{
			BackupID: info.ID, TargetShards: targets, AllowPlaintext: true,
		})
		var strict *BackupStrictTenantError
		if !errors.As(err, &strict) {
			t.Fatalf("RestoreBackup(%v) err = %v, want *BackupStrictTenantError", targets, err)
		}
	}
	if len(provider.restored) != 0 {
		t.Fatalf("a refused restore imported shards %v", provider.restored)
	}
	if _, err := svc.RestoreBackup(context.Background(), RestoreOptions{
		BackupID: info.ID, TargetShards: []uint64{guardOperatorShard}, AllowPlaintext: true,
	}); err != nil {
		t.Fatalf("RestoreBackup of an operator-access tenant's shard: %v", err)
	}
	if !slices.Equal(provider.restored, []uint64{guardOperatorShard}) {
		t.Fatalf("restored %v, want [%d]", provider.restored, guardOperatorShard)
	}
}

func TestPlatformBackupGuard_FailsClosed(t *testing.T) {
	errRead := errors.New("read failed")
	cases := []struct {
		name    string
		shardID uint64
		mutate  func(*guardTenants)
		unwired bool
		cause   error
	}{
		{name: "unknown owner", shardID: guardUnknownShard, cause: errBackupOwnerUnknown},
		{name: "no policy reader", shardID: guardOperatorShard, unwired: true, cause: errBackupPolicyReaderUnwired},
		{name: "tenant read fails", shardID: guardOperatorShard, mutate: func(g *guardTenants) { g.tenantErr = errRead }, cause: errRead},
		{name: "tenant missing", shardID: guardOperatorShard, mutate: func(g *guardTenants) { g.infos = nil }, cause: tenant.ErrTenantNotFound},
		{name: "floor read fails", shardID: guardOperatorShard, mutate: func(g *guardTenants) { g.floorErr = errRead }, cause: errRead},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, provider, owners, tenants := newGuardFixture(t)
			if tc.mutate != nil {
				tc.mutate(tenants)
			}
			provider.shards[tc.shardID] = []byte("data")
			if tc.unwired {
				SetPlatformBackupGuard(svc, owners, nil)
			} else {
				SetPlatformBackupGuard(svc, owners, tenants)
			}
			// Named, and as part of a backup of every shard: neither
			// captures it, and the second does not leave it out silently.
			for _, ids := range [][]uint64{{tc.shardID}, nil} {
				_, err := guardBackup(svc, ids...)
				var unresolved *BackupShardOwnerUnresolvedError
				if !errors.As(err, &unresolved) || !errors.Is(err, tc.cause) {
					t.Fatalf("CreateBackup(%v) err = %v, want *BackupShardOwnerUnresolvedError wrapping %v", ids, err, tc.cause)
				}
			}
			if len(provider.captured) != 0 {
				t.Fatalf("a refused backup captured shards %v", provider.captured)
			}
		})
	}
}
