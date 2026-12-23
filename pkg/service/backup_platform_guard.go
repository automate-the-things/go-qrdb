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
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// errBackupOwnerUnknown is the cause of a BackupShardOwnerUnresolvedError
// for a shard no tenant is recorded as owning on this node.
var errBackupOwnerUnknown = errors.New("no owning tenant is recorded for it on this node")

// errBackupPolicyReaderUnwired is the cause of a
// BackupShardOwnerUnresolvedError on a node whose tenant service cannot
// answer the isolation policy.
var errBackupPolicyReaderUnwired = errors.New("the tenant isolation policy cannot be read on this node")

// ShardTenantResolver names the tenant that owns a dedicated shard running on
// this node. server.RaftBackendFactory satisfies it.
type ShardTenantResolver interface {
	// ShardTenant returns the tenant owning shardID, or ok=false when this
	// node knows no owner.
	ShardTenant(shardID uint64) (tenantID string, ok bool)
}

// BackupIsolationReader reads what decides whether a tenant is strict: its
// record and the cluster isolation floor. The tenant service satisfies it.
type BackupIsolationReader interface {
	tenant.ClusterIsolationPolicyReader
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// platformBackupGuard keeps a strict tenant's groups out of platform backup.
// A shard snapshot carries its group's records decrypted, so a platform
// backup of one would hold the tenant's data under an operator's key.
type platformBackupGuard struct {
	owners ShardTenantResolver
	policy BackupIsolationReader
}

// SetPlatformBackupGuard makes svc refuse to back up or restore the groups of
// a strict tenant. Every BackupServicer verb is a platform verb: the backup:*
// permissions admit only the system tenant. Like SetShardRestarter it is
// called once the dedicated-shard factory exists, before traffic is served;
// before that no tenant's shard runs on the node. tenants is the node's
// tenant service; one that cannot answer the isolation policy refuses every
// tenant's shard. It is a no-op when svc is not a *BackupService or owners is
// nil.
func SetPlatformBackupGuard(svc BackupServicer, owners ShardTenantResolver, tenants any) {
	bs, ok := svc.(*BackupService)
	if !ok || owners == nil {
		return
	}
	policy, _ := tenants.(BackupIsolationReader)
	bs.mu.Lock()
	bs.platformGuard = &platformBackupGuard{owners: owners, policy: policy}
	bs.mu.Unlock()
}

// check returns nil when the platform may back up or restore shardID, a
// *BackupStrictTenantError when a strict tenant owns it, and a
// *BackupShardOwnerUnresolvedError when that cannot be determined.
func (g *platformBackupGuard) check(ctx context.Context, shardID uint64) error {
	if shardID == shard.ShardKV {
		return nil
	}
	tenantID, ok := g.owners.ShardTenant(shardID)
	if !ok || tenantID == "" {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: errBackupOwnerUnknown}
	}
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	if g.policy == nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: errBackupPolicyReaderUnwired}
	}
	info, err := g.policy.GetTenant(tenant.WithTenantID(ctx, tenantid.System), tenantID)
	if err != nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: err}
	}
	if info == nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: tenant.ErrTenantNotFound}
	}
	// The isolation policy governs isolated tenants only: a shared tenant's
	// records are the platform store's.
	if info.EffectiveIsolationType() == tenant.IsolationPrefix {
		return nil
	}
	floor, err := g.policy.ClusterIsolationPolicy(ctx)
	if err != nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: err}
	}
	if tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) != tenant.ClusterIsolationPolicyOperatorAccess {
		return &BackupStrictTenantError{ShardID: shardID}
	}
	return nil
}

// checkPlatformShards refuses the first of shardIDs the platform may not back
// up or restore.
func (s *BackupService) checkPlatformShards(ctx context.Context, shardIDs []uint64) error {
	s.mu.RLock()
	guard := s.platformGuard
	s.mu.RUnlock()
	if guard == nil {
		return nil
	}
	for _, shardID := range shardIDs {
		if err := guard.check(ctx, shardID); err != nil {
			return err
		}
	}
	return nil
}

// platformShards returns the shards of available a backup that names none
// covers: every one except a strict tenant's. A shard whose owner cannot be
// determined fails the backup, so it is never silently left out.
func (s *BackupService) platformShards(ctx context.Context, available []uint64) ([]uint64, error) {
	covered := make([]uint64, 0, len(available))
	for _, shardID := range available {
		err := s.checkPlatformShards(ctx, []uint64{shardID})
		var strict *BackupStrictTenantError
		if errors.As(err, &strict) {
			continue
		}
		if err != nil {
			return nil, err
		}
		covered = append(covered, shardID)
	}
	return covered, nil
}

// BackupStrictTenantError is returned when a platform backup or restore names
// a shard of a tenant under strict isolation. The message names the shard and
// not the tenant.
type BackupStrictTenantError struct {
	ShardID uint64
}

func (e *BackupStrictTenantError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		" belongs to a tenant under strict isolation; a platform backup or restore of it is refused"
}

// BackupShardOwnerUnresolvedError is returned when a platform backup or
// restore covers a shard whose owning tenant, or that tenant's isolation
// policy, cannot be determined. It fails closed: the shard may be a strict
// tenant's.
type BackupShardOwnerUnresolvedError struct {
	ShardID uint64
	Err     error
}

func (e *BackupShardOwnerUnresolvedError) Error() string {
	return "service: backup or restore of shard " + strconv.FormatUint(e.ShardID, 10) +
		" refused: whether a strict tenant owns it cannot be determined: " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *BackupShardOwnerUnresolvedError) Unwrap() error { return e.Err }
