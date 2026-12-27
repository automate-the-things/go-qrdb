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

package lifecycle

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// homeAuditResolver is the node's service.AuditShardResolver: the group each
// tenant's replicated audit trail is appended to and read from. The trail of
// an isolated tenant (barrier, volume or raft) is in the tenant's home group,
// under the tenant's key; the system tenant's, a prefix tenant's and an
// unregistered id's is on the system shard.
//
// An isolated tenant whose home cannot serve is refused: tenant.ErrTenantSealed
// while its barrier is sealed, *TenantHomeCatchingUpError while this node's
// replica joins, *service.BarrierStoreUnavailableError when there is no home.
// On a node with home groups no isolated tenant's trail reaches the system
// shard.
//
// A standalone node has no home groups. There the resolver keeps
// service.SystemShardAuditResolver's route: a barrier tenant's trail is on the
// system shard, and a volume or raft tenant is refused with
// *service.DedicatedTenantAuditNotSupportedError.
type homeAuditResolver struct {
	host      service.Host
	shardID   uint64
	isolation service.AuditIsolationLookup
	groups    *logGroups
}

var (
	_ service.AuditShardResolver  = (*homeAuditResolver)(nil)
	_ service.AuditAppendResolver = (*homeAuditResolver)(nil)
)

// ResolveAuditShard implements service.AuditShardResolver.
func (r *homeAuditResolver) ResolveAuditShard(ctx context.Context, tenantID string) (service.Host, uint64, error) {
	return r.resolve(ctx, tenantID, (*service.SystemShardAuditResolver).ResolveAuditShard)
}

// ResolveAuditAppend implements service.AuditAppendResolver. It names the
// group ResolveAuditShard does, except that on a standalone node a strict
// barrier tenant is refused with *tenant.SystemAuditRouteError: its trail
// would be appended under the node key.
func (r *homeAuditResolver) ResolveAuditAppend(ctx context.Context, tenantID string) (service.Host, uint64, error) {
	return r.resolve(ctx, tenantID, (*service.SystemShardAuditResolver).ResolveAuditAppend)
}

// resolve routes tenantID, answering an isolated tenant of a standalone node
// through standalone.
func (r *homeAuditResolver) resolve(ctx context.Context, tenantID string, standalone func(*service.SystemShardAuditResolver, context.Context, string) (service.Host, uint64, error)) (service.Host, uint64, error) {
	routed := tenantid.Normalize(tenantID)
	if tenantid.IsSystem(routed) {
		return r.host, r.shardID, nil
	}
	info, err := r.isolation.GetTenant(ctx, routed)
	if err != nil {
		if errors.Is(err, tenant.ErrTenantNotFound) {
			return r.host, r.shardID, nil
		}
		return nil, 0, err
	}
	switch info.EffectiveIsolationType() {
	case tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		if r.groups.standalone() {
			return standalone(service.NewSystemShardAuditResolver(r.host, r.shardID, r.isolation), ctx, routed)
		}
		return r.homeGroup(ctx, routed)
	default:
		return r.host, r.shardID, nil
	}
}

// homeGroup is tenantID's home group, or the typed refusal of a home that
// cannot serve.
func (r *homeAuditResolver) homeGroup(ctx context.Context, tenantID string) (service.Host, uint64, error) {
	host, shardID, err := r.groups.TenantHomeGroup(ctx, tenantID)
	if errors.Is(err, server.ErrRaftDatabaseUnknown) {
		return nil, 0, &service.BarrierStoreUnavailableError{TenantID: tenantID}
	}
	if err != nil {
		return nil, 0, err
	}
	return host, shardID, nil
}

// standalone reports whether the node serves its isolated tenants from local
// homes (AttachLocalTenantHomes) and so has no home groups.
func (g *logGroups) standalone() bool {
	return g.services.Load() == nil && g.barriers.Load() != nil
}
