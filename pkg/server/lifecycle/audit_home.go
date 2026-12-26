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

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// auditGroups is homeAuditResolver's service.LogGroupSource: a barrier
// tenant's home group when the node has home groups attached, and otherwise
// the engine of the tenant's standalone home. It is separate from logGroups,
// whose TenantHomeGroup must keep refusing on a standalone node: the log
// service falls back to the tenant's barrier store on that refusal.
type auditGroups struct {
	groups *logGroups
}

var _ service.LogGroupSource = (*auditGroups)(nil)

// TenantHomeGroup implements service.LogGroupSource. A sealed tenant barrier
// is refused with tenant.ErrTenantSealed on either kind of node, and a node
// with no home attached with *service.BarrierStoreUnavailableError.
func (g *auditGroups) TenantHomeGroup(ctx context.Context, tenantID string) (service.Host, uint64, error) {
	homes := g.groups.homes.Load()
	if g.groups.services.Load() != nil || homes == nil {
		return g.groups.TenantHomeGroup(ctx, tenantID)
	}
	h := &localAuditHost{Host: g.groups.host, groups: g.groups, homes: homes, tenantID: tenantID}
	if _, err := h.barrier(); err != nil {
		return nil, 0, err
	}
	return h, 0, nil
}

// localAuditHost is the standalone audit writer: the service.Host of one
// tenant's standalone home, through which the replicated audit logger appends
// to and reads the tenant's chain. Each operation passes the home-store gate
// and holds a lease on the open home, so an encryption migration drains it and
// a seal waits for it, and none keeps the home's engine afterwards.
//
// The embedded Host answers only for the node's identity; every data operation
// is overridden. The type deliberately does not implement
// service.FeatureGatedHost: a standalone node gates no feature.
type localAuditHost struct {
	service.Host
	groups   *logGroups
	homes    *LocalTenantHomes
	tenantID string
}

// barrier returns the tenant's registered barrier, refusing a sealed one.
func (h *localAuditHost) barrier() (*seal.TenantBarrier, error) {
	tb, err := h.homes.registry.GetTenant(h.tenantID)
	if err != nil {
		return nil, err
	}
	if tb.IsSealed() {
		return nil, tenant.ErrTenantSealed
	}
	return tb, nil
}

// lease returns the engine of the tenant's open home, held open until the
// returned release runs. An open that waits for the home to finish closing
// ends with ctx.
func (h *localAuditHost) lease(ctx context.Context) (service.Host, func(), error) {
	leave, err := h.groups.AdmitTenantLog(h.tenantID)
	if err != nil {
		return nil, nil, err
	}
	tb, err := h.barrier()
	if err != nil {
		leave()
		return nil, nil, err
	}
	home, release, err := h.homes.openHome(ctx, tb, true)
	if err != nil {
		leave()
		if errors.Is(err, seal.ErrSealed) {
			return nil, nil, tenant.ErrTenantSealed
		}
		if errors.Is(err, ErrLocalHomeClosing) {
			// A seal closes the home before the barrier reports sealed, and
			// the home answers no one from then on.
			return nil, nil, &tenant.TenantHomeUnavailableError{TenantID: h.tenantID, Err: err}
		}
		return nil, nil, err
	}
	return home.host, func() {
		release()
		leave()
	}, nil
}

// SyncPropose implements service.Host over the tenant's home.
func (h *localAuditHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	host, release, err := h.lease(ctx)
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return host.SyncPropose(ctx, shardID, cmd)
}

// ProposeWithMode implements service.Host over the tenant's home.
func (h *localAuditHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	host, release, err := h.lease(ctx)
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return host.ProposeWithMode(ctx, shardID, cmd, mode)
}

// SyncRead implements service.Host over the tenant's home.
func (h *localAuditHost) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	host, release, err := h.lease(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return host.SyncRead(ctx, shardID, query)
}

// StaleRead implements service.Host; a standalone home has one replica, so
// every read of it is SyncRead.
func (h *localAuditHost) StaleRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return h.SyncRead(ctx, shardID, query)
}

// ReadWithConsistency implements service.Host; see StaleRead.
func (h *localAuditHost) ReadWithConsistency(ctx context.Context, shardID uint64, query interface{}, _ consistency.ReadOptions) (interface{}, error) {
	return h.SyncRead(ctx, shardID, query)
}

// FollowerRead implements service.Host; see StaleRead.
func (h *localAuditHost) FollowerRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return h.SyncRead(ctx, shardID, query)
}

// Close implements service.Host. The home belongs to its opener and the
// embedded Host to the node, so it closes neither.
func (h *localAuditHost) Close() error { return nil }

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
// A standalone node has no home groups. There a barrier tenant's trail is in the
// engine of its standalone home (auditGroups), refused while the barrier is
// sealed as in a cluster, and a volume or raft tenant is refused with
// *service.DedicatedTenantAuditNotSupportedError.
type homeAuditResolver struct {
	host      service.Host
	shardID   uint64
	isolation service.AuditIsolationLookup
	groups    *logGroups
}

var _ service.AuditShardResolver = (*homeAuditResolver)(nil)

// ResolveAuditShard implements service.AuditShardResolver.
func (r *homeAuditResolver) ResolveAuditShard(ctx context.Context, tenantID string) (service.Host, uint64, error) {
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
			return service.NewSystemShardAuditResolver(r.host, r.shardID, r.isolation, &auditGroups{groups: r.groups}).ResolveAuditShard(ctx, routed)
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
