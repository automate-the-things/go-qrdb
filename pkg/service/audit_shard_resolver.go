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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// AuditShardResolver resolves which (Host, shardID) pair serves tenantID's
// replicated audit chain -- the same routing question
// tenant.StoreResolver.Resolve answers for IAM, but naming a Raft propose
// target instead of a kvstore.KVStore, because the chain append rides a
// dedicated opcode (protocol.OpAuditAppend) a KVStore cannot carry.
type AuditShardResolver interface {
	ResolveAuditShard(ctx context.Context, tenantID string) (Host, uint64, error)
}

// AuditIsolationLookup is the minimal tenant-metadata lookup
// SystemShardAuditResolver needs: whether a tenant exists and which store its
// audit trail belongs in. *tenant.TenantService satisfies it directly.
type AuditIsolationLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// SystemShardAuditResolver resolves which store holds a tenant's replicated
// audit chain. The system tenant's platform events go to one fixed (Host,
// shardID), the system shard; a barrier tenant's chain goes to the tenant's
// own home store, under the tenant's key, and a sealed tenant barrier refuses
// it with the error its other reads return (ReplicatedLogger.Emit then records
// the event on the system tenant's chain). A logical-prefix tenant has no
// home store, so its chain is on the system shard with its other records. A
// tenant id with no metadata is refused with tenant.ErrTenantNotFound: the
// system shard never takes a chain for a tenant that does not exist. The
// verifiable-log service reads a tenant's audit instance (system/audit)
// through this same resolver, so the instance is written and read in the same
// group.
//
// The resolver NewSystemShardLogResolver returns routes a tenant's own
// verifiable logs the same way, except that a tenant id with no metadata
// falls through to the system shard, as tenant.StoreResolver's does.
//
// A dedicated-isolation tenant (volume or raft) is refused explicitly
// (*DedicatedTenantAuditNotSupportedError) rather than having its events
// written to the system shard's chain, the wrong replica set and the wrong
// barrier.
type SystemShardAuditResolver struct {
	host      Host
	shardID   uint64
	isolation AuditIsolationLookup
	// refuseUnknown refuses a tenant id isolation has no metadata for,
	// instead of serving it from the system shard; see
	// NewSystemShardAuditResolver.
	refuseUnknown bool
	groups        LogGroupSource
}

// NewSystemShardAuditResolver returns the resolver the replicated audit
// logger writes and reads each tenant's chain through: (host, shardID) for the
// system tenant and logical-prefix tenants, and a barrier tenant's home store
// through groups. A nil groups fails a barrier tenant closed with
// *BarrierStoreUnavailableError, and a tenant id isolation has no metadata for
// is refused with tenant.ErrTenantNotFound. isolation may be nil, in which
// case every tenant is routed to the system shard -- the correct behavior for
// a composition that has no tenant metadata at all.
func NewSystemShardAuditResolver(host Host, shardID uint64, isolation AuditIsolationLookup, groups LogGroupSource) *SystemShardAuditResolver {
	return &SystemShardAuditResolver{host: host, shardID: shardID, isolation: isolation, refuseUnknown: true, groups: groups}
}

// NewSystemShardLogResolver returns the resolver the verifiable-log service
// routes a tenant's own logs through: NewSystemShardAuditResolver's, except
// that a tenant id with no metadata is served from the system shard. A nil
// groups fails a barrier tenant closed with *BarrierStoreUnavailableError.
func NewSystemShardLogResolver(host Host, shardID uint64, isolation AuditIsolationLookup, groups LogGroupSource) *SystemShardAuditResolver {
	return &SystemShardAuditResolver{host: host, shardID: shardID, isolation: isolation, groups: groups}
}

// LogGroupSource resolves a barrier tenant's home store -- its Raft group, or
// on a standalone node the tenant's own engine -- whose records, log and
// snapshots are under the tenant's key. It refuses, while the
// tenant's barrier is sealed, with the error that barrier's other reads return.
type LogGroupSource interface {
	TenantHomeGroup(ctx context.Context, tenantID string) (Host, uint64, error)
}

// LogBarrier is the tenant barrier a LogBarrierStoreSource serves a
// tenant's logs from: its seal state, read live. Two calls naming the same
// barrier instance return the same (==) value, so a recycled or restored
// barrier is seen as a new one.
type LogBarrier interface {
	IsSealed() bool
}

// LogBarrierStoreSource is the source of a barrier-isolated tenant's log
// store on a node whose tenant has no home group (a standalone node): the
// tenant barrier the node holds for the tenant now and the KV store over it
// (each value encrypted under the tenant's key). The log route consults it
// for an IsolationBarrier tenant only when no home group serves the tenant;
// in Raft mode the home group wins.
type LogBarrierStoreSource interface {
	TenantLogStore(ctx context.Context, tenantID string) (LogBarrier, kvstore.KVStore, error)
}

// BarrierLogKeyspace is the reserved keyspace a barrier tenant's verifiable
// logs occupy inside the tenant barrier on a standalone node. Like
// tenant.HomeName it is a reserved name ("__" first), so neither the home
// store (tenant.HomeName + "/") nor any database of the tenant shares it. It
// is defined in every build, the log feature's or not: a tenant's encryption
// migration re-encrypts the keyspace whichever binary runs it.
const BarrierLogKeyspace = "__vlog"

// LogStoreAdmission admits each operation on a barrier tenant's standalone
// log store through the gate its home store's operations pass
// (tenant.HomeAdmission): an encryption migration fences new operations and
// drains admitted ones before it re-encrypts the tenant's records, the log
// keyspace among them. A LogBarrierStoreSource that implements it is
// consulted before every log read and write; release ends the operation.
type LogStoreAdmission interface {
	AdmitTenantLog(tenantID string) (release func(), err error)
}

// ErrLogStoreReplaced refuses an operation on a barrier tenant's standalone
// log store whose barrier is no longer the one the node holds for the
// tenant: an encryption migration replaced it while the store was retained,
// and a write through it would land under the obsolete key. The caller
// retries; the retry resolves the replacement barrier.
var ErrLogStoreReplaced = errors.New("verifiable log: the tenant barrier was replaced; retry")

// ResolveAuditShard implements AuditShardResolver.
func (r *SystemShardAuditResolver) ResolveAuditShard(ctx context.Context, tenantID string) (Host, uint64, error) {
	routed := tenantid.Normalize(tenantID)
	if tenantid.IsSystem(routed) || r.isolation == nil {
		return r.host, r.shardID, nil
	}
	info, err := r.isolation.GetTenant(ctx, routed)
	if err != nil {
		if errors.Is(err, tenant.ErrTenantNotFound) && !r.refuseUnknown {
			// No metadata: served as a logical-prefix tenant, the same
			// fall-through tenant.StoreResolver.Resolve performs.
			return r.host, r.shardID, nil
		}
		return nil, 0, err
	}
	switch info.EffectiveIsolationType() {
	case tenant.IsolationVolume, tenant.IsolationRaft:
		return nil, 0, &DedicatedTenantAuditNotSupportedError{
			TenantID:      routed,
			IsolationType: string(info.EffectiveIsolationType()),
		}
	case tenant.IsolationBarrier:
		if r.groups == nil {
			return nil, 0, &BarrierStoreUnavailableError{TenantID: routed}
		}
		return r.groups.TenantHomeGroup(ctx, routed)
	default:
		return r.host, r.shardID, nil
	}
}

// TenantLogStore implements LogBarrierStoreSource through the resolver's
// group source when it is one too (a standalone node's, with the tenant
// barriers attached); otherwise the tenant's barrier store is unavailable.
func (r *SystemShardAuditResolver) TenantLogStore(ctx context.Context, tenantID string) (LogBarrier, kvstore.KVStore, error) {
	routed := tenantid.Normalize(tenantID)
	src, ok := r.groups.(LogBarrierStoreSource)
	if !ok {
		return nil, nil, &BarrierStoreUnavailableError{TenantID: routed}
	}
	return src.TenantLogStore(ctx, routed)
}

// AdmitTenantLog implements LogStoreAdmission through the resolver's group
// source when it is one too; otherwise every operation is admitted.
func (r *SystemShardAuditResolver) AdmitTenantLog(tenantID string) (func(), error) {
	if gate, ok := r.groups.(LogStoreAdmission); ok {
		return gate.AdmitTenantLog(tenantid.Normalize(tenantID))
	}
	return func() {}, nil
}
