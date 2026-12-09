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
// SystemShardAuditResolver needs: whether a tenant is registered and of an
// isolated type, whose audit trail belongs in its home group. *tenant.TenantService satisfies it directly.
type AuditIsolationLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// SystemShardAuditResolver resolves the group that serves a tenant's audit
// chain and its verifiable logs (row #1729, ruling 1897: every tenant is
// isolated, the system tenant included). Each tenant's chain lives in its
// own home store, never in a store another tenant shares:
//
//   - the system tenant's cluster events stay on the system shard, the one
//     route to it this resolver keeps;
//   - a registered tenant of an isolated type (barrier, volume, raft)
//     resolves to its home group through groups, under its own barrier: a
//     sealed tenant barrier refuses its appends and reads with the error its
//     other reads return, and snapshot and restore of that group carry the
//     chain with it;
//   - every other tenant gets a typed error and never the system shard: an
//     unregistered tenant (or any tenant when no tenant metadata is wired)
//     *AuditTenantUnregisteredError, a tenant of a type with no isolated
//     store *AuditSharedStoreRefusedError, and an isolated tenant on a node
//     with no home group source *BarrierStoreUnavailableError.
//
// The verifiable-log service reads a tenant's audit instance (system/audit)
// through this same resolver, so the instance is written and read in the
// same group.
type SystemShardAuditResolver struct {
	host      Host
	shardID   uint64
	isolation AuditIsolationLookup
	groups    LogGroupSource
	// databaseLogs marks the log service's resolver: a non-audit log of an
	// unregistered or non-isolated tenant follows that tenant's database,
	// which still lives on the system shard until slice 5 of
	// docs/plans/1729.md moves databases home. The audit chain never uses it.
	databaseLogs bool
}

// NewSystemShardAuditResolver returns the resolver the replicated audit
// chain routes through: (host, shardID) for the system tenant's cluster
// events, and each registered isolated tenant's home group through groups.
// A nil isolation refuses every tenant but the system tenant with
// *AuditTenantUnregisteredError; a nil groups refuses every isolated tenant
// with *BarrierStoreUnavailableError.
func NewSystemShardAuditResolver(host Host, shardID uint64, isolation AuditIsolationLookup, groups LogGroupSource) *SystemShardAuditResolver {
	return &SystemShardAuditResolver{host: host, shardID: shardID, isolation: isolation, groups: groups}
}

// NewSystemShardLogResolver returns the resolver the verifiable-log service
// routes a tenant's own logs through. It routes as NewSystemShardAuditResolver
// does; groups is also consulted, when it is a LogBarrierStoreSource, for a
// standalone node's barrier log store.
func NewSystemShardLogResolver(host Host, shardID uint64, isolation AuditIsolationLookup, groups LogGroupSource) *SystemShardAuditResolver {
	r := NewSystemShardAuditResolver(host, shardID, isolation, groups)
	r.databaseLogs = true
	return r
}

// AuditTenantUnregisteredError refuses an audit route for a tenant with no
// tenant record (or any tenant but the system tenant on a node with no
// tenant metadata wired): it has no home store, and its records are never
// written to the system shard (row #1729). It matches
// tenant.ErrTenantNotFound under errors.Is.
type AuditTenantUnregisteredError struct {
	TenantID string
}

func (e *AuditTenantUnregisteredError) Error() string {
	return "service: tenant " + strconv.Quote(e.TenantID) + " is not registered; it has no home store for its audit chain"
}

// Unwrap returns tenant.ErrTenantNotFound.
func (e *AuditTenantUnregisteredError) Unwrap() error { return tenant.ErrTenantNotFound }

// AuditSharedStoreRefusedError refuses an audit route for a tenant whose
// isolation type gives it no isolated home store: its chain would land in a
// store another tenant shares, which row #1729 forbids.
type AuditSharedStoreRefusedError struct {
	TenantID      string
	IsolationType string
}

func (e *AuditSharedStoreRefusedError) Error() string {
	return "service: tenant " + strconv.Quote(e.TenantID) + " of isolation type " + strconv.Quote(e.IsolationType) +
		" has no isolated home store; its audit chain is not written to a shared store"
}

// LogGroupSource resolves the Raft group of a barrier tenant's home store: its
// records, log and snapshots under the tenant's key. It refuses, while the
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
	if tenantid.IsSystem(routed) {
		// The system tenant's cluster events: the one system-shard route.
		return r.host, r.shardID, nil
	}
	if r.isolation == nil {
		if r.databaseLogs {
			return r.host, r.shardID, nil
		}
		return nil, 0, &AuditTenantUnregisteredError{TenantID: routed}
	}
	info, err := r.isolation.GetTenant(ctx, routed)
	if err != nil {
		if errors.Is(err, tenant.ErrTenantNotFound) {
			if r.databaseLogs {
				return r.host, r.shardID, nil
			}
			return nil, 0, &AuditTenantUnregisteredError{TenantID: routed}
		}
		return nil, 0, err
	}
	switch isolation := info.EffectiveIsolationType(); isolation {
	case tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		if r.groups == nil {
			return nil, 0, &BarrierStoreUnavailableError{TenantID: routed}
		}
		return r.groups.TenantHomeGroup(ctx, routed)
	default:
		if r.databaseLogs {
			return r.host, r.shardID, nil
		}
		return nil, 0, &AuditSharedStoreRefusedError{TenantID: routed, IsolationType: string(isolation)}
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
