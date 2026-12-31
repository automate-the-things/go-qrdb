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

package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// DatabaseServicer defines CRUD operations for database management.
type DatabaseServicer interface {
	// Create creates a new database with the given configuration.
	Create(cfg database.DatabaseConfig) (*database.DatabaseInfo, error)

	// Get returns information about a specific database.
	Get(name string) (*database.DatabaseInfo, error)

	// List returns information about all open databases.
	List() ([]database.DatabaseInfo, error)

	// Drop closes and removes a database, deleting its data — both the
	// files it owns on this node and the keys it owns in the store it
	// shares with other databases. It takes a context because the second
	// half is a replicated operation (go-qrdb#412).
	Drop(ctx context.Context, name string) error

	// UpdateProtocol updates the MySQL and PostgreSQL settings of a database
	// and returns the updated runtime information. protocol.Etcd is ignored:
	// UpdateEtcd changes the etcd setting.
	UpdateProtocol(name string, protocol database.ProtocolConfig) (*database.DatabaseInfo, error)

	// UpdateEtcd updates the etcd wire protocol configuration for a database
	// and returns the updated runtime information.
	UpdateEtcd(name string, etcd *database.EtcdConfig) (*database.DatabaseInfo, error)

	// UpdateRaft updates the Raft consensus configuration for a database.
	UpdateRaft(name string, raft *database.DatabaseRaftConfig) (*database.DatabaseInfo, error)

	// UpdateBarrier updates the encryption barrier configuration for a database.
	UpdateBarrier(name string, barrier *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error)

	// UpdateConnection updates the remote connection configuration for a database.
	UpdateConnection(name string, conn *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error)

	// UpdateSQL updates a database's SQL settings -- its sql.concurrency.
	UpdateSQL(name string, sqlCfg *database.SQLConfig) (*database.DatabaseInfo, error)

	// SealDatabase seals the encryption barrier for a database after verifying
	// the caller's tenant owns it (system tenant may target any database).
	SealDatabase(ctx context.Context, name string) error

	// UnsealDatabase unseals the encryption barrier for a database after
	// verifying the caller's tenant owns it (system tenant may target any
	// database).
	UnsealDatabase(ctx context.Context, name string, creds seal.Credentials) error

	// DatabaseBarrierStatus returns the barrier status for a database after
	// verifying the caller's tenant owns it (system tenant may target any
	// database).
	DatabaseBarrierStatus(ctx context.Context, name string) (*DatabaseBarrierStatusInfo, error)

	// Tenant-scoped operations (context-based tenant enforcement)

	// CreateForTenant creates a new database scoped to the context's tenant.
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error)

	// GetForTenant returns database info after verifying tenant ownership.
	GetForTenant(ctx context.Context, name string) (*database.DatabaseInfo, error)

	// ListForTenant returns databases owned by the context's tenant.
	ListForTenant(ctx context.Context) ([]database.DatabaseInfo, error)

	// DropForTenant drops a database after verifying tenant ownership.
	DropForTenant(ctx context.Context, name string) error

	// UpdateProtocolForTenant updates protocol config with tenant enforcement.
	UpdateProtocolForTenant(ctx context.Context, name string, protocol database.ProtocolConfig) (*database.DatabaseInfo, error)

	// UpdateEtcdForTenant updates etcd config with tenant enforcement.
	UpdateEtcdForTenant(ctx context.Context, name string, etcd *database.EtcdConfig) (*database.DatabaseInfo, error)

	// UpdateRaftForTenant updates Raft config with tenant enforcement.
	UpdateRaftForTenant(ctx context.Context, name string, raft *database.DatabaseRaftConfig) (*database.DatabaseInfo, error)

	// UpdateBarrierForTenant updates barrier config with tenant enforcement.
	UpdateBarrierForTenant(ctx context.Context, name string, barrier *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error)

	// UpdateConnectionForTenant updates connection config with tenant enforcement.
	UpdateConnectionForTenant(ctx context.Context, name string, conn *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error)

	// UpdateSQLForTenant updates SQL settings with tenant enforcement.
	UpdateSQLForTenant(ctx context.Context, name string, sqlCfg *database.SQLConfig) (*database.DatabaseInfo, error)

	// UpdateCompactionForTenant sets the scheduled-compaction policy of a
	// database the context's tenant owns -- the system tenant included, which
	// is held to its own databases. A nil policy turns it off.
	UpdateCompactionForTenant(ctx context.Context, name string, policy *compaction.Policy) (*database.DatabaseInfo, error)

	// ScaleForTenant changes the replication factor of a dedicated-raft
	// database after verifying tenant ownership and quota.
	ScaleForTenant(ctx context.Context, name string, targetReplicas int) (*database.DatabaseInfo, error)
}

// DatabaseCredentialCreator is implemented by DatabaseServicer implementations
// that support supplying barrier credentials at create time (e.g.
// --barrier-passphrase). Transport handlers should type-assert the resolved
// DatabaseServicer for this interface before falling back to plain Create /
// CreateForTenant when a caller supplies barrier credentials. *DatabaseService
// implements this; it is additive rather than part of DatabaseServicer so
// that existing DatabaseServicer mocks are unaffected.
type DatabaseCredentialCreator interface {
	CreateWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error)
	CreateForTenantWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error)
}

// Compile-time interface check.
var _ DatabaseCredentialCreator = (*DatabaseService)(nil)

// CreateDatabaseForTenantWithCredentials creates cfg via the tenant-scoped
// path, threading creds through when svc supports credentialed creation
// (DatabaseCredentialCreator). When svc does not implement the interface
// (e.g. a test double), creds is silently dropped and the plain
// CreateForTenant path is used; this only matters when cfg.Barrier.Enabled
// is true, in which case EnsureBarrier initializes the barrier with an
// empty secret. Shared by every transport handler (REST, gRPC, QUIC, MCP,
// Unix) so the create-with-barrier-secret plumbing is implemented exactly
// once.
func CreateDatabaseForTenantWithCredentials(ctx context.Context, svc DatabaseServicer, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	if cc, ok := svc.(DatabaseCredentialCreator); ok {
		return cc.CreateForTenantWithCredentials(ctx, cfg, creds)
	}
	return svc.CreateForTenant(ctx, cfg)
}

// DatabaseServiceOption configures optional DatabaseService behavior.
type DatabaseServiceOption func(*DatabaseService)

// WithBarrierManager sets the DatabaseBarrierManager for seal/unseal operations.
func WithBarrierManager(bm *database.DatabaseBarrierManager) DatabaseServiceOption {
	return func(s *DatabaseService) { s.barrierMgr = bm }
}

// WithQuotaChecker sets a quota.Checker that is consulted before tenant-scoped
// database creation. When nil the check is skipped.
func WithQuotaChecker(checker quota.Checker) DatabaseServiceOption {
	return func(s *DatabaseService) { s.quotaChecker = checker }
}

// WithEntitlementChecker sets a quota.EntitlementChecker that is consulted
// before tenant-scoped database creation to verify the tenant's plan permits
// the requested isolation mode and dedicated-storage features. When nil the
// entitlement check is skipped (backward compatible).
func WithEntitlementChecker(checker quota.EntitlementChecker) DatabaseServiceOption {
	return func(s *DatabaseService) { s.entitlementChecker = checker }
}

// WithTenantInfoLookup sets the tenant-metadata lookup used to route an
// IsolationVolume tenant's database DataDir under the tenant's dedicated
// DataRoot ({DataRoot}/databases/{db}). When nil, DataDir routing is skipped
// and databases use the shared per-database layout (backward compatible).
func WithTenantInfoLookup(lookup TenantInfoLookup) DatabaseServiceOption {
	return func(s *DatabaseService) { s.tenantInfo = lookup }
}

// WithDatabaseIsolationPolicyReader wires the cluster isolation floor the
// create path reads to decide whether an isolated tenant is strict
// (tenant.EffectiveIsolationPolicy). Unwired, only the tenant's own policy
// counts.
func WithDatabaseIsolationPolicyReader(r tenant.ClusterIsolationPolicyReader) DatabaseServiceOption {
	return func(s *DatabaseService) { s.isolationFloor = r }
}

// strictIsolation reports whether info's tenant is governed by the strict
// isolation policy: an isolated (volume or raft) tenant whose own policy, or
// the cluster floor, is strict. The policy governs isolated tenants only, so
// a shared (prefix) tenant is never strict.
func (s *DatabaseService) strictIsolation(ctx context.Context, info *tenant.TenantInfo) (bool, error) {
	if info == nil || info.EffectiveIsolationType() == tenant.IsolationPrefix {
		return false, nil
	}
	floor := tenant.ClusterIsolationPolicyUnset
	if s.isolationFloor != nil {
		p, err := s.isolationFloor.ClusterIsolationPolicy(ctx)
		if err != nil {
			return false, err
		}
		floor = p
	}
	return tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) == tenant.ClusterIsolationPolicyStrict, nil
}

// refuseNodeKeyLogUnderTightening is the create side of the handshake with
// a tightening to strict (tenant.IsolationTighteningReader): with the new
// database on the shared, node-keyed WAL already in the catalog, it reads
// the tightening markers and then, freshly, the tenant's policy. A
// tightening that began before the catalog write either still has its
// marker up, or removed it only after committing -- and the policy read
// that follows the marker read then sees strict -- so the create is
// refused; one that begins after it lists the new database and is refused
// instead. Reading the policy first would leave a window: a tightening
// could commit and remove its marker between the two reads. It governs a
// raft tenant and a barrier tenant served from the shared system store.
func (s *DatabaseService) refuseNodeKeyLogUnderTightening(ctx context.Context, tenantID, name string) error {
	if s.tenantInfo == nil {
		return nil
	}
	info, err := s.tenantInfo.GetTenant(ctx, tenantID)
	if err != nil {
		return err
	}
	if info == nil {
		return nil
	}
	if kind := info.EffectiveIsolationType(); kind != tenant.IsolationRaft && kind != tenant.IsolationBarrier {
		return nil
	}
	refused := &database.StrictTenantDedicatedWALRequiredError{Name: name, Tenant: tenantID}
	if r, ok := s.tenantInfo.(tenant.IsolationTighteningReader); ok {
		tightening, err := r.IsolationTightening(ctx, tenantID)
		if err != nil {
			return err
		}
		if tightening {
			return refused
		}
	}
	// Fresh: a tightening that removed its marker after the read above
	// committed strict before removing it.
	if info, err = s.tenantInfo.GetTenant(ctx, tenantID); err != nil {
		return err
	}
	strict, err := s.strictIsolation(ctx, info)
	if err != nil {
		return err
	}
	if strict {
		return refused
	}
	return nil
}

// WithPlacementStore sets the replicated placement table into which a
// dedicated-raft (IsolationRaft) database's computed Placement is persisted on
// create and removed on drop. When nil, no placement is persisted (the
// dedicated-raft database falls back to single-node, meta-derived resolution).
// WithPlacementScheduler must also be set for placement to be computed.
func WithPlacementStore(store *placement.Store) DatabaseServiceOption {
	return func(s *DatabaseService) { s.placementStore = store }
}

// WithStrictIsolationGate sets the strict-isolation activation check
// (featuregate.StrictIsolation): it returns nil once the feature is active
// cluster-wide, else the refusal (*feature.NotActiveError). CreateDatabase
// refuses a strict tenant's database with it until activation. A nil gate
// (a standalone node, which gates nothing) leaves create ungated.
func WithStrictIsolationGate(gate func() error) DatabaseServiceOption {
	return func(s *DatabaseService) { s.strictIsolationGate = gate }
}

// WithPlacementScheduler sets the load-aware scheduler used to compute a
// dedicated-raft database's replica Placement at create time and to clamp the
// requested replication factor to the cluster size. When nil, placement is not
// computed and the replication factor is not clamped to the live cluster size
// (only the static quota caps apply).
func WithPlacementScheduler(scheduler *placement.Scheduler) DatabaseServiceOption {
	return func(s *DatabaseService) { s.placementScheduler = scheduler }
}

// WithDatabaseLogger sets the structured logger used for placement and
// rollback diagnostics. Defaults to slog.Default().
func WithDatabaseLogger(logger *slog.Logger) DatabaseServiceOption {
	return func(s *DatabaseService) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithQuotaUsageRecorder sets the recorder used to increment/decrement a
// tenant's raft-group usage counter when a dedicated-raft (IsolationRaft)
// database is created or dropped, so the MaxRaftGroups quota is enforced
// per-database. When nil, raft-group usage is not recorded (the numeric quota
// Check still runs but reads a static counter).
func WithQuotaUsageRecorder(rec QuotaUsageRecorder) DatabaseServiceOption {
	return func(s *DatabaseService) { s.quotaUsage = rec }
}

// WithMoveFence sets the fence scale-up consults before it adds a replica:
// a tenant mid volume pool move is refused (see MoveFence).
func WithMoveFence(fence MoveFence) DatabaseServiceOption {
	return func(s *DatabaseService) { s.moveFence = fence }
}

// WithLocalNodeID sets the local Raft node ID, the identity this node has in
// placements: it decides whether this node leads a dedicated group. It should be set to the node's Raft address (the same value that
// appears as Replica.NodeID in the placement table).
func WithLocalNodeID(nodeID string) DatabaseServiceOption {
	return func(s *DatabaseService) { s.localNodeID = nodeID }
}

// WithRaftHost sets the Raft membership-change handle used to invite follower
// replicas immediately after a dedicated-raft (IsolationRaft) database is
// placed. When nil, the RequestAddNodeWithIdentity step is skipped and the per-node
// TenantShardReconciler converges the follower start on subsequent ticks.
func WithRaftHost(h RaftHost) DatabaseServiceOption {
	return func(s *DatabaseService) { s.SetRaftHost(h) }
}

// WithScaleLeaderWaitTimeout overrides the bounded wait (default
// defaultScaleLeaderWaitTimeout) that ScaleForTenant's scaleUp/scaleDown
// apply for the dedicated shard to report a known Raft leader before issuing
// a membership change. Primarily intended for tests exercising the
// wait/timeout paths without the full production bound.
func WithScaleLeaderWaitTimeout(timeout time.Duration) DatabaseServiceOption {
	return func(s *DatabaseService) { s.scaleLeaderWaitTimeout = timeout }
}

// DefaultDatabaseCreateTimeout bounds a database create from the service's
// side, whatever transport carried it. It matches the replica-forwarding
// bound (config.DefaultReplicaForwardingTimeout), so a create forwarded to the
// placement leader and one served where it landed answer within the same
// budget.
const DefaultDatabaseCreateTimeout = 10 * time.Second

// WithDatabaseCreateTimeout overrides the create deadline (default
// DefaultDatabaseCreateTimeout). A non-positive timeout is ignored.
func WithDatabaseCreateTimeout(timeout time.Duration) DatabaseServiceOption {
	return func(s *DatabaseService) {
		if timeout > 0 {
			s.createTimeout = timeout
		}
	}
}

// WithScaleLeaderWaitInterval overrides the poll interval (default
// defaultScaleLeaderWaitInterval) waitForShardLeaderKnown uses between
// LeaderReplicaID calls.
func WithScaleLeaderWaitInterval(interval time.Duration) DatabaseServiceOption {
	return func(s *DatabaseService) { s.scaleLeaderWaitInterval = interval }
}

// RaftHost is the narrow Raft membership-change interface needed by
// DatabaseService to invite follower replicas immediately after a
// dedicated-raft (IsolationRaft) database is placed.
//
// Errors from AddFollowerNode are non-fatal in the create flow: the shard may
// not yet be running when CreateForTenant executes (TenantShardReconciler
// materializes it asynchronously). The per-node reconciler retries
// convergence on subsequent ticks. callers inject it via WithRaftHost or
// SetRaftHost; when nil the step is silently skipped.
type RaftHost interface {
	// AddFollowerNode registers a voting replica (replicaID, raftAddr) in
	// the shard identified by shardID. The call blocks until the config
	// change commits or ctx is cancelled. An error does not fail database
	// creation; the follower reconciler and raft retries converge.
	//
	// Used ONLY for founding members at create time (CreateForTenant), where
	// every replica bootstraps together from the group's genesis
	// configuration and there is no existing quorum to transiently break.
	// scaleUp (adding a replica to an ALREADY-RUNNING group) deliberately
	// does NOT use this method -- see AddObserver.
	AddFollowerNode(ctx context.Context, shardID, replicaID uint64, raftAddr string) error

	// AddObserver registers a NON-VOTING observer (replicaID, raftAddr) in
	// the shard identified by shardID. The call blocks until the config
	// change commits or ctx is cancelled. Used exclusively by
	// DatabaseService.scaleUp to admit a dynamically added replica into an
	// ALREADY-RUNNING group: because an observer does not count toward
	// quorum, admitting it can never transiently change (and therefore never
	// breaks) the group's existing voting majority -- unlike admitting it
	// directly as a voter, which shrinks the effective majority the instant
	// the config change commits, before the new replica has any data of its
	// own to help satisfy it (the flaky quorum-break bug this method fixes;
	// see the elastic-scaling design doc §B.2/§D.4). The observer is later
	// promoted to a full voting member by TenantShardReconciler's Promoter,
	// once it has caught up, on the shard's current leader -- see
	// TenantShardReconciler.maybePromoteReadyObservers.
	AddObserver(ctx context.Context, shardID, replicaID uint64, raftAddr string) error

	// RemoveFollowerNode evicts a voting replica from the shard identified by
	// shardID. Blocks until the config change commits or ctx is cancelled.
	// Used by ScaleForTenant's scale-down path; unlike AddFollowerNode, an
	// error here fails the whole scale-down call (see selectReplicasToRemove
	// and ScaleForTenant for the failure-ordering rationale).
	RemoveFollowerNode(ctx context.Context, shardID, replicaID uint64) error

	// LeaderReplicaID returns the shard's current leader replica ID and
	// whether a leader is known. Used by ScaleForTenant's scale-down
	// replica-selection policy so the current leader is removed last.
	LeaderReplicaID(ctx context.Context, shardID uint64) (id uint64, ok bool, err error)

	// RequestLeaderTransfer asks the shard's current leader to hand off
	// leadership to targetReplicaID. Fire-and-forget: go-quicraft returns
	// once the request is accepted, and the transfer itself completes
	// asynchronously -- callers must poll LeaderReplicaID to observe
	// completion. Used by removeReplicaFromGroup to move leadership away
	// from a replica BEFORE evicting it: RemoveFollowerNode targeting the
	// CURRENT LEADER is unsafe on its own -- go-quicraft applies the config
	// change to the leader's own log and the leader steps down as soon as it
	// applies the entry locally, without necessarily waiting for the entry
	// to replicate to any surviving voter first. If the removed leader is
	// then torn down (as the placement reconciler's demotion path does
	// immediately once the placement update commits), a surviving voter
	// that never received the entry is stranded believing the OLD (larger)
	// configuration still applies, and can never win an election alone --
	// see transferLeadershipAwayFromRemoved's doc comment for the concrete
	// failure sequence this method exists to prevent.
	RequestLeaderTransfer(ctx context.Context, shardID, targetReplicaID uint64) error
}

// TenantInfoLookup resolves tenant metadata needed to route IsolationVolume
// database storage. It is satisfied by tenant.TenantServicer.
type TenantInfoLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// QuotaUsageRecorder records per-tenant resource-usage changes. It is satisfied
// by tenant.TenantServicer and is used to keep the raft-group usage counter
// accurate as dedicated-raft databases are created and dropped.
type QuotaUsageRecorder interface {
	IncrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error)
	DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error)
}

// quotaUsageCounter counts the objects a tenant already holds into its usage
// record (tenant.TenantService.CountQuotaUsage).
type quotaUsageCounter interface {
	CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error
}

// DatabaseQuotaResources returns every resource DatabaseService passes to its
// quota checker. The composer requires a registered counter for each.
func DatabaseQuotaResources() []quota.Resource {
	return []quota.Resource{
		quota.ResourceDatabases,
		quota.ResourceDedicatedWALGroups,
		quota.ResourceRaftGroups,
		quota.ResourceReplicasPerGroup,
		quota.ResourceTotalReplicas,
	}
}

// countDatabases counts tenantID's databases in the replicated catalog into
// its usage record, so one created before it was metered holds its slots. raft
// also counts the raft groups and dedicated WALs. Replicas are not counted:
// the catalog's figure is a display cache a scale may leave stale.
func (s *DatabaseService) countDatabases(ctx context.Context, tenantID string, raft bool) error {
	counter, ok := s.quotaUsage.(quotaUsageCounter)
	if !ok {
		return nil
	}
	count := func(resource quota.Resource, holds func(database.DatabaseMeta) bool) error {
		return counter.CountQuotaUsage(ctx, tenantID, resource, func(ctx context.Context) (int64, error) {
			metas, err := s.manager.TenantRecords(ctx, tenantID)
			var n int64
			for _, meta := range metas {
				if holds(meta) {
					n++
				}
			}
			return n, err
		})
	}
	if err := count(quota.ResourceDatabases, func(database.DatabaseMeta) bool { return true }); err != nil || !raft {
		return err
	}
	if err := count(quota.ResourceRaftGroups, func(m database.DatabaseMeta) bool {
		return m.Backend == database.BackendRaft
	}); err != nil {
		return err
	}
	return count(quota.ResourceDedicatedWALGroups, func(m database.DatabaseMeta) bool {
		return m.Backend == database.BackendRaft && m.DedicatedWAL
	})
}

// reserveQuota takes n units of resource from tenantID's quota. The limit is
// checked in the swap of the tenant record; a refusal there is reported as
// the *quota.ExceededError the check ahead of it returns.
func (s *DatabaseService) reserveQuota(ctx context.Context, tenantID string, resource quota.Resource, n int64) error {
	_, err := s.quotaUsage.IncrementQuotaUsage(ctx, tenantID, resource, n)
	if exceeded, ok := errors.AsType[*tenant.QuotaExceededError](err); ok {
		return &quota.ExceededError{TenantID: tenantID, Resource: resource, Current: exceeded.Current, Limit: exceeded.Limit}
	}
	return err
}

// TenantDataRootResolver resolves an IsolationVolume / IsolationRaft
// tenant's local DataRoot through its catalog Assignment -- the pool it is
// placed on, joined with its tenant-relative path onto this node's own
// mount for that pool. It is satisfied by
// (*seal.BarrierRegistry).LocalTenantDataRoot.
type TenantDataRootResolver interface {
	LocalTenantDataRoot(ctx context.Context, tenantID string) (string, error)
}

// WithTenantDataRootResolver sets the resolver CreateDatabase uses to route
// an IsolationVolume / IsolationRaft tenant's per-database DataDir under
// its catalog-resolved DataRoot. Without it, such a database's DataDir is
// never overridden and falls back to the catalog's own default (the
// system data dir), which is only correct for prefix/barrier tenants.
func WithTenantDataRootResolver(resolver TenantDataRootResolver) DatabaseServiceOption {
	return func(s *DatabaseService) { s.dataRootResolver = resolver }
}

// addObserverReplica is the observer-first "add one replica" step shared by
// DatabaseService.scaleUp (adding a batch of replicas toward a scale-up
// target, one at a time) and RebalanceService.moveTenantGroupShard (adding
// exactly one destination replica for a MOVE): persist an updated placement
// with r appended, then admit r into the dedicated Raft group as a
// NON-VOTING observer. No key is shipped to r: once the placement names it,
// r's barrier init watcher keys it from the barrier owner's signed init
// statement on its next poll (pkg/barrierinit). r must already carry State == placement.ReplicaStateObserver (set
// by the scheduler for scale-up, or explicitly by the caller for a MOVE) so
// the reconciler's Observer -> ObserverReady -> Active promotion state
// machine (TenantShardReconciler.maybePromoteToObserverReady /
// maybePromoteReadyObservers) treats it identically to a scale-up replica.
// An observer is never admitted directly as a voter: doing so can
// transiently shrink the group's effective voting quorum below what the
// already-established leader controls, before the new replica has any data
// of its own to help satisfy it -- see the elastic-scaling design doc
// §B.2/§D.4.
//
// Returns:
//   - updated: current with r appended. Equal to current, unchanged, when
//     the placement-put itself failed; otherwise reflects the just-persisted
//     state even when AddObserver subsequently failed (placement already
//     committed by that point, so a retry has something to converge from).
//   - placementFailed: true when err originated from the placement-put
//     rather than AddObserver, letting a caller that reports a step name
//     (RebalanceService.moveTenantGroupShard) distinguish the two failure
//     points.
//   - err: a fatal error from the placement-put or AddObserver. Non-nil err
//     means the caller must fail the whole operation: nothing else in
//     the system retries a config change AddObserver itself reported as
//     failed.
//
// PlacementServingSet returns the scheduler's serving-set lookup over the
// replicated placement table (placement.WithServingSet). An isolated
// tenant's serving set is the set of nodes hosting its home group
// (database.TenantHomeName); a tenant with no home group (a shared tenant)
// and the home group itself are unconfined. A table read failure fails the
// placement closed.
//
// active, when non-nil, is the strict-isolation activation check
// (featuregate.StrictIsolation): until it returns nil an isolated tenant's
// lookup fails with its refusal, so the scheduler places nothing for the
// tenant rather than placing it unconfined.
func PlacementServingSet(ps *placement.Store, active func() error) placement.ServingSetFunc {
	return func(ctx context.Context, tenantID, name string) ([]string, bool, error) {
		if ps == nil || database.IsTenantHome(name) {
			return nil, false, nil
		}
		home, err := ps.Get(ctx, tenantID, database.TenantHomeID)
		if errors.Is(err, placement.ErrPlacementNotFound) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		if active != nil {
			if aerr := active(); aerr != nil {
				return nil, false, aerr
			}
		}
		nodes := make([]string, 0, len(home.Replicas))
		for _, r := range home.Replicas {
			nodes = append(nodes, r.RaftAddr)
		}
		return nodes, true, nil
	}
}

// checkReplicaInServingSet refuses a replica of current on raftAddr with
// *placement.ServingSetError when current belongs to an isolated tenant
// whose serving set does not contain raftAddr.
func checkReplicaInServingSet(ctx context.Context, ps *placement.Store, current *placement.Placement, raftAddr string) error {
	// Ungated: this check only ever refuses a replica, and the group it
	// guards was placed through the gated scheduler lookup.
	nodes, confined, err := PlacementServingSet(ps, nil)(ctx, current.TenantID, current.Database)
	if err != nil || !confined {
		return err
	}
	return placement.CheckServingSet(nodes, current.TenantID, current.Database, raftAddr)
}

func addObserverReplica(
	ctx context.Context,
	raftHost RaftHost,
	ps *placement.Store,
	current *placement.Placement,
	r placement.Replica,
	joinGate *cluster.JoinAttestationGate,
) (updated *placement.Placement, placementFailed bool, err error) {
	// With a join-attestation gate set, refuse before anything is
	// persisted: the reconciler promotes a placed observer to a voter on
	// its own (raftPromoter), outside any AdminService, and placement
	// carries no attestation, so admitting the observer here would admit a
	// voter around the gate.
	if joinGate != nil {
		return current, false, joinGate.Admit(ctx, current.ShardID, r.ReplicaID, r.RaftAddr, "", nil)
	}
	// Refuse a replica on a node that cannot apply what the group uses
	// before anything is persisted: a refused add leaves the placement as
	// it was, so no reconciler starts a shard there.
	if _, aerr := admitReplica(raftHost, current.ShardID, r.RaftAddr); aerr != nil {
		return current, false, aerr
	}
	// An isolated tenant's group never gains a replica outside its serving
	// set, whichever path chose the node (scale-out, rebalance MOVE).
	if serr := checkReplicaInServingSet(ctx, ps, current, r.RaftAddr); serr != nil {
		return current, false, serr
	}
	updated = clonePlacementWithReplica(current, r)
	swapped, perr := ps.CompareAndSwapPlacement(ctx, current, updated)
	if perr != nil {
		return current, true, perr
	}
	if !swapped {
		return current, true, &placement.StoreError{
			TenantID:   current.TenantID,
			DatabaseID: current.DatabaseID,
			Op:         "put",
			Err:        &placement.ConflictError{},
		}
	}

	if raftHost != nil {
		if aerr := raftHost.AddObserver(ctx, updated.ShardID, r.ReplicaID, r.RaftAddr); aerr != nil {
			return updated, false, aerr
		}
	}

	return updated, false, nil
}

// removeReplicaFromGroup is the "remove one replica" step shared by
// DatabaseService.scaleDown and RebalanceService.moveTenantGroupShard: evict
// replicaID from Raft consensus, then drop it from the placement.
//
// The eviction comes first because the placement is what tears the replica
// down: every node's TenantShardReconciler stops -- and, with
// WithPurgeOnDemotion, deletes -- a local replica once its node leaves the
// placement. The eviction is a Raft config change committed by a quorum of
// the configuration it leaves, which still counts replicaID's vote. Drop the
// placement first and a group of two voters can lose the very vote that
// would commit the removal: the source's shard is stopped, the survivor can
// no longer reach a majority, its leader steps down and the removal never
// commits. Evicting first keeps replicaID running, and voting, until its own
// removal has committed.
//
// Before the eviction, a compare-and-swap of current onto itself confirms the
// caller's snapshot is still the stored entry, so a stale snapshot -- one a
// concurrent scale step or a drop's fence has replaced -- never reaches Raft
// (go-qrdb#482 round 3, finding 3). After the eviction the placement only
// records what Raft has already done, so the drop is applied to the entry as
// it then stands (placement.Store.RemoveReplica) rather than refused when a
// reconciler promotion changed it meanwhile.
//
// Returns updated (the stored entry with replicaID dropped; current on any
// failure), placementFailed (true when err originated from the placement
// rather than RemoveFollowerNode, letting a caller that reports a step name
// distinguish the two failure points), and err. A RemoveFollowerNode failure
// leaves the placement untouched, so replicaID keeps running and the caller
// can retry. A placement failure after a successful eviction leaves replicaID
// listed but out of the group; the call fails so the caller can alert or
// retry.
//
// removeReplicaFromGroup deliberately does NOT attempt to transfer
// leadership away from replicaID here, even though removing the CURRENT
// LEADER via RemoveFollowerNode without first transferring leadership away
// is unsafe (see transferLeadershipAwayFromRemoved's doc comment): RaftHost
// only ever exposes the LOCAL executing node's Raft state, and every caller
// of removeReplicaFromGroup only reaches it after confirming (via
// resolveGroupLeader/resolveMoveLeader) that the LOCAL node IS the current
// leader -- so "replicaID is the current leader" at this point can only
// ever mean "replicaID is the LOCAL node itself". Transferring leadership
// away from the local node HERE would make the local node no longer the
// leader, and the very next line's RemoveFollowerNode call -- which can
// only ever be issued by the current leader -- would then be rejected by
// go-quicraft. This case must instead be handled by the CALLER, before any
// mutation: see RebalanceService.resolveMoveLeader, which proactively
// transfers leadership away and reports itself as NOT the leader whenever
// the MOVE's source is the local node, so the whole request is forwarded
// to (and re-executed in full by) the new leader instead.
// DatabaseService.scaleDown never hits this case at all --
// selectReplicasToRemove never selects the current leader for removal
// unless it is the group's last remaining replica, which never happens
// while the RF floor (>= 1) is enforced.
func removeReplicaFromGroup(
	ctx context.Context,
	raftHost RaftHost,
	ps *placement.Store,
	current *placement.Placement,
	replicaID uint64,
) (updated *placement.Placement, placementFailed bool, err error) {
	swapped, perr := ps.CompareAndSwapPlacement(ctx, current, current)
	if perr != nil {
		return current, true, perr
	}
	if !swapped {
		return current, true, &placement.StoreError{
			TenantID:   current.TenantID,
			DatabaseID: current.DatabaseID,
			Op:         "put",
			Err:        &placement.ConflictError{},
		}
	}
	if raftHost != nil {
		if rerr := raftHost.RemoveFollowerNode(ctx, current.ShardID, replicaID); rerr != nil {
			return current, false, rerr
		}
	}
	updated, perr = ps.RemoveReplica(ctx, current, replicaID)
	if perr != nil {
		return current, true, perr
	}
	return updated, false, nil
}

const (
	// defaultLeaderTransferWaitTimeout bounds how long
	// transferLeadershipAwayFromRemoved waits for a requested leadership
	// transfer to complete before giving up.
	defaultLeaderTransferWaitTimeout = 5 * time.Second

	// defaultLeaseCheckpointBeforeTransferTimeout bounds how long
	// transferLeadershipAwayFromRemoved waits for the group's leases to be
	// checkpointed before it asks for the transfer regardless.
	defaultLeaseCheckpointBeforeTransferTimeout = 2 * time.Second

	// defaultLeaderTransferWaitInterval is the poll interval
	// transferLeadershipAwayFromRemoved uses between LeaderReplicaID calls
	// while waiting for a requested transfer to complete.
	defaultLeaderTransferWaitInterval = 100 * time.Millisecond

	// defaultLeaderTransferRetryInterval is how long awaitLeaderTransfer
	// waits for the first request before it asks once more: a quarter longer
	// than go-quicraft's default election timeout (10 ticks of 200 ms), so
	// 2.5 s. Two things last exactly that timeout, and a repeat that lands
	// inside either does nothing: the vote hold-down in which a target that
	// has just restarted ignores the leader's TimeoutNow, and the leader's own
	// record of the first transfer, which refuses another until it lapses. The
	// leader counts the second in ticks, which can run late, hence the margin.
	// RequestLeaderTransfer does not report that refusal, because Raft reaches
	// it only after the call has returned; the lease checkpoint ahead of the
	// repeat does (see leaseCheckpointBeforeRepeat). It leaves half of
	// defaultLeaderTransferWaitTimeout for the repeat to complete.
	defaultLeaderTransferRetryInterval = time.Duration(quicraftconfig.DefaultElectionRTT*quicraftconfig.DefaultRTTMillisecond) * time.Millisecond * 5 / 4
)

// transferLeadershipAwayFromRemoved requests a leadership transfer away from
// replicaID when it is currently shardID's leader, then blocks until the
// transfer completes or defaultLeaderTransferWaitTimeout elapses.
//
// RemoveFollowerNode targeting the CURRENT LEADER is unsafe on its own:
// go-quicraft applies the config change to the leader's own log and the
// leader steps down as soon as it applies the entry locally, without
// necessarily waiting for the entry to replicate to any surviving voter
// first. The caller's demotion path (TenantShardReconciler, driven by the
// placement update removeReplicaFromGroup already persisted) tears the
// removed replica down almost immediately once the config change commits --
// if that happens before the entry reaches a surviving voter, that voter is
// stranded believing the OLD (larger) configuration still applies, and can
// never win an election alone (this was observed directly: a 2-voter group
// whose leader self-removed left the surviving voter campaigning forever
// because it never received the RemoveNode entry). Transferring leadership
// away FIRST avoids the race entirely: the entry is proposed and driven to
// full replication by a leader that is NOT the one being removed.
//
// before is the placement snapshot BEFORE replicaID was dropped, used to
// locate another ACTIVE (voting) replica to transfer to -- only a voting
// member can become leader, so an OBSERVER or ObserverReady replica is
// never a valid transfer target. A no-op (nil error) when replicaID is not
// currently the leader, or when no other voting replica exists to transfer
// to (every DatabaseService.scaleDown call site is provably unaffected:
// selectReplicasToRemove never selects the current leader for removal
// unless it is the sole remaining voter, which this function also treats as
// a no-op since there is nowhere to transfer to).
//
// Before it asks for the transfer it checkpoints every lease of the group
// through host, as etcd does, so the new leader counts each lease from what it
// has left rather than from a full TTL (see LeaseService.CheckpointAll). That
// is best-effort and bounded by defaultLeaseCheckpointBeforeTransferTimeout: a
// failure is logged and the transfer goes ahead, leaving the leases where the
// periodic checkpoints put them. A nil host skips it.
//
// A target that has just restarted ignores the request, so the wait sends it
// to the same target once more, after a fresh lease checkpoint: leases go on
// running down while the first transfer lapses (see awaitLeaderTransfer). A
// target that ignores both ends in *LeaderTransferTimeoutError.
func transferLeadershipAwayFromRemoved(ctx context.Context, raftHost RaftHost, host Host, logger *slog.Logger, before *placement.Placement, shardID, replicaID uint64) error {
	leaderID, ok, err := raftHost.LeaderReplicaID(ctx, shardID)
	if err != nil || !ok || leaderID != replicaID {
		return nil
	}

	var target uint64
	for _, r := range before.Replicas {
		if r.ReplicaID != replicaID && r.State == placement.ReplicaStateActive {
			target = r.ReplicaID
			break
		}
	}
	if target == 0 {
		return nil
	}

	checkpointLeasesBeforeTransfer(ctx, host, logger, shardID)

	if terr := raftHost.RequestLeaderTransfer(ctx, shardID, target); terr != nil {
		return terr
	}

	return awaitLeaderTransfer(ctx,
		func() (uint64, bool, error) { return raftHost.LeaderReplicaID(ctx, shardID) },
		func(id uint64) bool { return id != replicaID },
		leaseCheckpointBeforeRepeat(host, logger, shardID),
		func() error { return raftHost.RequestLeaderTransfer(ctx, shardID, target) },
		&LeaderTransferTimeoutError{ShardID: shardID, FromReplicaID: replicaID, Timeout: defaultLeaderTransferWaitTimeout})
}

// awaitLeaderTransfer is the bounded wait that follows a
// RequestLeaderTransfer, which only starts the transfer. It polls leaderOf
// every defaultLeaderTransferWaitInterval and returns nil once it reports a
// leader that settled accepts. A failed or leaderless poll is a mid-election
// reading, not an answer, so it is polled again. It returns timeoutErr once
// timeoutErr.Timeout has passed without that, and ctx.Err() if ctx ends
// first.
//
// From defaultLeaderTransferRetryInterval after it starts it asks for a
// transfer that has not settled once more, through request: the leader sends
// the target one TimeoutNow per request, and a target that has just restarted
// ignores it during its vote hold-down, so a single request can lapse. Only an
// accepted repeat counts: a refused one is tried again at the next poll, until
// one is accepted or the wait ends. The refusals themselves are not returned,
// since the poll decides the outcome. A nil request never asks again.
//
// checkpoint, when not nil, runs ahead of each repeat, for at most half of the
// time left, so that it cannot use up the wait. Its error means the repeat
// must not be sent yet, and both are tried again at the next poll. Neither
// runs unless the poll names timeoutErr.FromReplicaID as the leader, which is
// read again after checkpoint: once leadership has moved, or is being decided,
// there is nothing left to ask for.
func awaitLeaderTransfer(ctx context.Context, leaderOf func() (uint64, bool, error), settled func(leaderID uint64) bool, checkpoint func(ctx context.Context, timeout time.Duration) error, request func() error, timeoutErr *LeaderTransferTimeoutError) error {
	start := time.Now()
	deadline := start.Add(timeoutErr.Timeout)
	retryAt := start.Add(defaultLeaderTransferRetryInterval)
	unmoved := func(id uint64, ok bool, err error) bool {
		return err == nil && ok && id == timeoutErr.FromReplicaID
	}
	for {
		id, ok, err := leaderOf()
		if err == nil && ok && settled(id) {
			return nil
		}
		now := time.Now()
		if now.After(deadline) {
			return timeoutErr
		}
		// With less than a poll left, nobody would see what a repeat achieves.
		left := deadline.Sub(now)
		if request != nil && !now.Before(retryAt) && left >= defaultLeaderTransferWaitInterval && unmoved(id, ok, err) {
			ready := true
			if checkpoint != nil {
				ready = checkpoint(ctx, left/2) == nil && unmoved(leaderOf())
			}
			if ready && ctx.Err() == nil && request() == nil {
				request = nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(defaultLeaderTransferWaitInterval):
		}
	}
}

// checkpointLeasesBeforeTransfer checkpoints every lease of shardID on this
// node, its leader, ahead of the first request for a leadership transfer; see
// transferLeadershipAwayFromRemoved. A failure is logged.
func checkpointLeasesBeforeTransfer(ctx context.Context, host Host, logger *slog.Logger, shardID uint64) {
	if host == nil {
		return
	}
	if err := checkpointLeases(ctx, host, shardID, defaultLeaseCheckpointBeforeTransferTimeout); err != nil {
		warnLeaseCheckpointFailed(logger, shardID, err)
	}
}

// leaseCheckpointBeforeRepeat returns the checkpoint awaitLeaderTransfer runs
// ahead of a repeated request, or nil when host is nil. Leases have run down
// since the checkpoint ahead of the first request, and a new leader would
// count them from that older one.
//
// The leader refuses proposals, a checkpoint among them, for as long as the
// first transfer is active, and would refuse the repeat for the same reason.
// The returned function reports that refusal, so the repeat waits until the
// first transfer has lapsed. Any other failure keeps the rule of the first
// request, that the transfer goes ahead, and is logged once however often the
// repeat is tried. A group without leases proposes nothing and so cannot tell.
func leaseCheckpointBeforeRepeat(host Host, logger *slog.Logger, shardID uint64) func(ctx context.Context, timeout time.Duration) error {
	if host == nil {
		return nil
	}
	warned := false
	return func(ctx context.Context, timeout time.Duration) error {
		err := checkpointLeases(ctx, host, shardID, timeout)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, quicraft.ErrTransferInProgress) {
			return err
		}
		if err != nil && !warned {
			warned = true
			warnLeaseCheckpointFailed(logger, shardID, err)
		}
		return nil
	}
}

// checkpointLeases checkpoints every lease of shardID on this node within
// timeout. A replica that holds no lessor to checkpoint answers
// *lease.NotPrimaryError, which is not a failure.
func checkpointLeases(ctx context.Context, host Host, shardID uint64, timeout time.Duration) error {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := (&LeaseService{host: host, shardID: shardID}).CheckpointAll(cctx)
	var notPrimary *lease.NotPrimaryError
	if errors.As(err, &notPrimary) {
		return nil
	}
	return err
}

// warnLeaseCheckpointFailed logs a lease checkpoint that failed ahead of a
// leadership transfer that goes ahead without it.
func warnLeaseCheckpointFailed(logger *slog.Logger, shardID uint64, err error) {
	if logger == nil {
		return
	}
	logger.Warn("lease checkpoint before leader transfer failed; transferring anyway",
		slog.Uint64("shard_id", shardID),
		slog.Any("error", err))
}

// resolveGroupLeader determines whether selfNodeID is the current Raft
// leader of the dedicated group behind placement p, consulting raftHost's
// live leader state. Shared by DatabaseService.resolveScaleLeader and
// RebalanceService.resolveMoveLeader so a scale or MOVE membership change is
// routed to the correct node with identical semantics -- see
// resolveScaleLeader's doc comment for the full return-value rationale,
// which applies unchanged here.
func resolveGroupLeader(ctx context.Context, raftHost RaftHost, selfNodeID string, p *placement.Placement) (isLocalLeader bool, leaderAddr string, err error) {
	if raftHost == nil || selfNodeID == "" {
		return true, "", nil
	}

	var local *placement.Replica
	for i := range p.Replicas {
		if p.Replicas[i].NodeID == selfNodeID {
			local = &p.Replicas[i]
			break
		}
	}
	if local == nil {
		// The local node is not a member of this dedicated group at all
		// (e.g. an RF=1 placement landed its sole replica on a different
		// node): raftHost has no local Raft state for the shard, so it
		// cannot resolve a live leader either. Redirect to any placement
		// member -- for RF=1 that member IS the leader; for RF>1 it is
		// itself a member and will re-resolve (and re-forward if needed)
		// using its own live state.
		return false, p.Replicas[0].RaftAddr, nil
	}

	leaderID, ok, lerr := raftHost.LeaderReplicaID(ctx, p.ShardID)
	if lerr != nil || !ok {
		return true, "", nil
	}
	if leaderID == local.ReplicaID {
		return true, "", nil
	}
	for i := range p.Replicas {
		if p.Replicas[i].ReplicaID == leaderID {
			return false, p.Replicas[i].RaftAddr, nil
		}
	}
	// The live leader replica ID is not present in this (possibly stale)
	// placement snapshot -- degrade to local execution rather than forward
	// to an unresolvable address.
	return true, "", nil
}

// DatabaseService implements DatabaseServicer using a database.Manager.
type DatabaseService struct {
	manager            *database.Manager
	barrierMgr         *database.DatabaseBarrierManager
	sealer             clusterseal.Sealer
	quotaChecker       quota.Checker
	entitlementChecker quota.EntitlementChecker
	tenantInfo         TenantInfoLookup
	isolationFloor     tenant.ClusterIsolationPolicyReader
	quotaUsage         QuotaUsageRecorder
	placementStore     *placement.Store
	// strictIsolationGate, when set, refuses a strict tenant's database
	// create until the strict-isolation feature is active
	// (WithStrictIsolationGate).
	strictIsolationGate func() error
	placementScheduler  *placement.Scheduler
	moveFence           MoveFence
	dataRootResolver    TenantDataRootResolver
	localNodeID         string
	raftHost            atomic.Pointer[raftHostRef]
	noRaftHostLogged    sync.Once
	// joinAttestation, when set, refuses placing a replica into a group
	// (see addObserverReplica); nil admits as before.
	joinAttestation *cluster.JoinAttestationGate
	// logReclaimer deletes a dropped database's verifiable logs; nil
	// without the verifiable-log service.
	logReclaimer LogReclaimer
	dropHook     DatabaseDropHook
	logger       *slog.Logger

	// dropReleases holds, per tenant database, the release the first fenced
	// count of a drop settled, until a drop of that incarnation succeeds
	// and runs it once (see holdDropRelease); guarded by dropReleasesMu.
	dropReleasesMu sync.Mutex
	dropReleases   map[dropReleaseName]heldDropRelease

	// scaleLeaderWaitTimeout/scaleLeaderWaitInterval bound
	// waitForShardLeaderKnown, called by scaleUp/scaleDown before issuing a
	// membership change. Defaulted in NewDatabaseService and overridable via
	// WithScaleLeaderWaitTimeout/WithScaleLeaderWaitInterval, primarily so
	// tests can exercise the wait/timeout paths without the full production
	// bound.
	scaleLeaderWaitTimeout  time.Duration
	scaleLeaderWaitInterval time.Duration

	// createTimeout bounds a database create (boundedCreate). Defaulted in
	// NewDatabaseService to DefaultDatabaseCreateTimeout and overridable
	// via WithDatabaseCreateTimeout.
	createTimeout time.Duration

	// infoReadBound bounds each best-effort read that decorates a database's
	// info (see boundedInfoRead). Defaulted in NewDatabaseService to
	// defaultInfoReadBound; a test sets it to exercise the bound quickly.
	infoReadBound time.Duration

	// compactionPolicies reaches a database's scheduled-compaction policy in
	// the database's own store; nil until the server wires it
	// (SetCompactionPolicies), and then UpdateCompactionForTenant refuses.
	compactionPolicies CompactionPolicies

	// scaleMu serializes concurrent ScaleForTenant calls to the same
	// (tenant, database) on this node -- see ScaleForTenant for the
	// concurrency rationale (§F of the elastic-scaling design). Keyed by
	// tenantID+"/"+name, values are *sync.Mutex.
	scaleMu sync.Map
}

// Compile-time interface check.
var _ DatabaseServicer = (*DatabaseService)(nil)

var _ CompactionPolicyWiring = (*DatabaseService)(nil)

// NewDatabaseService creates a new DatabaseService backed by the given manager.
func NewDatabaseService(manager *database.Manager, opts ...DatabaseServiceOption) DatabaseServicer {
	s := &DatabaseService{
		manager:                 manager,
		logger:                  slog.Default(),
		scaleLeaderWaitTimeout:  defaultScaleLeaderWaitTimeout,
		scaleLeaderWaitInterval: defaultScaleLeaderWaitInterval,
		createTimeout:           DefaultDatabaseCreateTimeout,
		infoReadBound:           defaultInfoReadBound,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// SetLocalNodeID sets the local Raft node ID after construction (see
// WithLocalNodeID). Thread-safety: this must be called before any tenant
// database creation requests are served.
func (s *DatabaseService) SetLocalNodeID(nodeID string) {
	s.localNodeID = nodeID
}

// SetRaftHost injects the Raft membership-change handle after construction.
// The daemon calls this after the raft host adapter is available (which is
// later in the startup sequence than when DatabaseService is built by
// lifecycle.BuildServices). It is safe for concurrent use with every reader
// (currentRaftHost): the tenant home watch may already be reading it.
func (s *DatabaseService) SetRaftHost(h RaftHost) {
	if h == nil {
		s.raftHost.Store(nil)
		return
	}
	s.raftHost.Store(&raftHostRef{h: h})
}

// raftHostRef boxes a RaftHost so it can be held in an atomic.Pointer.
type raftHostRef struct{ h RaftHost }

// currentRaftHost returns the raft host SetRaftHost installed, or nil
// before it has been.
func (s *DatabaseService) currentRaftHost() RaftHost {
	if ref := s.raftHost.Load(); ref != nil {
		return ref.h
	}
	return nil
}

// LogReclaimer deletes every verifiable log a dropped database held, so a
// database later created under the same name starts with no logs.
type LogReclaimer interface {
	database.DatabaseLogReclaimer
	// CheckDropDatabaseLogs refuses, before anything is fenced, a drop
	// whose logs DropDatabaseLogs could not reclaim.
	CheckDropDatabaseLogs(ctx context.Context, tenantID, database string) error
	// CheckCreateDatabaseLogs refuses a barrier-enabled create over a name
	// that already holds logs created before the database existed.
	CheckCreateDatabaseLogs(ctx context.Context, tenantID, database string) error
}

// SetLogReclaimer wires the verifiable-log service that reclaims a dropped
// database's logs. The manager runs it inside the drop's fenced teardown,
// before the catalog record is deleted and the name released
// (database.Manager.SetLogReclaimer), so a failure leaves the database
// fenced and a retried drop reclaims again (the reclaim is idempotent). Drop
// and DropForTenant check it first, so a drop it would refuse is refused
// before anything is fenced.
func (s *DatabaseService) SetLogReclaimer(r LogReclaimer) {
	s.logReclaimer = r
	if r == nil {
		s.manager.SetLogReclaimer(nil)
		return
	}
	s.manager.SetLogReclaimer(r)
}

// DatabaseDropHook releases what a tenant's database holds outside the
// database's own keyspace when DropForTenant drops it, in two steps.
// PrepareDrop runs before the drop is fenced, while the database still
// resolves, and returns the step to run once it is fenced (nil for none).
// That step runs once no write can land in the database any more -- so what
// it reads is final -- and before its data is reclaimed, and returns the
// release to run once the drop has succeeded (nil for none). A drop that
// fails, or whose outcome is unknown, never runs the release.
type DatabaseDropHook interface {
	PrepareDrop(ctx context.Context, tenantID, name string) DropFencedStep
}

// DropFencedStep is the step a DatabaseDropHook runs once the drop has
// fenced the database; it returns the release (nil for none).
type DropFencedStep func(ctx context.Context) func(context.Context)

// SetDropHook installs h on DropForTenant; nil removes it.
func (s *DatabaseService) SetDropHook(h DatabaseDropHook) {
	s.dropHook = h
	if h == nil {
		s.manager.SetDropFencedHook(nil)
		return
	}
	s.manager.SetDropFencedHook(func(ctx context.Context, _, _ string) {
		if slot, ok := ctx.Value(dropReleaseKey{}).(*dropRelease); ok && slot.fenced != nil {
			slot.release = slot.fenced(ctx)
		}
	})
}

// dropReleaseKey carries a DropForTenant's *dropRelease to the manager's
// DropFencedHook, so each drop runs only its own step.
type dropReleaseKey struct{}

// dropRelease is one drop's DatabaseDropHook state: the step PrepareDrop
// returned and the release that step returned.
type dropRelease struct {
	fenced  DropFencedStep
	release func(context.Context)
}

// dropReleaseName names a tenant's database in DatabaseService.dropReleases.
type dropReleaseName struct{ tenantID, name string }

// heldDropRelease is the release a drop's fenced step settled for one
// incarnation of a tenant's database.
type heldDropRelease struct {
	incarnation string
	release     func(context.Context)
}

// holdDropRelease keeps release, which the fenced step of a failed drop of
// this incarnation settled, for the drop that succeeds. The fenced step
// counts what the database holds before its data is reclaimed, so a retry
// of a drop that failed after the reclamation counts nothing: the release
// of the first count is the one that stays. While the database stays
// fenced nothing is created or deleted in it, so no later count of the
// same incarnation exceeds it; a fence a failed drop rolled back is
// forgotten instead (forgetDropRelease).
func (s *DatabaseService) holdDropRelease(tenantID, name, incarnation string, release func(context.Context)) {
	if release == nil {
		return
	}
	key := dropReleaseName{tenantID: tenantID, name: name}
	s.dropReleasesMu.Lock()
	defer s.dropReleasesMu.Unlock()
	if held, ok := s.dropReleases[key]; ok && held.incarnation == incarnation {
		return
	}
	if s.dropReleases == nil {
		s.dropReleases = make(map[dropReleaseName]heldDropRelease)
	}
	s.dropReleases[key] = heldDropRelease{incarnation: incarnation, release: release}
}

// takeDropRelease removes the release held for tenantID's database name
// and returns it when it was held for incarnation, so the drop of that
// incarnation that succeeds runs it, once; nil when none is held.
func (s *DatabaseService) takeDropRelease(tenantID, name, incarnation string) func(context.Context) {
	key := dropReleaseName{tenantID: tenantID, name: name}
	s.dropReleasesMu.Lock()
	defer s.dropReleasesMu.Unlock()
	held, ok := s.dropReleases[key]
	if !ok {
		return nil
	}
	delete(s.dropReleases, key)
	if held.incarnation != incarnation {
		return nil
	}
	return held.release
}

// forgetDropRelease drops the release held for tenantID's database name:
// the database it counted is open again, or its drop finished elsewhere.
func (s *DatabaseService) forgetDropRelease(tenantID, name string) {
	s.dropReleasesMu.Lock()
	defer s.dropReleasesMu.Unlock()
	delete(s.dropReleases, dropReleaseName{tenantID: tenantID, name: name})
}

// dropRolledBack reports whether err is a drop that was rolled back
// completely: the database is open again, and what a fenced step counted
// in it no longer holds.
func dropRolledBack(err error) bool {
	var fenceErr *database.KeyspaceFenceError
	if errors.As(err, &fenceErr) {
		return fenceErr.RolledBack
	}
	var reclaimErr *database.KeyspaceReclaimError
	if errors.As(err, &reclaimErr) {
		return reclaimErr.RolledBack
	}
	return false
}

// checkLogs refuses a drop whose verifiable logs the wired reclaimer could
// not reclaim. A drop with no reclaimer has no logs to reclaim; a database
// with no tenant is checked too, its logs being the system tenant's.
func (s *DatabaseService) checkLogs(ctx context.Context, tenantID, name string) error {
	if s.logReclaimer == nil {
		return nil
	}
	if err := s.logReclaimer.CheckDropDatabaseLogs(ctx, tenantID, name); err != nil {
		return fmt.Errorf("reclaim the verifiable logs of database %q: %w", name, err)
	}
	return nil
}

// checkAdoptsNoLogs refuses a barrier-enabled create in createWithCredentials
// (the system tenant's create) over a name whose group already holds
// verifiable logs: they are plaintext with no incarnation, and the barrier
// database would wrap them in its sealed store. A database without a barrier
// adopts them as before.
// A tenant's barrier create is refused by the manager before any store is written.
func (s *DatabaseService) checkAdoptsNoLogs(ctx context.Context, tenantID string, cfg database.DatabaseConfig) error {
	if cfg.Barrier == nil || !cfg.Barrier.Enabled || s.logReclaimer == nil {
		return nil
	}
	return s.logReclaimer.CheckCreateDatabaseLogs(ctx, tenantID, cfg.Name)
}

// checkCreatedAdoptsNoLogs checks again in createWithCredentials (the system
// tenant's create), once the manager has created db and
// marked its incarnation live in the drop-fence marker that guards the name's
// log writes, that the name holds no log: a log write admitted while the name
// was unheld is refused by its guard from then on, so a log this check does
// not see can no longer land. A log that landed before is left in place and
// db is rolled back, its rollback drop reclaiming no log of the name.
// A tenant's barrier create is refused by the manager before any store is written.
func (s *DatabaseService) checkCreatedAdoptsNoLogs(ctx context.Context, tenantID string, cfg database.DatabaseConfig, db *database.Database) error {
	err := s.checkAdoptsNoLogs(ctx, tenantID, cfg)
	if err == nil {
		return nil
	}
	rbCtx, cancel := database.DropRollbackContext(withRetainedDatabaseLogs(ctx))
	defer cancel()
	if rbErr := s.rollBackCreate(rbCtx, db, err); rbErr != nil {
		return errors.Join(err, rbErr)
	}
	return err
}

// retainDatabaseLogsKey marks a drop context whose reclamation leaves the
// name's logs in place.
type retainDatabaseLogsKey struct{}

// withRetainedDatabaseLogs returns ctx marked so a database drop under it
// reclaims none of the name's logs: the rollback of a create that found logs
// it must not adopt, which a drop of the new incarnation would otherwise take
// with it when they recorded no incarnation.
func withRetainedDatabaseLogs(ctx context.Context) context.Context {
	return context.WithValue(ctx, retainDatabaseLogsKey{}, true)
}

// retainsDatabaseLogs reports whether ctx was marked by withRetainedDatabaseLogs.
func retainsDatabaseLogs(ctx context.Context) bool {
	retain, _ := ctx.Value(retainDatabaseLogsKey{}).(bool)
	return retain
}

// Create creates a new database with the given configuration and returns
// its runtime information. Equivalent to CreateWithCredentials with an empty
// seal.Credentials -- barrier initialization with an empty secret only
// succeeds when cfg.Barrier is nil or not enabled.
func (s *DatabaseService) Create(cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	return s.CreateWithCredentials(context.Background(), cfg, seal.Credentials{})
}

// CreateWithCredentials creates a new database with the given configuration,
// using creds to initialize a barrier when cfg.Barrier.Enabled is true.
//
// This method is additive to DatabaseServicer (not part of the interface) so
// existing DatabaseServicer implementers and mocks are unaffected. Transport
// handlers that accept barrier credentials at create time (e.g.
// --barrier-passphrase) should type-assert the resolved DatabaseServicer for
// DatabaseCredentialCreator before falling back to plain Create.
//
// The create is bounded by the service's create deadline -- see
// boundedCreate.
func (s *DatabaseService) CreateWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	return s.boundedCreate(ctx, cfg.Name, func(ctx context.Context) (*database.DatabaseInfo, error) {
		return s.createWithCredentials(ctx, cfg, creds)
	})
}

// boundedCreate runs create under the service's create deadline
// (createTimeout), so a create whose consensus steps cannot make progress --
// no leader, a leader that cannot reach quorum -- answers with a typed,
// retryable *DatabaseCreateTimeoutError instead of holding the caller until
// the caller gives up. create rolls back what it completed on any failure,
// under a context detached from the expired one (database.DropRollbackContext:
// a rollback under the expired context would fail at once and leave the
// reservations and the half-created database behind). A
// caller whose own context ended first gets create's error as it is: the
// deadline that fired was the caller's, not the service's. A Shamir create
// refused for want of share-holder custody also keeps its own error: the node's
// configuration refused it, not the deadline, and a retry cannot succeed.
func (s *DatabaseService) boundedCreate(ctx context.Context, name string, create func(context.Context) (*database.DatabaseInfo, error)) (*database.DatabaseInfo, error) {
	createCtx, cancel := context.WithTimeout(ctx, s.createTimeout)
	defer cancel()
	info, err := create(createCtx)
	if err != nil && ctx.Err() == nil && errors.Is(createCtx.Err(), context.DeadlineExceeded) {
		var custodyErr *database.ShamirCustodyNotConfiguredError
		if errors.As(err, &custodyErr) {
			return nil, err
		}
		return nil, &DatabaseCreateTimeoutError{Name: name, Timeout: s.createTimeout, Err: err}
	}
	return info, err
}

// createWithCredentials is CreateWithCredentials without the deadline: it is
// also the system tenant's branch of createForTenantWithCredentials, which
// already runs under one.
func (s *DatabaseService) createWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	// A Shamir M-of-N the seal cannot split is refused before anything is
	// reserved or persisted; the manager checks it again in Validate.
	if err := cfg.Barrier.Validate(); err != nil {
		return nil, err
	}
	if err := RefuseEtcdNotCompiled(cfg.Protocol.Etcd); err != nil {
		return nil, err
	}
	// The topology is checked on the config the manager records, with the
	// node's database_defaults resolved (see validateRaftTopology).
	requested := cfg
	cfg = s.manager.ResolveDefaults(cfg)
	if err := s.validateRaftTopology(cfg.Name, &requested, &cfg); err != nil {
		return nil, err
	}
	if err := s.checkAdoptsNoLogs(ctx, "", cfg); err != nil {
		return nil, err
	}
	db, err := s.manager.CreateWithCredentials(ctx, cfg, creds)
	if err != nil {
		return nil, err
	}
	if err := s.checkCreatedAdoptsNoLogs(ctx, "", cfg, db); err != nil {
		return nil, err
	}
	if err := s.clearPredecessorSeal(ctx, db); err != nil {
		rbCtx, cancel := database.DropRollbackContext(ctx)
		defer cancel()
		if rbErr := s.rollBackCreate(rbCtx, db, err); rbErr != nil {
			return nil, errors.Join(err, rbErr)
		}
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// Get returns runtime information about a specific database.
func (s *DatabaseService) Get(name string) (*database.DatabaseInfo, error) {
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// List returns runtime information about all open databases, sorted by name.
func (s *DatabaseService) List() ([]database.DatabaseInfo, error) {
	return s.manager.List(), nil
}

// Drop closes and removes a database, reclaiming its shared-store keyspace,
// its barrier and its data directory. For a dedicated-raft database, it
// also commits the replicated placement drop fence before reclaiming
// anything and removes the placement entry once the drop completes -- see
// DropForTenant, which shares dropRaftPlacement/clearRaftPlacementFence/
// finishRaftPlacementTeardown, for the fence's rationale and retry
// semantics (go-qrdb#482). See database.Manager.Drop for the ordering and
// for what an interrupted drop leaves behind.
//
// The owning tenant is resolved from the local catalog because this,
// unlike DropForTenant, has no tenant-scoped context to read it from. That
// lookup fails once an earlier attempt has already removed the local
// catalog entry -- at that point the caller is retrying a drop whose
// manager-level work is done and only the placement teardown remains, but
// this entry point cannot identify WHICH tenant's placement to finish
// tearing down without it, so that retry is left to DropForTenant (which
// has the tenant from its own context) instead. It DOES succeed, however,
// when the local record is merely FENCED rather than gone -- Manager.Get
// returns *database.DroppingError in that case (a restart mid-drop reopens
// the database still fenced), and that error itself carries the tenant ID
// (go-qrdb#482 round 3): without this fallback, a retry issued after a
// restart could never resume a placement-fenced drop at all, since the
// normal lookup path is exactly what the fence refuses.
func (s *DatabaseService) Drop(ctx context.Context, name string) error {
	if err := database.CheckDroppable(name); err != nil {
		return err
	}
	tenantID, knownID := "", ""
	if db, err := s.manager.Get(name); err == nil {
		tenantID, knownID = db.TenantID(), db.ID()
	} else {
		var dropping *database.DroppingError
		if errors.As(err, &dropping) {
			tenantID = dropping.TenantID
		}
	}

	if err := s.checkLogs(ctx, tenantID, name); err != nil {
		return err
	}

	var hadPlacement, owned bool
	var databaseID string
	if tenantID != "" {
		var err error
		if databaseID, err = s.placementID(ctx, tenantID, name, knownID); err != nil {
			return err
		}
		hadPlacement, owned, err = s.dropRaftPlacement(ctx, tenantID, databaseID)
		if err != nil {
			return err
		}
		if err := s.recordDrop(ctx, tenantID, name, databaseID, hadPlacement, owned); err != nil {
			return err
		}
	}

	if err := s.manager.Drop(ctx, name); err != nil {
		if hadPlacement && owned && isReclamationFailure(err) {
			s.clearRaftPlacementFence(ctx, tenantID, databaseID)
		}
		return err
	}

	if hadPlacement {
		if err := s.markRaftPlacementDropCommitted(ctx, tenantID, databaseID); err != nil {
			return err
		}
		return s.finishDropTeardown(ctx, tenantID, name, databaseID)
	}
	return nil
}

// recordDrop writes the tenant's drop record of name (database.
// DropRecordKeyPrefix) before the manager removes the catalog record, for a
// drop with a placement to tear down. A failure to write it stops the drop
// before anything is reclaimed, rolling back a fence this drop set.
func (s *DatabaseService) recordDrop(ctx context.Context, tenantID, name, databaseID string, hadPlacement, owned bool) error {
	if !hadPlacement {
		return nil
	}
	if err := s.manager.RecordDrop(ctx, tenantID, name, databaseID); err != nil {
		if owned {
			s.clearRaftPlacementFence(ctx, tenantID, databaseID)
		}
		return err
	}
	return nil
}

// finishDropTeardown removes the placement entry of a committed drop, then
// its drop record: the record stays until nothing it names remains, so a
// retry after a failed teardown still finds the entry.
func (s *DatabaseService) finishDropTeardown(ctx context.Context, tenantID, name, databaseID string) error {
	if err := s.finishRaftPlacementTeardown(ctx, tenantID, databaseID); err != nil {
		return err
	}
	return s.manager.ClearDropRecord(ctx, tenantID, name, databaseID)
}

// placementID resolves the placement id of the tenant's database named name.
// The placement table is keyed by the opaque id the catalog record carries;
// knownID is that id when the caller holds the database's record. A caller
// without one (a drop resumed after the local record went away) finds the
// entry that names the database. An empty id with a nil error means the
// database has no placement entry.
func (s *DatabaseService) placementID(ctx context.Context, tenantID, name, knownID string) (string, error) {
	if knownID != "" || s.placementStore == nil {
		return knownID, nil
	}
	// A drop that removed the catalog record left its name-to-id mapping
	// in the tenant's drop record: the placement table alone learns names
	// from the catalog, so without it a resumed drop would find its entry
	// only through a name this process happened to cache.
	if id, err := s.manager.DroppedID(ctx, tenantID, name); err != nil {
		return "", err
	} else if id != "" {
		// A record whose entry is gone is stale (its teardown finished
		// without clearing it); the name may since have been reused.
		if _, gerr := s.placementStore.Get(ctx, tenantID, id); gerr == nil {
			return id, nil
		} else if !errors.Is(gerr, placement.ErrPlacementNotFound) {
			return "", gerr
		}
	}
	p, err := s.placementStore.GetByName(ctx, tenantID, name)
	if err != nil {
		// A resumed drop finds its own fenced entry: GetByName refuses it
		// as live and carries it in the error.
		var dpe *placement.DroppingPlacementError
		if errors.As(err, &dpe) && dpe.Placement != nil {
			return dpe.Placement.DatabaseID, nil
		}
		if errors.Is(err, placement.ErrPlacementNotFound) {
			return "", nil
		}
		return "", err
	}
	return p.DatabaseID, nil
}

// isReclamationFailure reports whether err is a failed manager-level drop
// that was rolled back COMPLETELY (database.DropRolledBack): one that never
// got past persisting its local fence, or one whose store fence and then
// local fence were both cleared again. Only then may the replicated
// placement fence be rolled back too. Every other failure -- a backend
// close, a directory removal, or a rollback whose store fence could not be
// cleared -- leaves the database fenced locally and in its store, and the
// replicated fence must stay set to match: clearing it would route every
// node's traffic to a database that refuses every write (go-qrdb#482).
func isReclamationFailure(err error) bool {
	return database.DropRolledBack(err)
}

// dropRaftPlacement commits the replicated drop fence (placement.Placement.
// Dropping) for (tenantID, name) BEFORE any reclamation runs, so every
// node's own resolution (RaftBackendFactory.Services) refuses new
// operations against the database immediately, cluster-wide -- not only on
// whichever node handles this Drop call (go-qrdb#482). This is what a
// node-local database.Manager fence cannot provide on its own for a
// dedicated-raft database: a follower's local catalog may legitimately not
// carry the entry at all, but every replica reads the same placement table.
//
// hadPlacement is true only when a placement entry was found (and
// therefore fenced): a database with no placement entry is not a
// dedicated-raft database, or placement is not wired into this
// composition, and database.Manager's own local fence already covers it
// either way. It is deliberately a different signal from "is this database
// raft-backed" (info.Backend == database.BackendRaft): a raft-backed
// database can exist with no placement store wired in at all (a
// single-node deployment with no scheduler), in which case there is
// nothing here to fence.
//
// owned reports whether THIS call performed the false-to-true transition
// (see Store.TryMarkDropping): false means another attempt -- concurrent, or
// an earlier one still live after a restart -- already owns the fence, and
// this call's caller must never be the one to clear it (go-qrdb#482 round 3,
// finding 4).
func (s *DatabaseService) dropRaftPlacement(ctx context.Context, tenantID, databaseID string) (hadPlacement, owned bool, err error) {
	if s.placementStore == nil || databaseID == "" {
		return false, false, nil
	}
	if _, err := s.placementStore.Get(ctx, tenantID, databaseID); err != nil {
		if errors.Is(err, placement.ErrPlacementNotFound) {
			return false, false, nil
		}
		return false, false, err
	}
	owned, err = s.placementStore.TryMarkDropping(ctx, tenantID, databaseID)
	if err != nil {
		return true, false, err
	}
	return true, owned, nil
}

// clearRaftPlacementFence rolls back dropRaftPlacement's fence after a
// failed manager-level drop, so the placement entry -- which still
// describes a live database -- is resolvable again. Callers MUST gate this
// on dropRaftPlacement's own owned result and on isReclamationFailure: see
// their doc comments for why an unowned fence or a non-reclamation failure
// must never reach this call (go-qrdb#482 round 3, findings 4 and 7).
//
// The failure is logged, not returned: the manager-level drop already
// failed and is what the caller reports, and a fence that failed to clear
// leaves the database in the SAME fail-closed state the failed drop already
// left it in, not a new one -- an operator retrying the drop calls
// dropRaftPlacement again regardless.
func (s *DatabaseService) clearRaftPlacementFence(ctx context.Context, tenantID, databaseID string) {
	// Under a context the failed request's cancellation cannot reach: see
	// database.DropRollbackContext.
	rollbackCtx, cancel := database.DropRollbackContext(ctx)
	defer cancel()
	if err := s.placementStore.SetDropping(rollbackCtx, tenantID, databaseID, false); err != nil {
		s.logger.Warn("failed to clear the replicated drop fence after a failed drop",
			slog.String("tenant", tenantID), slog.String("database_id", databaseID), slog.Any("error", err))
	}
}

// markRaftPlacementDropCommitted records, via Store.MarkDropCommitted, that
// this node's database-level drop just succeeded, BEFORE the placement
// entry itself is removed by finishRaftPlacementTeardown. See
// Placement.DropCommitted's doc comment for why a later retry landing on a
// different node needs this signal to tell "an earlier attempt already
// finished tearing this database down" apart from "this node never had the
// local record to begin with" (go-qrdb#482 round 3, finding 5).
//
// The failure is returned, not merely logged (round 3's second review,
// finding 8): the caller must fail the whole Drop/DropForTenant call
// rather than proceed to finishRaftPlacementTeardown regardless. If that
// deletion then ALSO fails -- or the process crashes between the two -- a
// marker that silently never got set would strand the surviving,
// DropCommitted=false placement entry exactly as finding 5 describes,
// permanently unable to prove to a later retry (on any node) that the
// local drop this entry is fenced for has, in fact, already happened.
// Reporting failure here instead forces a retry, which re-attempts this
// idempotent marker (and then the deletion) until both converge.
func (s *DatabaseService) markRaftPlacementDropCommitted(ctx context.Context, tenantID, databaseID string) error {
	return s.placementStore.MarkDropCommitted(ctx, tenantID, databaseID)
}

// raftPlacementDropAlreadyCommitted reports whether (tenantID, name)'s
// placement entry already records a completed local drop
// (Placement.DropCommitted), or has already been fully torn down (no entry
// at all -- an earlier retry finished both halves). See
// Placement.DropCommitted's doc comment: this is the signal that lets
// DropForTenant tell a legitimate retry-after-teardown apart from a request
// that reached a node which never had the local catalog record at all
// (go-qrdb#482 round 3, finding 5).
func (s *DatabaseService) raftPlacementDropAlreadyCommitted(ctx context.Context, tenantID, databaseID string) (bool, error) {
	if databaseID == "" {
		// No entry names the database: it was already removed.
		return true, nil
	}
	p, err := s.placementStore.Get(ctx, tenantID, databaseID)
	if err != nil {
		if errors.Is(err, placement.ErrPlacementNotFound) {
			return true, nil
		}
		return false, err
	}
	return p.DropCommitted, nil
}

// finishRaftPlacementTeardown removes (tenantID, name)'s placement entry --
// which also removes the Dropping fence, since the whole entry goes with
// it -- so the reconciler tears down its replicas.
//
// UNLIKE the reclamation and the manager-level drop, a failure here is NOT
// swallowed and logged: dropRaftPlacement's fence survives together with
// the entry it is part of, which is exactly what keeps every node's
// placement-based resolution refusing new operations instead of a stale
// entry that is simultaneously unreachable (the local catalog record is
// already gone) AND unrefused (nothing marks the shard as still being torn
// down). Reporting success here over that would be the same defect
// go-qrdb#412 reported for the shared-store keyspace, one layer up. The
// caller retrying the drop -- through DropForTenant, which recognizes an
// already-gone local catalog entry as "finish the placement teardown", not
// as a failure -- is what completes it.
func (s *DatabaseService) finishRaftPlacementTeardown(ctx context.Context, tenantID, databaseID string) error {
	return s.placementStore.Delete(ctx, tenantID, databaseID)
}

// UpdateProtocol updates the wire protocol configuration for the named
// database and returns the updated runtime information.
func (s *DatabaseService) UpdateProtocol(name string, protocol database.ProtocolConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateProtocol(name, protocol); err != nil {
		return nil, err
	}
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// RefuseEtcdNotCompiled returns a typed *CapabilityUnsupportedError when etcd
// is being enabled on a binary not built with qrdb_etcd, or nil otherwise
// (etcd not requested, or this binary has it). Exported so every entry point
// that can persist an EtcdConfig calls the SAME check: Create, CreateForTenant,
// UpdateEtcd and UpdateEtcdForTenant in this file (before the manager is
// reached, so nothing is ever written for a protocol this binary cannot
// serve) and cmd/qrdbd's boot-time `databases:` YAML provisioning
// (provision.go), which creates databases through *database.Manager
// directly rather than through this service -- the one caller this check
// would otherwise miss. See docs/etcd-compatibility/architecture.md's Build
// Tags section.
func RefuseEtcdNotCompiled(etcd *database.EtcdConfig) error {
	if etcd == nil || !etcd.Enabled || capabilities.Has("etcd") {
		return nil
	}
	return &CapabilityUnsupportedError{Message: "database: etcd wire protocol not compiled in: requires build tag qrdb_etcd"}
}

// UpdateEtcd updates the etcd wire protocol configuration for the named
// database and returns the updated runtime information.
func (s *DatabaseService) UpdateEtcd(name string, etcd *database.EtcdConfig) (*database.DatabaseInfo, error) {
	if err := RefuseEtcdNotCompiled(etcd); err != nil {
		return nil, err
	}
	if err := s.manager.UpdateEtcd(name, etcd); err != nil {
		return nil, err
	}
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// UpdateRaft updates the Raft consensus configuration for the named
// database and returns the updated runtime information.
func (s *DatabaseService) UpdateRaft(name string, raft *database.DatabaseRaftConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateRaft(name, raft); err != nil {
		return nil, err
	}
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// UpdateBarrier updates the encryption barrier configuration for the named
// database and returns the updated runtime information.
func (s *DatabaseService) UpdateBarrier(name string, barrier *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateBarrier(name, barrier); err != nil {
		return nil, err
	}
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// UpdateConnection updates the remote connection configuration for the named
// database and returns the updated runtime information.
func (s *DatabaseService) UpdateConnection(name string, conn *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateConnection(name, conn); err != nil {
		return nil, err
	}
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// UpdateSQL updates the SQL settings of the named database -- its
// sql.concurrency, see docs/row-locking/ -- and returns the updated runtime
// information.
func (s *DatabaseService) UpdateSQL(name string, sqlCfg *database.SQLConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateSQL(name, sqlCfg); err != nil {
		return nil, err
	}
	db, err := s.manager.Get(name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	return &info, nil
}

// authorizeDatabaseTenant verifies that the caller bound to ctx is permitted
// to perform a per-database control operation on the named database. Database
// names are a single global namespace, so a per-database barrier operation
// addressed purely by name could otherwise reach another tenant's database;
// transport RBAC scopes the caller but the service layer must independently
// fail closed (mirroring the tenant-ownership check the database.Manager
// applies to its *ForTenant methods, and the IAM cross-tenant rule).
//
// There is no cross-tenant database access. Every caller -- the system
// tenant's included -- may target only a database its own tenant owns
// (ownedDatabase); any other database answers with the same
// *database.NotFoundError a missing one gets, so the answer does not tell the
// caller which names other tenants hold. The system tenant owns the databases
// whose TenantID is the system tenant or empty (the bootstrap and legacy
// ones).
//
// It returns the database, whose record names the tenant its barrier is
// keyed by.
func (s *DatabaseService) authorizeDatabaseTenant(ctx context.Context, name string) (*database.Database, error) {
	return s.ownedDatabase(ctx, name)
}

// ownedDatabase returns the named database when the caller's tenant
// (tenant.FromContext) owns it, and *database.NotFoundError when it is
// missing or another tenant's. It is the one ownership check every
// per-database verb of this service makes, for the system tenant as for any
// other: the system tenant is confined to its own databases exactly as a
// tenant is. Node-internal components that need a database regardless of its
// owner use the database manager directly, never a caller identity.
func (s *DatabaseService) ownedDatabase(ctx context.Context, name string) (*database.Database, error) {
	return s.manager.GetOwned(name, tenant.FromContext(ctx))
}

// SealDatabase seals the encryption barrier for the named database. Only the
// tenant that owns the database may seal it, the system tenant included. Once
// the cluster has activated cluster-seal the seal is recorded and every node
// holding the database's barrier seals it.
func (s *DatabaseService) SealDatabase(ctx context.Context, name string) error {
	// Authorize ownership BEFORE consulting the barrier manager: a non-owning
	// tenant must be answered as if the database did not exist, and must never
	// learn whether the target database or its barrier even exists.
	db, err := s.authorizeDatabaseTenant(ctx, name)
	if err != nil {
		return err
	}
	// A Shamir barrier is sealed by a quorum of its holders
	// (DatabaseBarrierQuorumSubmit), never by one caller -- refused before
	// anything is recorded.
	if s.barrierMgr != nil && s.barrierMgr.RequiresQuorum(name, db.TenantID()) {
		return &database.BarrierSealError{Name: name, Err: seal.ErrShamirBarrierRequiresQuorum}
	}
	return s.sealOwnedDatabase(ctx, db)
}

// sealOwnedDatabase seals db, which the caller's tenant owns
// (authorizeDatabaseTenant has checked that): cluster-wide through the sealer
// when active -- the record first, then every node holding the database's
// barrier seals it -- on this node only otherwise, ending its streams.
func (s *DatabaseService) sealOwnedDatabase(ctx context.Context, db *database.Database) error {
	if s.barrierMgr == nil {
		return &BarrierManagerNotConfiguredError{}
	}
	if clusterseal.ActiveIn(s.sealer) {
		// A database with no barrier of its own has no key to wipe and none
		// to unseal with: a record sealing it could never be cleared.
		if _, err := s.barrierMgr.BarrierStatus(db.Name(), db.TenantID()); err != nil {
			return err
		}
		_, err := s.sealer.Seal(ctx, s.databaseBarrier(ctx, db.Name()), clusterseal.PrincipalFrom(ctx))
		return err
	}
	err := s.sealDatabaseHere(db)
	if err != nil && !isDrainTimeout(err) {
		return err
	}
	// A node-local seal ends the database's open streams and its tenant's
	// SQL sessions, as a cluster seal does: after the barrier is sealed and
	// the database marked, so a stream opening between the two finds it
	// refused. A seal whose drain ran out has sealed too, so its streams end
	// as well before its DrainTimeoutError is returned.
	if streams := clusterseal.StreamsOf(s.sealer); streams != nil {
		b := s.databaseBarrier(ctx, db.Name())
		streams.EndDatabase(b.Tenant(), b.Database(), &clusterseal.SealedError{Barrier: b})
	}
	return err
}

// SealDatabaseLocal seals, on this node, the database name owned by
// tenantID, and marks it sealed. It is the node enforcement a database seal
// record drives, and it seals only the database the record names: a database
// another tenant owns -- a name reused after a drop -- is answered as missing,
// *database.NotFoundError, and left alone. It authorizes no caller.
func (s *DatabaseService) SealDatabaseLocal(tenantID, name string) error {
	// The drop fence does not hold back a seal: a database being dropped
	// still has a key to wipe.
	db, err := s.manager.GetOwnedIgnoringFence(name, tenantID)
	if err != nil {
		return err
	}
	return s.sealDatabaseHere(db)
}

// SealBarrierDatabases seals every database barrier on this node and marks
// the databases sealed: the database half of SealWholeNode. See
// database.Manager.SealBarrierDatabases.
func (s *DatabaseService) SealBarrierDatabases() error {
	return s.manager.SealBarrierDatabases()
}

// sealDatabaseHere seals db's barrier on this node and marks the database
// sealed. Its callers have established whose database it is and carry the
// authority to seal it: an owner's seal of a non-Shamir barrier, a completed
// holder quorum, or a cluster seal record.
func (s *DatabaseService) sealDatabaseHere(db *database.Database) error {
	if s.barrierMgr == nil {
		return &BarrierManagerNotConfiguredError{}
	}
	// A *quiesce.DrainTimeoutError means the barrier sealed and its key is
	// gone with stores still in flight: the database is sealed all the same,
	// and the error still reaches the caller.
	err := s.barrierMgr.SealAuthorized(db.Name(), db.TenantID())
	if err != nil && !isDrainTimeout(err) {
		return err
	}
	// Reflect the sealed state on the Database's own status so
	// DatabaseInfo.Status (database info / database list) stays consistent
	// with the barrier registry's authoritative sealed/unsealed state.
	db.SetStatus(database.StatusSealed)
	return err
}

// isDrainTimeout reports whether err says a seal completed but its drain ran
// out, so the barrier is sealed.
func isDrainTimeout(err error) bool {
	var timeout *quiesce.DrainTimeoutError
	return errors.As(err, &timeout)
}

// UnsealDatabase unseals the encryption barrier for the named database on
// this node, owner only. When the database's cluster seal record says sealed,
// the same call clears it; if the clear cannot be written the barrier is
// sealed again and the call fails.
func (s *DatabaseService) UnsealDatabase(ctx context.Context, name string, creds seal.Credentials) error {
	db, err := s.authorizeDatabaseTenant(ctx, name)
	if err != nil {
		return err
	}
	if s.barrierMgr == nil {
		return &BarrierManagerNotConfiguredError{}
	}
	if err := s.barrierMgr.UnsealDatabase(ctx, name, db.TenantID(), creds); err != nil {
		return err
	}
	db.SetStatus(database.StatusOpen)
	return s.clearDatabaseSeal(ctx, db)
}

// DatabaseBarrierStatus returns the barrier status for the named database,
// owner only, with its cluster seal state.
func (s *DatabaseService) DatabaseBarrierStatus(ctx context.Context, name string) (*DatabaseBarrierStatusInfo, error) {
	db, err := s.authorizeDatabaseTenant(ctx, name)
	if err != nil {
		return nil, err
	}
	if s.barrierMgr == nil {
		return nil, &BarrierManagerNotConfiguredError{}
	}
	st, err := s.barrierMgr.BarrierStatus(name, db.TenantID())
	if err != nil {
		return nil, err
	}
	return &DatabaseBarrierStatusInfo{
		BarrierStatus: st,
		ClusterSeal:   clusterseal.ReportOf(s.sealer, s.databaseBarrier(ctx, name)),
	}, nil
}

// isolationBarrierDataPath maps each tenant isolation mode that serves its
// databases from a tenant-owned store to that store's description. A
// per-database barrier under one of these modes would wrap a store no request
// reads, so CreateForTenantWithCredentials refuses it with
// database.BarrierOffDataPathError.
var isolationBarrierDataPath = map[tenant.IsolationType]string{
	tenant.IsolationVolume: database.ServedByVolumeTenantStore,
	tenant.IsolationRaft:   database.ServedByRaftTenantGroup,
}

// isolationDedicatedWALDataPath maps each tenant isolation mode whose
// raft-backed databases restServiceRegistry.resolve does NOT serve through
// the database's own raft group to the store it serves them from instead. A
// volume tenant's databases share the tenant's store; a barrier tenant's
// raft-backed database never has a per-database barrier route (that route
// serves non-raft dedicated stores only), so it reaches the shared system
// store. A dedicated group and WAL there would be persisted and metered but
// never carry the database's data, so CreateForTenantWithCredentials
// refuses backend raft + DedicatedWAL with
// database.DedicatedWALOffDataPathError. Only IsolationRaft serves a
// database from its own group.
var isolationDedicatedWALDataPath = map[tenant.IsolationType]string{
	tenant.IsolationVolume:  database.ServedByVolumeTenantStore,
	tenant.IsolationBarrier: database.ServedBySharedStore,
}

// refuseObjstoreIsolation refuses an "objstore" database -- named in the
// request or defaulted by the node's database_defaults, so cfg is the
// resolved configuration -- for a tenant whose isolation serves every
// database from a tenant-owned store (isolationBarrierDataPath: volume,
// raft), before any quota reservation or store I/O (plan #1862 Q4, rulings
// 1897 and 1954): the node's bucket would hold none of the database's data.
// Any other isolated tenant, the system tenant included, may create one on
// the node's one object-storage provider. A barrier-isolated tenant's objects
// are sealed under its tenant key (EncryptorTenant), never the node's: the
// opener refuses the open while that barrier is sealed or unresolved
// (Tenant review of #2167). Only the system tenant's objects take the node key.
func refuseObjstoreIsolation(cfg database.DatabaseConfig, isolation tenant.IsolationType) error {
	if _, tenantStore := isolationBarrierDataPath[isolation]; cfg.Backend != database.BackendObjstore || !tenantStore {
		return nil
	}
	reason := database.BackendIsolationKeyNamesVisibleDataOutsideRoot
	if isolation == tenant.IsolationBarrier {
		reason = database.BackendIsolationNotSealedUnderTenantKey
	}
	return &database.BackendIsolationConflictError{Name: cfg.Name, Backend: cfg.Backend, Isolation: string(isolation), Reason: reason}
}

// resolveTenantDataRoot resolves an IsolationVolume / IsolationRaft
// tenant's local DataRoot via the configured TenantDataRootResolver.
// Returns ("", nil) when no resolver is configured or volumePool is empty
// (prefix/barrier tenant, or a composition that has not wired resolution
// yet), matching CreateDatabase's existing fallback to database.Manager's
// own default path. A configured resolver's own failure (e.g.
// *volume.PoolUnavailableError) is returned rather than swallowed: silently
// falling back to the default path would place the tenant's database
// outside its dedicated, encrypted storage.
func (s *DatabaseService) resolveTenantDataRoot(ctx context.Context, tenantID, volumePool string) (string, error) {
	if s.dataRootResolver == nil || volumePool == "" {
		return "", nil
	}
	return s.dataRootResolver.LocalTenantDataRoot(ctx, tenantID)
}

// CreateForTenant creates a new database scoped to the context's tenant
// and returns its runtime information. Equivalent to
// CreateForTenantWithCredentials with an empty seal.Credentials -- barrier
// initialization with an empty secret only succeeds when cfg.Barrier is nil
// or not enabled.
func (s *DatabaseService) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	return s.CreateForTenantWithCredentials(ctx, cfg, seal.Credentials{})
}

// CreateForTenantWithCredentials creates a new database scoped to the
// context's tenant, using creds to initialize a barrier when
// cfg.Barrier.Enabled is true, and returns its runtime information.
//
// This method is additive to DatabaseServicer (not part of the interface);
// see CreateWithCredentials and DatabaseCredentialCreator.
//
// The create is bounded by the service's create deadline -- see
// boundedCreate.
func (s *DatabaseService) CreateForTenantWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	return s.boundedCreate(ctx, cfg.Name, func(ctx context.Context) (*database.DatabaseInfo, error) {
		return s.createForTenantWithCredentials(ctx, cfg, creds)
	})
}

// createForTenantWithCredentials is CreateForTenantWithCredentials without
// the deadline.
func (s *DatabaseService) createForTenantWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	if err := cfg.Barrier.Validate(); err != nil {
		return nil, err
	}
	if err := RefuseEtcdNotCompiled(cfg.Protocol.Etcd); err != nil {
		return nil, err
	}
	if tenantid.IsSystem(tenant.FromContext(ctx)) {
		// The system tenant creates its own databases. A tenant named in
		// the request is discarded, as a tenant caller's is: no caller
		// creates a database in another tenant.
		cfg.TenantID = ""
		return s.createWithCredentials(ctx, cfg, creds)
	}
	tenantID := tenant.FromContext(ctx)

	// A caller-supplied DataDir is never trusted for a tenant-scoped create:
	// it is only ever set below, computed server-side from the tenant's own
	// registered DataRoot for IsolationVolume/IsolationRaft tenants. Every
	// other tenant (prefix/shared isolation, or an isolation tenant with no
	// DataRoot yet allocated) falls through with DataDir cleared, which
	// routes it to database.Manager's own default path. Discarding client
	// input here closes a path-traversal vector where DataDir could
	// otherwise be pointed at another database's directory, a reserved
	// system path, or anywhere outside the intended storage tree;
	// database.Manager.validateDataDir provides defense-in-depth on top of
	// this for every caller, including the system-tenant path above.
	cfg.DataDir = ""

	// IsolationVolume tenants store every database on their dedicated DataRoot
	// ({DataRoot}/databases/{db}) and run a per-tenant Raft Host. IsolationRaft
	// tenants store every database on their DataRoot too, but each database is a
	// dedicated Raft GROUP (its own shard) on the shared system Host. In both
	// cases re-verify the entitlements (defense-in-depth alongside the
	// tenant-create gate) and route the catalog DataDir under the tenant's
	// DataRoot so the on-disk location is physically isolated.
	// dedicatedRaft records that an IsolationRaft tenant forced the raft
	// backend, so an unnamed cluster mode falls back to local after the
	// node's database_defaults are resolved.
	var dedicatedRaft bool
	strictTenant := false
	// volumeTenant: a volume tenant's log is already under its own key on
	// its own host, which is what a strict policy requires (see below).
	volumeTenant := false
	// walServedBy names what serves the tenant's databases when its
	// isolation never serves one from a dedicated group and WAL (empty
	// otherwise); the refusal is applied to the resolved config below.
	walServedBy := ""
	if s.tenantInfo != nil {
		info, err := s.tenantInfo.GetTenant(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		volumeTenant = info != nil && info.EffectiveIsolationType() == tenant.IsolationVolume
		if strictTenant, err = s.strictIsolation(ctx, info); err != nil {
			return nil, err
		}
		// A volume- or raft-isolated tenant serves every database from the
		// tenant's own store, never from the per-database store a barrier
		// would wrap, so a per-database barrier there protects nothing.
		// Refused before any quota reservation or store I/O.
		if servedBy, offPath := isolationBarrierDataPath[info.EffectiveIsolationType()]; offPath && cfg.Barrier != nil && cfg.Barrier.Enabled {
			return nil, &database.BarrierOffDataPathError{Name: cfg.Name, ServedBy: servedBy}
		}
		// A dedicated group and WAL under an isolation that does not serve
		// the database from its own group would be persisted and metered
		// but never carry the database's data. Refused, not downgraded, on
		// the resolved config (a backend left to the node's defaults is
		// judged as the backend it resolves to), before the strict-tenant
		// check (a strict volume or barrier tenant gets this refusal) and
		// before any quota or store I/O.
		if servedBy, offPath := isolationDedicatedWALDataPath[info.EffectiveIsolationType()]; offPath {
			walServedBy = servedBy
		}
		// OD-7: a backend that names its data outside the tenant root
		// (objstore) breaks volume and raft isolation. Refused before any
		// quota reservation or provider I/O.
		if err := database.RefuseIsolationConflict(cfg.Name, s.manager.ResolveDefaults(cfg).Backend, info.EffectiveIsolationType()); err != nil {
			return nil, err
		}
		if err := refuseObjstoreIsolation(s.manager.ResolveDefaults(cfg), info.EffectiveIsolationType()); err != nil {
			return nil, err
		}
		switch info.IsolationType {
		case tenant.IsolationVolume:
			if s.entitlementChecker != nil {
				if err := s.entitlementChecker.CheckIsolation(ctx, tenantID, quota.IsolationModeVolume); err != nil {
					return nil, err
				}
				if err := s.entitlementChecker.CheckFeature(ctx, tenantID, quota.FeatureVolumeStorage); err != nil {
					return nil, err
				}
			}
			if root, rerr := s.resolveTenantDataRoot(ctx, tenantID, info.VolumePool); rerr != nil {
				return nil, rerr
			} else if root != "" {
				cfg.DataDir = filepath.Join(root, "databases", cfg.Name)
			}
		case tenant.IsolationRaft:
			if s.entitlementChecker != nil {
				if err := s.entitlementChecker.CheckIsolation(ctx, tenantID, quota.IsolationModeRaft); err != nil {
					return nil, err
				}
				if err := s.entitlementChecker.CheckFeature(ctx, tenantID, quota.FeatureDedicatedRaft); err != nil {
					return nil, err
				}
			}
			// Every database of an IsolationRaft tenant is a dedicated Raft group.
			// Force the raft backend and ensure a Raft config exists so the
			// Manager claims the database a cluster-wide shard ID. The cluster
			// mode is left to the node's database_defaults below; only a mode
			// neither the request nor the node names falls back to local.
			cfg.Backend = database.BackendRaft
			if cfg.Raft == nil {
				cfg.Raft = &database.DatabaseRaftConfig{}
			}
			dedicatedRaft = true
			if root, rerr := s.resolveTenantDataRoot(ctx, tenantID, info.VolumePool); rerr != nil {
				return nil, rerr
			} else if root != "" {
				cfg.DataDir = filepath.Join(root, "databases", cfg.Name)
			}
		}
	}

	// Reject an incoherent or unsupported raft topology request before any
	// quota reservation, placement, or store I/O -- see validateRaftTopology.
	// It checks the database the manager records: the node's
	// database_defaults (backend, replicas, raft block) are resolved first,
	// so a defaulted raft backend or cluster mode meets the same rules as a
	// named one. The resolved config then goes through every gate: a request
	// that omits its backend under a raft default, or its replicas under a
	// replicas default, is entitled, normalised, quota-checked and metered as
	// the database the manager records, never as the request it arrived as.
	requested := cfg
	cfg = s.manager.ResolveDefaults(cfg)
	if walServedBy != "" && cfg.Backend == database.BackendRaft && cfg.DedicatedWAL {
		return nil, &database.DedicatedWALOffDataPathError{Name: cfg.Name, Tenant: tenantID, ServedBy: walServedBy}
	}
	// A dedicated Raft group needs a real cluster mode: when neither the
	// request nor the node's database_defaults name one, the resolution
	// records none (or, with no manager defaults, leaves it empty), and the
	// IsolationRaft tenant falls back to local.
	if dedicatedRaft && requested.Raft.ClusterMode == "" && cfg.Raft != nil &&
		(cfg.Raft.ClusterMode == "" || cfg.Raft.ClusterMode == database.RaftNone) {
		cfg.Raft.ClusterMode = database.RaftLocal
	}
	if err := s.validateRaftTopology(cfg.Name, &requested, &cfg); err != nil {
		return nil, err
	}

	// Entitlement plane (consulted before the numeric quota plane): verify the
	// tenant's plan permits the requested isolation tier / dedicated feature.
	// Raft-backed databases are a dedicated tier requiring both the "raft"
	// isolation-mode entitlement and the dedicated_raft feature.
	if s.entitlementChecker != nil && cfg.Backend == database.BackendRaft {
		if err := s.entitlementChecker.CheckIsolation(ctx, tenantID, quota.IsolationModeRaft); err != nil {
			return nil, err
		}
		if err := s.entitlementChecker.CheckFeature(ctx, tenantID, quota.FeatureDedicatedRaft); err != nil {
			return nil, err
		}
	}

	// Replicas (replication factor) is meaningful only for a dedicated-raft
	// database. Default an unset/invalid value to a single replica; for any
	// other backend the field is ignored entirely so it is neither persisted
	// nor metered. Multi-node placement of those replicas is a later stage; this
	// stage only carries, validates, and quota-meters the value.
	if cfg.Backend == database.BackendRaft {
		if cfg.Replicas < 1 {
			cfg.Replicas = 1
		}
		// Clamp the requested replication factor to the live cluster size: a
		// group cannot have more voting replicas than there are nodes
		// (anti-affinity places at most one replica per node). The static
		// per-group/aggregate quota caps are enforced separately below. When no
		// scheduler is wired the cluster size is unknown and only the quota caps
		// apply.
		if s.placementScheduler != nil {
			if size := s.placementScheduler.ClusterSize(); size >= 1 && cfg.Replicas > size {
				s.logger.Info("clamping replication factor to cluster size",
					slog.String("tenant", tenantID),
					slog.String("database", cfg.Name),
					slog.Int("requested", cfg.Replicas),
					slog.Int("cluster_size", size))
				cfg.Replicas = size
			}
		}
	} else {
		cfg.Replicas = 0
	}

	// With a join-attestation gate set, a replica joins a group as a voter
	// only with an attestation, and placement carries none: a dedicated-raft
	// group of more than one replica would have its followers founded or
	// invited around the gate. Refuse it here, before any quota reservation,
	// placement or key distribution, so no reconciler starts a founder.
	if s.joinAttestation != nil && cfg.Backend == database.BackendRaft && cfg.Replicas > 1 {
		return nil, &cluster.JoinAttestationError{
			Reason: cluster.JoinAttestationMissing,
			Err:    fmt.Errorf("database %q: a %d-replica raft group is placed without join attestations; create it with one replica", cfg.Name, cfg.Replicas),
		}
	}

	if s.quotaUsage != nil {
		if err := s.countDatabases(ctx, tenantID, cfg.Backend == database.BackendRaft); err != nil {
			return nil, err
		}
	}

	// 4d Option C: a per-tenant-KEY WAL opt-in is honored only for a
	// dedicated-raft database (the tenant's own barrier encrypts the dedicated
	// WAL). Gate the opt-in on both the dedicated_wal entitlement and the
	// MaxDedicatedWALGroups quota; a non-raft request silently clears the flag so
	// it is neither persisted nor metered. An ineligible raft request fails
	// closed rather than silently downgrading, so the caller learns the opt-in
	// was rejected (a downgrade-to-shared would weaken the requested isolation
	// without notice).
	//
	// Phase 5 G1: a strict tenant never has a log under a node key, so every
	// one of its databases is a raft group on a dedicated WAL, with no
	// opt-in: a raft request without the flag is given one, and a backend
	// that cannot carry one is refused. A group whose dedicated WAL cannot
	// be opened does not start (database.TenantWALUnavailableError), never
	// falling back to the shared WAL. The forced WAL counts against
	// MaxDedicatedWALGroups but needs no dedicated_wal entitlement, as the
	// tenant's home group needs none (plan 1565, Q3 option C); an explicit
	// opt-in keeps both checks. A volume tenant's log is
	// already under its own key on its own tenant-encrypted host (the WAL
	// serving that mode), so its creates carry no per-database WAL and the
	// requirement is met by the isolation mode itself.
	if strictTenant {
		// Strict isolation phases 5 and 6 are judged by the cluster's
		// strict-isolation activation: until every member runs a binary
		// that confines and keys a strict tenant's groups, its create is
		// refused (*feature.NotActiveError) before anything is persisted.
		if s.strictIsolationGate != nil {
			if gerr := s.strictIsolationGate(); gerr != nil {
				return nil, gerr
			}
		}
	}
	forcedDedicatedWAL := false
	if strictTenant && !volumeTenant {
		if cfg.Backend != database.BackendRaft {
			return nil, &database.StrictTenantDedicatedWALRequiredError{Name: cfg.Name, Tenant: tenantID, Backend: string(cfg.Backend)}
		}
		if !cfg.DedicatedWAL {
			cfg.DedicatedWAL = true
			forcedDedicatedWAL = true
		}
	}
	if cfg.DedicatedWAL {
		if cfg.Backend != database.BackendRaft {
			cfg.DedicatedWAL = false
		} else {
			if s.entitlementChecker != nil && !forcedDedicatedWAL {
				if err := s.entitlementChecker.CheckFeature(ctx, tenantID, quota.FeatureDedicatedWAL); err != nil {
					return nil, err
				}
			}
			if s.quotaChecker != nil {
				if err := s.quotaChecker.Check(ctx, tenantID, quota.ResourceDedicatedWALGroups); err != nil {
					return nil, err
				}
			}
		}
	}

	// Numeric quota plane: database count, plus raft-group count, per-group
	// replication-factor cap, and aggregate replica budget for raft databases.
	if s.quotaChecker != nil {
		if err := s.quotaChecker.Check(ctx, tenantID, quota.ResourceDatabases); err != nil {
			return nil, err
		}
		if cfg.Backend == database.BackendRaft {
			if err := s.quotaChecker.Check(ctx, tenantID, quota.ResourceRaftGroups); err != nil {
				return nil, err
			}
			replicas := int64(cfg.Replicas)
			// Per-group cap: this single group's RF must not exceed
			// MaxReplicasPerGroup (the ResourceReplicasPerGroup current usage is
			// always zero, so this reduces to replicas <= cap when capped).
			if err := s.quotaChecker.CheckN(ctx, tenantID, quota.ResourceReplicasPerGroup, replicas); err != nil {
				return nil, err
			}
			// Aggregate budget: existing total + this group's RF must not exceed
			// MaxTotalReplicas when capped.
			if err := s.quotaChecker.CheckN(ctx, tenantID, quota.ResourceTotalReplicas, replicas); err != nil {
				return nil, err
			}
		}
	}

	// Reserve the database, and for a dedicated-raft one its raft group,
	// replicas and dedicated WAL, before creating (the Checks above read these
	// counters). Roll back every reservation if a later step fails.
	databaseReserved := false
	raftReserved := false
	replicasReserved := int64(0)
	dedicatedWALReserved := false

	// releaseReservations rolls back the quota reservations made below. It
	// is invoked when a reservation, database creation or placement
	// persistence fails, under a context detached from the create's own: a
	// create that failed because its deadline expired must still give its
	// reservations back.
	releaseReservations := func() {
		rbCtx, cancel := database.DropRollbackContext(ctx)
		defer cancel()
		if databaseReserved {
			_, _ = s.quotaUsage.DecrementQuotaUsage(rbCtx, tenantID, quota.ResourceDatabases, 1)
		}
		if raftReserved {
			_, _ = s.quotaUsage.DecrementQuotaUsage(rbCtx, tenantID, quota.ResourceRaftGroups, 1)
		}
		if replicasReserved > 0 {
			_, _ = s.quotaUsage.DecrementQuotaUsage(rbCtx, tenantID, quota.ResourceTotalReplicas, replicasReserved)
		}
		if dedicatedWALReserved {
			_, _ = s.quotaUsage.DecrementQuotaUsage(rbCtx, tenantID, quota.ResourceDedicatedWALGroups, 1)
		}
	}

	if s.quotaUsage != nil {
		if err := s.reserveQuota(ctx, tenantID, quota.ResourceDatabases, 1); err != nil {
			return nil, err
		}
		databaseReserved = true
	}
	if cfg.Backend == database.BackendRaft && s.quotaUsage != nil {
		if err := s.reserveQuota(ctx, tenantID, quota.ResourceRaftGroups, 1); err != nil {
			releaseReservations()
			return nil, err
		}
		raftReserved = true
		replicas := int64(cfg.Replicas)
		if err := s.reserveQuota(ctx, tenantID, quota.ResourceTotalReplicas, replicas); err != nil {
			releaseReservations()
			return nil, err
		}
		replicasReserved = replicas
		if cfg.DedicatedWAL {
			if err := s.reserveQuota(ctx, tenantID, quota.ResourceDedicatedWALGroups, 1); err != nil {
				releaseReservations()
				return nil, err
			}
			dedicatedWALReserved = true
		}
	}

	// Every database whose data lands on a node-keyed log takes part in the
	// strict-isolation tightening handshake, not only a shared-WAL raft
	// group: a barrier tenant's pebble or memory database is served from
	// the shared system shard (onNodeKeyLog). The manager runs the check
	// once the catalog record is written -- so a tightening that lists the
	// catalog after it is refused instead -- and before the database is
	// opened, unfenced or published, so a refused database was never
	// writable: its data cannot reach a node-keyed log the tenant's strict
	// policy forbids.
	createCtx := ctx
	if !volumeTenant && onNodeKeyLog(cfg.Backend, cfg.DataDir, cfg.Barrier, cfg.DedicatedWAL) {
		name := cfg.Name
		createCtx = database.WithCreateGuard(ctx, func(gctx context.Context) error {
			return s.refuseNodeKeyLogUnderTightening(gctx, tenantID, name)
		})
	}
	db, err := s.manager.CreateForTenantWithCredentials(createCtx, cfg, creds)
	if err != nil {
		releaseReservations()
		return nil, err
	}
	if err := s.clearPredecessorSeal(ctx, db); err != nil {
		rbCtx, cancel := database.DropRollbackContext(ctx)
		defer cancel()
		rbErr := s.rollBackCreate(rbCtx, db, err)
		releaseReservations()
		if rbErr != nil {
			return nil, errors.Join(err, rbErr)
		}
		return nil, err
	}
	info := db.Info()

	// Phase 4c-1b: for a dedicated-raft database, compute the replica placement
	// from current cluster topology and persist it in the replicated placement
	// table so the per-node reconciler (Phase 4c-1d) can materialize the
	// replicas. Computing the placement here makes the decision deterministic
	// and durable; this stage does NOT start shards across nodes. A placement
	// failure rolls the create back so the database is never left without a
	// placement entry that downstream stages depend on.
	if info.Backend == database.BackendRaft && s.placementStore != nil && s.placementScheduler != nil {
		plan, placeErr := s.persistPlacement(ctx, tenantID, &info)
		if placeErr != nil {
			rbCtx, cancel := database.DropRollbackContext(ctx)
			defer cancel()
			if dropErr := s.manager.DropForTenant(rbCtx, cfg.Name); dropErr != nil {
				s.logger.Error("failed to roll back database after placement failure",
					slog.String("tenant", tenantID),
					slog.String("database", cfg.Name),
					slog.Any("error", dropErr))
			}
			releaseReservations()
			return nil, placeErr
		}

		s.inviteReplicas(ctx, tenantID, info.Name, plan)
	}

	return &info, nil
}

// inviteReplicas does the best-effort steps that follow persisting a
// dedicated-raft placement: on the leader, adding the follower replicas to
// the group. No key is shipped: each replica keys itself from the barrier
// owner's signed init statement (pkg/barrierinit). A failure never fails
// the caller; followers reconcile and the reconciler retries.
func (s *DatabaseService) inviteReplicas(ctx context.Context, tenantID, name string, plan *placement.Placement) {
	// Phase 4c-1d (leader-side membership invite): after placement is
	// persisted the local leader calls AddFollowerNode for every follower
	// replica so the Raft group's initial config change is committed before
	// TenantShardReconciler starts materializing followers. This is an
	// optimistic best-effort step — if the dedicated shard is not yet running
	// (the reconciler materializes it asynchronously) AddFollowerNode returns
	// an error, which is logged non-fatally; the reconciler and Raft retries
	// converge. Only the leader node performs this step; followers are
	// identified as replicas whose NodeID differs from the local node ID.
	if plan == nil || s.currentRaftHost() == nil || s.localNodeID == "" {
		return
	}
	leaderReplica, leaderOK := plan.Leader()
	if !leaderOK || leaderReplica.NodeID != s.localNodeID {
		return
	}
	for _, replica := range plan.Replicas {
		if replica.NodeID == s.localNodeID {
			continue
		}
		// With a join-attestation gate set, a follower joins as a voter
		// only with an attestation, and an invite carries none: refuse
		// each one rather than add it around the gate.
		if s.joinAttestation != nil {
			s.logger.Warn("raft: follower invite refused: join attestation required",
				slog.String("tenant", tenantID),
				slog.String("database", name),
				slog.String("follower_node", replica.NodeID),
				slog.Any("error", s.joinAttestation.Admit(ctx, plan.ShardID, replica.ReplicaID, replica.RaftAddr, "", nil)))
			continue
		}
		if addErr := s.currentRaftHost().AddFollowerNode(ctx, plan.ShardID, replica.ReplicaID, replica.RaftAddr); addErr != nil {
			s.logger.Warn("raft: AddFollowerNode failed, reconciler will retry",
				slog.String("tenant", tenantID),
				slog.String("database", name),
				slog.String("follower_node", replica.NodeID),
				slog.Any("error", addErr))
		}
	}
}

// validateRaftTopology enforces that a raft-backed database's requested Raft
// cluster-mode topology is coherent with this node's configuration. It is a
// no-op for non-raft backends and for a raft-backed database with no explicit
// Raft config (the IsolationRaft branch above always defaults one).
//
//   - RaftNone paired with Backend == BackendRaft is rejected: a dedicated
//     Raft group inherently runs Raft consensus, so "none" (standalone,
//     non-raft) is an incoherent combination with a dedicated Raft backend.
//   - RaftDistributed requires the placement subsystem (WithPlacementStore +
//     WithPlacementScheduler) to be wired on this node -- the multi-node
//     replica placement, tenant-key distribution, and follower-invite
//     pipeline (see persistPlacement) that actually materializes replicas
//     across the cluster. Without it the request fails closed with
//     RaftDistributedUnavailableError instead of silently collapsing to a
//     single local replica.
//   - RaftLocal (and the unset default, which the IsolationRaft branch fills
//     in) runs the existing MVP path unchanged: when the placement subsystem
//     happens to be wired and Replicas > 1 is also requested, the request is
//     still honored via the same pipeline as today -- this method only adds
//     new, additive validation and never changes existing accepted requests.
//
// It checks resolved, the request with the node's database_defaults applied
// (database.Manager.ResolveDefaults), so a backend or cluster mode the node
// supplies is held to the same rules as one the request names. The one
// exception is a cluster mode of none the request did not name: that is the
// fallback the defaults record when neither the request nor the node names a
// cluster mode, and it passes.
func (s *DatabaseService) validateRaftTopology(name string, requested, resolved *database.DatabaseConfig) error {
	if resolved.Backend != database.BackendRaft || resolved.Raft == nil {
		return nil
	}
	cfg := resolved
	switch cfg.Raft.ClusterMode {
	case database.RaftNone:
		if requested.Raft == nil || requested.Raft.ClusterMode == "" {
			return nil
		}
		return &InvalidRaftTopologyError{
			Database: name,
			Mode:     string(cfg.Raft.ClusterMode),
			Reason:   `a dedicated raft-backed database requires cluster mode "local" or "distributed", not "none"`,
		}
	case database.RaftDistributed:
		if s.placementStore == nil || s.placementScheduler == nil {
			return &RaftDistributedUnavailableError{Database: name}
		}
	}
	return nil
}

// persistPlacement computes and stores the replica placement for a freshly
// created dedicated-raft database. The leader's DataRoot (dataDir) is recorded
// for the local node only; remote replicas receive an empty string so each
// follower resolves its own local pool path when the reconciler materializes
// the replica (Phase 4c-1d, BUG 1 fix). The computed plan is returned so the
// caller can pass it directly to the key distributor without a round-trip
// Store.Get call.
func (s *DatabaseService) persistPlacement(ctx context.Context, tenantID string, info *database.DatabaseInfo) (*placement.Placement, error) {
	rf := info.Replicas
	if rf < 1 {
		rf = 1
	}
	// The plan records no path for any replica: every node, the creating one
	// included, resolves its own replica's directory from the tenant's volume
	// pool and slot (placementRaftInfoSource's LocalRootResolver).
	plan, err := s.placementScheduler.Place(ctx, placement.PlaceRequest{
		TenantID:   tenantID,
		DatabaseID: info.ID,
		Database:   info.Name,
		ShardID:    info.ShardID,
		RF:         rf,
	})
	if err != nil {
		return nil, err
	}
	// Propagate the per-tenant-KEY WAL opt-in to every replica via the
	// replicated placement table so followers materialized by the reconciler
	// route this shard's Raft log to a tenant-barrier-encrypted dedicated WAL.
	plan.DedicatedWAL = info.DedicatedWAL
	if err := s.placementStore.Put(ctx, plan); err != nil {
		return nil, err
	}
	s.logger.Info("persisted dedicated raft placement",
		slog.String("tenant", tenantID),
		slog.String("database", info.Name),
		slog.Uint64("shard_id", plan.ShardID),
		slog.Int("rf", plan.RF),
		slog.Uint64("leader_replica_id", plan.LeaderReplicaID))
	return plan, nil
}

// GetForTenant returns runtime information about a database after verifying
// tenant ownership via the context. For a dedicated-raft (distributed
// placement) database, the reported Replicas is refreshed from the
// replicated placement table (see refreshReplicasFromPlacement) so it stays
// accurate cluster-wide after a ScaleForTenant call, which very often
// executes on a different node than the one serving this read.
func (s *DatabaseService) GetForTenant(ctx context.Context, name string) (*database.DatabaseInfo, error) {
	db, err := s.ownedDatabase(ctx, name)
	if err != nil {
		return nil, err
	}
	info := db.Info()
	s.refreshReplicasFromPlacement(ctx, &info)
	return s.withCompactionPolicy(ctx, &info)
}

// ListForTenant returns runtime information about databases owned by the
// context's tenant, sorted by name. Each dedicated-raft database's Replicas
// is refreshed from the placement table; see refreshReplicasFromPlacement.
func (s *DatabaseService) ListForTenant(ctx context.Context) ([]database.DatabaseInfo, error) {
	infos, err := s.manager.ListForTenant(ctx)
	if err != nil {
		return nil, err
	}
	for i := range infos {
		s.refreshReplicasFromPlacement(ctx, &infos[i])
	}
	return infos, nil
}

// refreshReplicasFromPlacement overrides info.Replicas (and info.ShardID)
// with the replicated placement table's current values when a placement
// entry exists for (info.TenantID, info.Name). The placement table is the
// sole cluster-wide source of truth for a dedicated-raft database's
// replication factor: info.Replicas as sourced from db.Info() only reflects
// the configuration this node opened the database with from its catalog
// record, which a ScaleForTenant call executed on a different node does not
// refresh (the dedicated group's current leader, which
// commonly is not the create node -- see ScaleForTenant). A no-op when the
// placement subsystem is not configured, the database is not raft-backed, or
// the database has no placement entry (predates placement, or was created
// with raft cluster mode "local").
func (s *DatabaseService) refreshReplicasFromPlacement(ctx context.Context, info *database.DatabaseInfo) {
	if s.placementStore == nil || info.Backend != database.BackendRaft || info.ID == "" {
		return
	}
	readCtx, cancel := s.boundedInfoRead(ctx)
	defer cancel()
	p, err := s.placementStore.Get(readCtx, info.TenantID, info.ID)
	if err != nil {
		return
	}
	info.Replicas = p.RF
	info.ShardID = p.ShardID
}

// defaultInfoReadBound bounds each best-effort read that decorates a
// database's info: the placement refresh and the compaction-policy read.
const defaultInfoReadBound = 5 * time.Second

// boundedInfoRead returns ctx bounded for one best-effort read that decorates
// a database's info. Both are linearizable reads: the placement one on the
// system shard and the compaction-policy one on the database's own shard,
// which on a raft database just created may still be electing its leader. A
// ReadIndex waits for that leader for as long as ctx lives, and a transport
// hands in a request's ctx, which often has no deadline. Unbounded, the read
// would hold the whole call past its caller's patience, when the contract of
// both reads is to degrade -- keep the local view, report the policy
// unavailable -- rather than make the database uninspectable.
func (s *DatabaseService) boundedInfoRead(ctx context.Context) (context.Context, context.CancelFunc) {
	bound := s.infoReadBound
	if bound <= 0 {
		bound = defaultInfoReadBound
	}
	return context.WithTimeout(ctx, bound)
}

// DropForTenant drops a database after verifying tenant ownership via the
// context. For a dedicated-raft (IsolationRaft) database it also commits the
// replicated placement drop fence BEFORE anything is reclaimed, releases the
// tenant's raft-group usage slot once the manager-level drop succeeds, and
// removes the placement entry last (see dropRaftPlacement,
// clearRaftPlacementFence, finishRaftPlacementTeardown, and Drop, which
// shares them) so every node's own resolution refuses new operations
// against the database for the whole of the drop, not only on the node that
// issued it (go-qrdb#482).
//
// This node must have a local record for name -- resolved via
// GetForTenantIgnoringFence, which (unlike GetForTenant) still returns the
// database while its local drop fence is set, since resuming this very
// drop's own claim is exactly the one caller the fence should never refuse
// -- before it ever touches the replicated fence. A request that reaches a
// node with NO local record at all (an ordinary, load-balanced client
// landing on a non-authoritative replica, not a retry) is refused
// immediately, UNLESS the replicated placement entry already shows
// DropCommitted (Placement.DropCommitted): that marker means an earlier
// attempt, on WHATEVER node held the record, already finished the local
// half, and this call only needs to finish the remaining placement
// teardown. Claiming the fence first and discovering the local absence only
// afterward -- the round-2 shape -- left a live database permanently fenced
// cluster-wide for a client with no guaranteed route back to the node that
// actually holds the record (go-qrdb#482 round 3, findings 6 and 9).
//
// Phase 4c: stopping the database's dedicated shard on the shared host (and
// removing its replicated data) is handled at the server layer alongside
// multi-node placement; this method releases only the on-disk catalog/dir,
// the replicated placement entry, and the quota slot.
//
// With no placement store wired in, a name with no local record still goes
// to the manager, which reclaims a stranded provisional catalog record (a
// refused create whose cleanup failed) so the name can be created again.
func (s *DatabaseService) DropForTenant(ctx context.Context, name string) error {
	if err := database.CheckDroppable(name); err != nil {
		return err
	}
	tenantID := tenant.FromContext(ctx)
	if tenantid.IsSystem(tenantID) {
		// Bookkeeping, not ownership: ownedDatabase holds the system tenant to
		// the one ownership rule like every tenant, but a system database was
		// never metered against a quota nor given a placement entry
		// (CreateForTenant serves tenants), so there is nothing to release.
		if _, err := s.ownedDatabase(ctx, name); err != nil {
			// A name with no open database may still be a stranded
			// provisional record the system tenant owns (a refused create
			// whose cleanup could not remove it): manager.DropForTenant
			// reclaims only a provisional record keyed to the system tenant
			// and returns the original *NotFoundError otherwise.
			var notFound *database.NotFoundError
			if errors.As(err, &notFound) {
				return s.manager.DropForTenant(ctx, name)
			}
			return err
		}
		return s.Drop(ctx, name)
	}

	// wasRaft/replicaCount/wasDedicatedWAL back the quota release below.
	// GetForTenantIgnoringFence -- not GetForTenant -- so a resumed drop
	// (this node's own record, still locally fenced from before a crash)
	// still reports them instead of silently skipping every quota
	// decrement (go-qrdb#482 round 3, finding 9).
	wasRaft := false
	replicaCount := 0
	wasDedicatedWAL := false
	knownID := ""
	// knownIncarnation is the incarnation of the database this drop resolved.
	// The catalog drop below is bound to it and knownID: a drop that pauses
	// after the read while another request drops the name and creates it again
	// must not delete the replacement, whose placement it never fenced.
	knownIncarnation := ""
	db, dbErr := s.manager.GetForTenantIgnoringFence(ctx, name)
	switch {
	case dbErr != nil && database.IsTenantHome(name):
		// The tenant's home group has a placement but no catalog record;
		// its placement is retired only with the tenant (RetireTenantHome).
		return dbErr
	case dbErr == nil:
		info := db.Info()
		wasRaft = info.Backend == database.BackendRaft
		replicaCount = info.Replicas
		wasDedicatedWAL = info.DedicatedWAL
		knownID = info.ID
		knownIncarnation = db.Incarnation()
	case s.placementStore != nil:
		// No local record on this node for name at all. See this method's
		// doc comment: refuse now, before the replicated fence is ever
		// touched, unless the replicated entry already proves an earlier
		// attempt finished the local half elsewhere.
		id, ierr := s.placementID(ctx, tenantID, name, "")
		if ierr != nil {
			return ierr
		}
		committed, cerr := s.raftPlacementDropAlreadyCommitted(ctx, tenantID, id)
		if cerr != nil {
			return cerr
		}
		if !committed {
			return dbErr
		}
		knownID = id
	default:
		// No placement wired in at all (a single-node deployment with no
		// scheduler): there is no replicated signal to consult. A missing
		// local record may still be a stranded provisional record (a
		// refused create whose cleanup could not remove it). Such a record
		// has no placement and no quota reservation -- the failed create
		// released them (releaseReservations) -- so the drop goes on to
		// manager.DropForTenant, whose reclaimOnNotFound returns nil when
		// it reclaimed the record and the original *NotFoundError
		// otherwise. With knownID "" the placement, drop-record and quota
		// steps between here and there are no-ops. Any other error is a
		// genuine failure.
		var notFound *database.NotFoundError
		if !errors.As(dbErr, &notFound) {
			return dbErr
		}
	}

	if err := s.checkLogs(ctx, tenantID, name); err != nil {
		return err
	}

	databaseID, err := s.placementID(ctx, tenantID, name, knownID)
	if err != nil {
		return err
	}
	// The drop hook resolves what it needs now, counts inside
	// manager.DropForTenant once the database is fenced, and releases only
	// after the drop succeeded below. A drop that fails after it counted
	// holds the release for its retry (holdDropRelease): the retry's count,
	// taken after the data was reclaimed, finds nothing to give back, so the
	// tenant's slots would otherwise stay consumed.
	release := &dropRelease{}
	if s.dropHook != nil {
		release.fenced = s.dropHook.PrepareDrop(ctx, tenantID, name)
	}
	ctx = context.WithValue(ctx, dropReleaseKey{}, release)

	hadPlacement, owned, err := s.dropRaftPlacement(ctx, tenantID, databaseID)
	if err != nil {
		return err
	}
	if err := s.recordDrop(ctx, tenantID, name, databaseID, hadPlacement, owned); err != nil {
		return err
	}

	// A create counting at the same moment must see this drop move the
	// counter, which one still at zero cannot do. The drop does not depend on
	// it: a count missed here is taken by the next create.
	if s.quotaUsage != nil {
		if cerr := s.countDatabases(ctx, tenantID, wasRaft); cerr != nil {
			s.logger.Warn("tenant databases not counted before a drop",
				slog.String("tenant", tenantID), slog.String("database", name), slog.Any("error", cerr))
		}
	}

	if err := s.dropResolvedForTenant(ctx, name, knownID, knownIncarnation); err != nil {
		if dropRolledBack(err) {
			s.forgetDropRelease(tenantID, name)
		} else {
			s.holdDropRelease(tenantID, name, knownIncarnation, release.release)
		}
		var notFound *database.NotFoundError
		var superseded *database.DropSupersededError
		if hadPlacement && (errors.As(err, &notFound) || errors.As(err, &superseded)) {
			committed, cerr := s.raftPlacementDropAlreadyCommitted(ctx, tenantID, databaseID)
			if cerr != nil {
				return cerr
			}
			if committed {
				// The local drop finished in an earlier attempt or on
				// another node, which settled its own count: a release
				// held here is dropped, an over-count rather than a
				// second release.
				s.forgetDropRelease(tenantID, name)
				return s.finishDropTeardown(ctx, tenantID, name, databaseID)
			}
			// Defense in depth: the upfront GetForTenantIgnoringFence check
			// above already refuses a request with no local record and no
			// DropCommitted proof, so manager.DropForTenant should not be
			// able to reach here with a fresh, non-committed NotFoundError.
			// Falling through to return err below reports it truthfully
			// regardless (go-qrdb#482 round 3, findings 5 and 6).
		}
		if hadPlacement && owned && isReclamationFailure(err) {
			s.clearRaftPlacementFence(ctx, tenantID, databaseID)
		}
		return err
	}

	if s.quotaUsage != nil {
		_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceDatabases, 1)
	}
	if wasRaft && s.quotaUsage != nil {
		_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceRaftGroups, 1)
		if replicaCount > 0 {
			_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTotalReplicas, int64(replicaCount))
		}
		if wasDedicatedWAL {
			_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceDedicatedWALGroups, 1)
		}
	}
	// The release an earlier, failed attempt held counted before the data
	// was reclaimed, so it wins over this attempt's count; either runs once.
	settle := release.release
	if held := s.takeDropRelease(tenantID, name, knownIncarnation); held != nil {
		settle = held
	}
	if settle != nil {
		settle(ctx)
	}

	// Phase 4c-1b: remove the database's placement entry so the reconciler
	// tears down its replicas -- see finishRaftPlacementTeardown for why a
	// failure here is no longer swallowed. markRaftPlacementDropCommitted
	// runs first so a retry that reaches finishRaftPlacementTeardown after a
	// failure here (or lands on a different node entirely) can tell this
	// drop apart from one that never actually happened -- see
	// raftPlacementDropAlreadyCommitted above.
	if hadPlacement {
		if err := s.markRaftPlacementDropCommitted(ctx, tenantID, databaseID); err != nil {
			return err
		}
		return s.finishDropTeardown(ctx, tenantID, name, databaseID)
	}
	return nil
}

// dropResolvedForTenant drops the context tenant's database name in the
// catalog. A drop that resolved a database (id, with its incarnation when this
// node holds the record) drops only that database: the name dropped and
// created again by another request in between is refused with
// *database.DropSupersededError and left alone, because this drop fenced and
// retires only the placement of the database it resolved. A drop that resolved
// no database (id "") drops by name, which reclaims a stranded provisional
// record and otherwise reports the name missing.
func (s *DatabaseService) dropResolvedForTenant(ctx context.Context, name, id, incarnation string) error {
	if id == "" {
		return s.manager.DropForTenant(ctx, name)
	}
	return s.manager.DropIncarnationForTenant(ctx, name, id, incarnation)
}

// UpdateProtocolForTenant updates the wire protocol configuration for the named
// database with tenant enforcement and returns the updated runtime information.
func (s *DatabaseService) UpdateProtocolForTenant(ctx context.Context, name string, protocol database.ProtocolConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateProtocolForTenant(ctx, name, protocol); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// UpdateEtcdForTenant updates the etcd wire protocol configuration for the named
// database with tenant enforcement and returns the updated runtime information.
func (s *DatabaseService) UpdateEtcdForTenant(ctx context.Context, name string, etcd *database.EtcdConfig) (*database.DatabaseInfo, error) {
	if err := RefuseEtcdNotCompiled(etcd); err != nil {
		return nil, err
	}
	if err := s.manager.UpdateEtcdForTenant(ctx, name, etcd); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// UpdateRaftForTenant updates the Raft consensus configuration for the named
// database with tenant enforcement and returns the updated runtime information.
func (s *DatabaseService) UpdateRaftForTenant(ctx context.Context, name string, raft *database.DatabaseRaftConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateRaftForTenant(ctx, name, raft); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// UpdateBarrierForTenant updates the encryption barrier configuration for the named
// database with tenant enforcement and returns the updated runtime information.
func (s *DatabaseService) UpdateBarrierForTenant(ctx context.Context, name string, barrier *database.DatabaseBarrierConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateBarrierForTenant(ctx, name, barrier); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// UpdateConnectionForTenant updates the remote connection configuration for the named
// database with tenant enforcement and returns the updated runtime information.
func (s *DatabaseService) UpdateConnectionForTenant(ctx context.Context, name string, conn *database.DatabaseConnectionConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateConnectionForTenant(ctx, name, conn); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// UpdateSQLForTenant updates the SQL settings of the named database with
// tenant enforcement and returns the updated runtime information.
func (s *DatabaseService) UpdateSQLForTenant(ctx context.Context, name string, sqlCfg *database.SQLConfig) (*database.DatabaseInfo, error) {
	if err := s.manager.UpdateSQLForTenant(ctx, name, sqlCfg); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// UpdateCompactionForTenant sets the scheduled-compaction policy of the named
// database and returns its updated runtime information. Every caller,
// the system tenant included, reaches only its own databases: a policy
// compacts that database's history, and no one compacts another tenant's.
//
// The policy is not catalog state. It is a replicated record in the
// database's own store, written through the database's own view
// (CompactionPolicies) as a Raft proposal, so every replica of the
// database's group holds it, a backup carries it, and whichever node leads
// the group runs it. See docs/key-value/engineering.md "Scheduled
// compaction".
func (s *DatabaseService) UpdateCompactionForTenant(ctx context.Context, name string, policy *compaction.Policy) (*database.DatabaseInfo, error) {
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return nil, err
		}
	}
	owner, err := s.manager.CompactionOwnerForTenant(ctx, name)
	if err != nil {
		return nil, err
	}
	if s.compactionPolicies == nil {
		return nil, &CompactionPolicyUnavailableError{Database: name}
	}
	if err := s.compactionPolicies.SetCompactionPolicy(ctx, owner, name, policy); err != nil {
		return nil, err
	}
	return s.GetForTenant(ctx, name)
}

// SetCompactionPolicies implements CompactionPolicyWiring: the server gives
// the service the port to databases' stores once its registry exists, before
// it serves.
func (s *DatabaseService) SetCompactionPolicies(p CompactionPolicies) {
	s.compactionPolicies = p
}

// withCompactionPolicy reports info's scheduled-compaction policy from the
// database's own store. A sealed database's views are refused by design, so
// its policy is not reported while it is sealed; nothing else is skipped --
// a store that cannot be read, or whose read outlives boundedInfoRead's
// bound, has the policy reported unavailable.
func (s *DatabaseService) withCompactionPolicy(ctx context.Context, info *database.DatabaseInfo) (*database.DatabaseInfo, error) {
	if s.compactionPolicies == nil || info.Status == database.StatusSealed {
		return info, nil
	}
	owner := info.TenantID
	if owner == "" {
		owner = tenantid.System
	}
	readCtx, cancel := s.boundedInfoRead(ctx)
	defer cancel()
	policy, err := s.compactionPolicies.CompactionPolicy(readCtx, owner, info.Name)
	if err != nil {
		// A store that cannot be read -- a degraded raft database, say, or
		// one whose shard is still electing its leader -- must not make the
		// database uninspectable, nor turn an update that committed into a
		// reported failure. The policy is reported unknown, never as off,
		// and the cause is logged.
		readErr := &CompactionPolicyReadError{Tenant: owner, Database: info.Name, Err: err}
		s.logger.Warn("database info: compaction policy unavailable",
			slog.String("tenant", owner), slog.String("database", info.Name), slog.Any("error", readErr))
		info.Compaction = nil
		info.CompactionUnavailable = true
		return info, nil
	}
	info.Compaction = policy
	return info, nil
}

// ScaleForTenant changes the replication factor of an existing dedicated-raft
// database owned by the context's tenant, adding or removing voting replicas
// without recreating the database. It reuses the same quota-enforcement path
// as CreateForTenant (quotaChecker.CheckN on ResourceReplicasPerGroup and
// ResourceTotalReplicas) so a tenant can never scale past its own quota, and
// the same placement/RaftHost primitives moveTenantGroupShard uses.
//
// targetReplicas < 1 is rejected with *ReplicaFloorError (use DropForTenant to
// remove a database entirely). targetReplicas == the current replication
// factor is an idempotent no-op that returns the current DatabaseInfo without
// touching quota or placement -- this also makes a client-side retry of a
// call that already succeeded server-side safe to repeat. A database with no
// placement entry (predates placement, or was created with Raft cluster mode
// "local") is rejected with *NotDedicatedRaftDatabaseError.
//
// Concurrent ScaleForTenant calls for the same (tenant, database) on this
// node are serialized via scaleMu so PlaceAdditional's ReplicaID assignment
// (based on the current placement's max ReplicaID) and selectReplicasToRemove
// always observe a placement no other in-flight scale call is also mutating.
// Cross-node races are excluded upstream: RequestAddNodeWithIdentity/RequestRemoveNode are
// hard-rejected on any non-leader node, and non-leader transports forward to
// the leader rather than serving the request locally.
// resolveScaleLeader determines whether the local node is the current Raft
// leader of the dedicated group behind placement p, so ScaleForTenant can
// either execute the membership change locally or return a *NotLeaderError
// that lets the calling transport forward the request to a node that can.
// This reuses the same leader-forwarding mechanism the KV PUT/DELETE paths
// already use (REST's tryForwardWrite/forwardToLeader) rather than
// inventing a second one.
//
// Unlike CreateForTenant's plan.Leader() check (which only ever needs the
// STATIC founding leader, queried immediately after placement before any
// election could have occurred), ScaleForTenant must consult the LIVE Raft
// leader via raftHost.LeaderReplicaID: a prior scale-down may have removed
// the founding leader, or an ordinary election may have moved leadership.
//
// Returns (true, "", nil) -- execute locally -- when raftHost or
// localNodeID is unset (single-node / non-clustered deployments keep
// today's local-execution behavior), when the local node is confirmed to be
// the current leader, or when the current leader cannot be determined
// locally (degrades to local execution so the underlying
// RequestAddNodeWithIdentity/RequestRemoveNode call, which performs its own leader
// check, surfaces the definitive error). Returns (false, leaderAddr, nil)
// when another node is the leader (or, when the local node is not even a
// member of the group, the address of any member): leaderAddr is always a
// RaftAddr taken from p.Replicas so the REST layer's peerAdminRegistry can
// translate it to an admin URL.
func (s *DatabaseService) resolveScaleLeader(ctx context.Context, p *placement.Placement) (isLocalLeader bool, leaderAddr string, err error) {
	return resolveGroupLeader(ctx, s.currentRaftHost(), s.localNodeID, p)
}

const (
	// defaultScaleLeaderWaitTimeout bounds how long scaleUp/scaleDown wait
	// for the dedicated shard to report a known Raft leader before issuing a
	// membership change (AddObserver/RemoveFollowerNode). At RF=1 -- the
	// common scale-up starting point -- the sole replica has not necessarily
	// campaigned and won its own single-voter election by the instant
	// ScaleForTenant executes, and go-quicraft hard-rejects a membership
	// change with "not leader for shard N, leader unknown" until that
	// election completes. waitForShardLeaderKnown polls for it instead of
	// racing it. Overridable via WithScaleLeaderWaitTimeout. AdminService's
	// membership changes and the rebalancer wait out the same election
	// with the same bound.
	defaultScaleLeaderWaitTimeout = 10 * time.Second

	// defaultScaleLeaderWaitInterval is the default poll interval used by
	// waitForShardLeaderKnown. Overridable via WithScaleLeaderWaitInterval.
	defaultScaleLeaderWaitInterval = 250 * time.Millisecond

	// MembershipLeaderWait is how long a membership change (database
	// scale, admin add/remove, rebalance move) may wait on the node that
	// serves it for the dedicated shard to elect before it answers
	// ShardLeaderTimeoutError. A node that forwards such a request to the
	// group's leader must allow at least this long on top of its own
	// forward bound, or it gives up while the leader is still waiting for
	// an election that would have let it answer.
	MembershipLeaderWait = defaultScaleLeaderWaitTimeout
)

// shardLeaderResolver is the one question waitForShardLeaderKnown asks of a
// Raft host: which replica, if any, this node currently believes leads
// shardID. RaftHost satisfies it; AdminService adapts its Host to it
// (hostLeaderResolver).
type shardLeaderResolver interface {
	LeaderReplicaID(ctx context.Context, shardID uint64) (id uint64, ok bool, err error)
}

// waitForShardLeaderKnown polls resolver.LeaderReplicaID for shardID until a
// leader is known, ctx is cancelled, or timeout elapses. Returns
// *ShardLeaderTimeoutError on timeout (not a silent success) so
// scaleUp/scaleDown and AdminService's membership changes fail closed
// instead of proceeding to a membership-change call that go-quicraft is
// certain to reject while the shard's leader is unknown.
func waitForShardLeaderKnown(ctx context.Context, resolver shardLeaderResolver, shardID uint64, timeout, interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if _, ok, err := resolver.LeaderReplicaID(ctx, shardID); err == nil && ok {
			return nil
		}
		if time.Now().After(deadline) {
			return &ShardLeaderTimeoutError{ShardID: shardID, Timeout: timeout}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

func (s *DatabaseService) ScaleForTenant(ctx context.Context, name string, targetReplicas int) (*database.DatabaseInfo, error) {
	tenantID := tenant.FromContext(ctx)

	// ScaleForTenant has no non-tenant-scoped counterpart, unlike the legacy
	// Update*ForTenant methods, since scaling was never available before
	// placement existed -- reject the system tenant explicitly rather than
	// relying on a manager lookup to do it implicitly (see below).
	if tenantid.IsSystem(tenantID) {
		return nil, &database.TenantIDRequiredError{Operation: "ScaleForTenant"}
	}

	if s.placementStore == nil || s.placementScheduler == nil {
		return nil, &RaftDistributedUnavailableError{Database: name}
	}
	// The tenant's home group has a placement but is no database: scaling it
	// is refused as for any name with no dedicated-raft placement.
	if database.IsTenantHome(name) {
		return nil, &NotDedicatedRaftDatabaseError{Database: name}
	}

	muKey := tenantID + "/" + name
	muAny, _ := s.scaleMu.LoadOrStore(muKey, &sync.Mutex{})
	mu := muAny.(*sync.Mutex) //nolint:errcheck // type assertion on a value this container only ever holds
	mu.Lock()
	defer mu.Unlock()

	// The replicated placement table is the sole cluster-wide authority for
	// a dedicated-raft database's existence, tenant ownership, and current
	// replication factor. A scale request is routed (via resolveScaleLeader
	// + NotLeaderError below) to the dedicated group's CURRENT Raft leader,
	// which is very often NOT the node that originally created the database
	// -- that node's per-node singleton *database.Manager is the only place
	// the database is registered, so requiring a manager lookup here (as a
	// prior version of this method did) 404s on every node except the
	// creator, which alone holds the catalog record and so the database id.
	// placementStore.GetByName finds the entry among the tenant's own
	// (keyed by tenantID+database id), so a successful load already proves
	// tenant ownership -- no separate manager-based ownership check is needed.
	p, err := s.placementStore.GetByName(ctx, tenantID, name)
	if err != nil {
		// GetByName never returns a fenced entry as live: a database
		// being dropped is refused, not scaled (go-qrdb#482 round 3).
		if errors.Is(err, placement.ErrPlacementDropping) {
			return nil, &database.DroppingError{Name: name, TenantID: tenantID}
		}
		if errors.Is(err, placement.ErrPlacementNotFound) {
			return nil, &NotDedicatedRaftDatabaseError{Database: name}
		}
		return nil, err
	}
	if p.Dropping || p.DropCommitted {
		// A snapshot read after the fence was set must never proceed: a
		// scale that mutates quota and Raft membership while the database
		// is being torn down would leave the drop with a moving RF to
		// reconcile against, or resurrect capacity a completed drop already
		// released (go-qrdb#482 round 3, finding 5).
		return nil, &database.DroppingError{Name: name, TenantID: tenantID}
	}

	// A membership change must be issued on the dedicated group's current
	// Raft leader: go-quicraft rejects RequestAddNodeWithIdentity/RequestRemoveNode on
	// any other member, and a node that does not host the shard at all
	// cannot even ask (quicraft.ErrShardNotFound). Resolve this ONCE, up
	// front -- before quota reservation -- so a forwarded retry performs
	// quota reservation, placement mutation, and the Raft config change all
	// on the same (leader) node rather than splitting them across a forward.
	// The REST layer's tryForwardWrite/forwardToLeader (the same mechanism
	// already used for KV PUT/DELETE) proxies the request there.
	if isLeader, leaderAddr, rerr := s.resolveScaleLeader(ctx, p); rerr != nil {
		return nil, rerr
	} else if !isLeader {
		return nil, &NotLeaderError{ShardID: p.ShardID, LeaderAddress: leaderAddr}
	}

	// db is an OPTIONAL local-enrichment source, never a requirement: it is
	// only non-nil on the node that originally created this database (or one
	// that has otherwise loaded it into its own catalog). It is commonly nil
	// on the dedicated group's leader node once a scale request has been
	// forwarded here -- the normal, expected case for a distributed
	// placement whose leader differs from the creator. scaleInfoFromPlacement
	// builds a complete DatabaseInfo directly from placement when db is nil.
	db, _ := s.manager.GetForTenant(ctx, name)

	if targetReplicas < 1 {
		return nil, &ReplicaFloorError{Database: name, Requested: targetReplicas}
	}
	if targetReplicas == p.RF {
		return scaleInfoFromPlacement(db, p), nil
	}

	if targetReplicas > p.RF {
		return s.scaleUp(ctx, tenantID, name, db, p, targetReplicas, targetReplicas-p.RF)
	}
	return s.scaleDown(ctx, tenantID, name, db, p, targetReplicas, p.RF-targetReplicas)
}

// scaleInfoFromPlacement builds the *database.DatabaseInfo returned by
// ScaleForTenant (and its scaleUp/scaleDown helpers). When db is non-nil
// (the local per-node manager singleton happens to hold this database), its
// info is enriched with db.Info() and Replicas/ShardID are refreshed from p
// so the response always reports the just-applied (or concurrently changed)
// replication factor rather than this node's possibly stale open copy of the catalog record.
// When db is nil -- the common case for a distributed dedicated-raft
// database, since a scale request executes on the dedicated group's CURRENT
// leader, which very often never created the database in its own singleton
// manager -- info is built directly from placement, the sole cluster-wide
// source of truth for this database's identity and replication factor.
func scaleInfoFromPlacement(db *database.Database, p *placement.Placement) *database.DatabaseInfo {
	if db != nil {
		info := db.Info()
		info.Replicas = p.RF
		info.ShardID = p.ShardID
		return &info
	}
	return &database.DatabaseInfo{
		TenantID: p.TenantID,
		Name:     p.Database,
		Backend:  database.BackendRaft,
		Status:   database.StatusOpen,
		ShardID:  p.ShardID,
		Replicas: p.RF,
	}
}

// scaleUp implements the observer-first B.2 scale-up sequence (see the
// elastic-scaling design doc §B.2/§D.4): quota check, quota reserve,
// PlaceAdditional, then per new replica (ascending ReplicaID, one at a time)
// placement-put -> AddObserver. The new replica's node keys the tenant's
// barrier itself; no key is sent to it. Each new replica is
// admitted as a NON-VOTING observer, never directly as a voter: adding a
// voter to a small group can transiently shrink the effective quorum below
// what the ALREADY-established leader controls (RF=1 -> 2 requires 2/2
// votes the instant the config change commits, but the brand-new replica
// cannot vote until it has caught up), causing an election storm on every
// scale-up that outraces the new replica's snapshot catch-up. An observer
// never counts toward quorum, so admitting one can never break it. Promotion
// to a full voting member happens asynchronously afterward, off this
// request path, via TenantShardReconciler's Observer -> ObserverReady (self
// -reported by the replica's own host once caught up) -> Active (performed
// by the shard's current leader) state machine -- see
// TenantShardReconciler.maybePromoteToObserverReady/maybePromoteReadyObservers.
//
// Placement is persisted before the add: the new replica's node starts the
// shard from its own copy of the replicated placement table. A placement-put
// OR AddObserver failure fails the call and stops processing further
// replicas: nothing else in the system retries a config change
// that RequestAddObserverWithIdentity itself reported as failed, so silently continuing
// here would return a false success to the caller while the replica never
// actually joined the group. Only the unconsumed portion of the quota
// reservation (delta - the number of replicas actually persisted to
// placement AND admitted as observers) is rolled back, so a
// partially-applied scale-up plus a retry never double-reserves.
func (s *DatabaseService) scaleUp(ctx context.Context, tenantID, name string, db *database.Database, p *placement.Placement, targetReplicas, delta int) (*database.DatabaseInfo, error) {
	// A tenant mid volume pool move keeps its replica set until the move
	// ends: a replica added now gets no copy step (volume.TenantMovingReplicaError).
	if err := s.checkMoveFence(ctx, tenantID); err != nil {
		return nil, err
	}
	if s.quotaChecker != nil {
		if err := s.quotaChecker.CheckN(ctx, tenantID, quota.ResourceReplicasPerGroup, int64(targetReplicas)); err != nil {
			return nil, err
		}
		if err := s.quotaChecker.CheckN(ctx, tenantID, quota.ResourceTotalReplicas, int64(delta)); err != nil {
			return nil, err
		}
	}

	// With a join-attestation gate set, addObserverReplica refuses every
	// replica this scale would add (placement carries no attestation):
	// refuse with its refusal now, before the leader wait, the quota
	// reservation and the placement plan, so a refused scale-up reserves
	// nothing.
	if s.joinAttestation != nil {
		return nil, s.joinAttestation.Admit(ctx, p.ShardID, placement.MaxReplicaID(p)+1, "", "", nil)
	}

	// AddObserver below is hard-rejected by go-quicraft until the shard
	// reports a known Raft leader. At RF=1 -- the common scale-up starting
	// point -- the sole replica has not necessarily campaigned and won its
	// own single-voter election by the instant ScaleForTenant executes, so
	// wait for that election to complete before reserving quota or computing
	// a placement plan that would otherwise go unused. Fails closed with a
	// typed error (no quota reservation, no placement mutation) rather than
	// racing an election that has not yet settled.
	if s.currentRaftHost() != nil {
		if err := waitForShardLeaderKnown(ctx, s.currentRaftHost(), p.ShardID, s.scaleLeaderWaitTimeout, s.scaleLeaderWaitInterval); err != nil {
			return nil, err
		}
	}

	// An isolated tenant's replicas are confined to its home group's nodes
	// (PlacementServingSet): grow the home group observer-first onto nodes
	// that joined, or replaced an original node, since it was placed, so the
	// scale can use them. A tenant with no home group is unconfined.
	if _, gerr := s.GrowTenantHome(ctx, tenantID); gerr != nil && !errors.Is(gerr, placement.ErrPlacementNotFound) {
		return nil, gerr
	}

	reserved := false
	if s.quotaUsage != nil {
		if _, err := s.quotaUsage.IncrementQuotaUsage(ctx, tenantID, quota.ResourceTotalReplicas, int64(delta)); err != nil {
			return nil, err
		}
		reserved = true
	}

	plan, err := s.placementScheduler.PlaceAdditional(ctx, p, delta)
	if err != nil {
		if reserved {
			_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTotalReplicas, int64(delta))
		}
		return nil, err
	}

	baseMaxID := placement.MaxReplicaID(p)
	newReplicas := make([]placement.Replica, 0, delta)
	for _, r := range plan.Replicas {
		if r.ReplicaID > baseMaxID {
			newReplicas = append(newReplicas, r)
		}
	}
	sort.Slice(newReplicas, func(i, j int) bool { return newReplicas[i].ReplicaID < newReplicas[j].ReplicaID })

	current := p
	var added int
	var loopErr error
	for _, r := range newReplicas {
		// The move fence is read again before each add: a move admitted
		// mid-loop refuses the rest.
		if err := s.checkMoveFence(ctx, tenantID); err != nil {
			loopErr = err
			break
		}
		updated, _, err := addObserverReplica(ctx, s.currentRaftHost(), s.placementStore, current, r, s.joinAttestation)
		current = updated
		if err != nil {
			loopErr = err
			break
		}
		added++
	}

	if reserved {
		if unconsumed := int64(delta - added); unconsumed > 0 {
			_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTotalReplicas, unconsumed)
		}
	}

	// The local per-node manager singleton is a best-effort display cache,
	// never a requirement: it is only non-nil on the node that originally
	// created this database, which very often is not the node that just
	// executed this scale (see ScaleForTenant). The placement table's RF
	// (current.RF) is the authoritative, cluster-wide value; a missing local
	// manager entry must never fail an otherwise-successful scale.
	if added > 0 && db != nil {
		if err := s.manager.UpdateReplicasForTenant(ctx, name, current.RF); err != nil {
			s.logger.Warn("database: local manager UpdateReplicasForTenant failed after scale-up (best-effort; the placement table's RF is authoritative)",
				slog.String("tenant", tenantID),
				slog.String("database", name),
				slog.Any("error", err))
		}
	}

	if loopErr != nil {
		return nil, loopErr
	}

	return scaleInfoFromPlacement(db, current), nil
}

// checkMoveFence answers the composed MoveFence's refusal for tenantID, nil
// when no fence is composed or the tenant is not moving.
func (s *DatabaseService) checkMoveFence(ctx context.Context, tenantID string) error {
	if s.moveFence == nil {
		return nil
	}
	return s.moveFence(ctx, tenantID)
}

// scaleDown implements the C.3 scale-down sequence: no quota check (freeing
// capacity never violates a cap), selectReplicasToRemove picks removeCount
// replicas (leader last), then per replica (one at a time)
// RemoveFollowerNode -> placement-update (see removeReplicaFromGroup for why
// Raft goes first). Unlike scale-up's AddObserver, a RemoveFollowerNode error
// fails the whole call (the placement still lists the replica, which keeps
// running; the caller retries). Whatever prefix of
// removals did succeed is still persisted (manager.UpdateReplicasForTenant + quota
// decrement for the actually-removed count), so a retry converges rather than
// double-applying.
func (s *DatabaseService) scaleDown(ctx context.Context, tenantID, name string, db *database.Database, p *placement.Placement, targetReplicas, removeCount int) (*database.DatabaseInfo, error) {
	var leaderReplicaID uint64
	if s.currentRaftHost() != nil {
		// RemoveFollowerNode below is hard-rejected by go-quicraft until the
		// shard reports a known Raft leader (see scaleUp's identical wait for
		// the rationale). Fail closed with a typed error before any
		// placement mutation rather than racing an election that has not yet
		// settled.
		if err := waitForShardLeaderKnown(ctx, s.currentRaftHost(), p.ShardID, s.scaleLeaderWaitTimeout, s.scaleLeaderWaitInterval); err != nil {
			return nil, err
		}
		if id, ok, err := s.currentRaftHost().LeaderReplicaID(ctx, p.ShardID); err == nil && ok {
			leaderReplicaID = id
		}
	}

	toRemove := selectReplicasToRemove(p, removeCount, leaderReplicaID)

	current := p
	var removed int
	var loopErr error
	for _, r := range toRemove {
		updated, _, err := removeReplicaFromGroup(ctx, s.currentRaftHost(), s.placementStore, current, r.ReplicaID)
		current = updated
		if err != nil {
			loopErr = err
			break
		}
		removed++
	}

	if removed > 0 {
		// See scaleUp's identical comment: the local manager entry is a
		// best-effort display cache, never a requirement -- the placement
		// table's RF (current.RF) is authoritative.
		if db != nil {
			if err := s.manager.UpdateReplicasForTenant(ctx, name, current.RF); err != nil {
				s.logger.Warn("database: local manager UpdateReplicasForTenant failed after scale-down (best-effort; the placement table's RF is authoritative)",
					slog.String("tenant", tenantID),
					slog.String("database", name),
					slog.Any("error", err))
			}
		}
		if s.quotaUsage != nil {
			_, _ = s.quotaUsage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTotalReplicas, int64(removed))
		}
	}

	if loopErr != nil {
		return nil, loopErr
	}

	return scaleInfoFromPlacement(db, current), nil
}

// selectReplicasToRemove picks removeCount replicas to evict from p, ordered
// so every non-leader replica (descending ReplicaID -- newest-added-first,
// naturally undoing the most recent scale-ups before touching founding
// members) is removed before the current leader (leaderReplicaID, from
// RaftHost.LeaderReplicaID). The leader is appended last and is only ever
// actually selected when removeCount reaches the full replica count (out of
// ScaleForTenant's reach: the floor validation in ScaleForTenant guarantees
// removeCount <= len(p.Replicas)-1, so the leader is never returned by a
// valid call -- it is simply guaranteed to be the very last candidate if the
// caller ever did ask for all of them). leaderReplicaID == 0 (no known
// leader) degrades gracefully to plain descending-ReplicaID order.
func selectReplicasToRemove(p *placement.Placement, removeCount int, leaderReplicaID uint64) []placement.Replica {
	candidates := make([]placement.Replica, len(p.Replicas))
	copy(candidates, p.Replicas)
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].ReplicaID > candidates[j].ReplicaID })

	ordered := make([]placement.Replica, 0, len(candidates))
	var leader *placement.Replica
	for i := range candidates {
		if candidates[i].ReplicaID == leaderReplicaID {
			l := candidates[i]
			leader = &l
			continue
		}
		ordered = append(ordered, candidates[i])
	}
	if leader != nil {
		ordered = append(ordered, *leader)
	}

	if removeCount > len(ordered) {
		removeCount = len(ordered)
	}
	return ordered[:removeCount]
}
