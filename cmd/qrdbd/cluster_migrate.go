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

package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// clusterMigReconcileInterval is how often each node polls the coordination
// store for migration work it owes (and, on the leader, reaps completed
// migrations). The clustermig records are small and the pass is idempotent, so a
// short interval keeps a rolling migration progressing without a watch. It is a
// var (not const) only so tests can shorten it; production never reassigns it.
var clusterMigReconcileInterval = 3 * time.Second

// runClusterMigReconciler runs the per-node reconciliation loop until ctx is
// cancelled: each tick it performs any local recycle this node owes, then (only
// the leader actually acts) reaps completed migration records so the coordination
// state does not accumulate.
func runClusterMigReconciler(ctx context.Context, r *clustermig.Reconciler, coord *clustermig.Coordinator, store *clustermig.Store) {
	ticker := time.NewTicker(clusterMigReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n, err := r.ReconcileOnce(ctx); err != nil {
				slog.Warn("cluster-migration reconcile pass failed", slog.Any("error", err))
			} else if n > 0 {
				slog.Info("cluster-migration: recycled local scopes", slog.Int("count", n))
			}
			coordinateMigrations(ctx, coord, store)
		}
	}
}

// coordinateMigrations moves every rolling migration on by its next step
// (Coordinator.Advance) and deletes every migration record that has reached
// cluster-wide completion. Advance and Reap no-op on a node that does not
// coordinate the migration, a migration whose recycling owner has not acked,
// or an incomplete migration, so this is safe to call on every node each tick.
func coordinateMigrations(ctx context.Context, coord *clustermig.Coordinator, store *clustermig.Store) {
	// Every node scans, the reconciler's own scan's cost again: a rolling
	// migration on a database's own Raft shard is advanced by the node leading
	// that shard, which need not lead the system shard (Coordinator.Advance).
	// Reap stays with the system shard's leader.
	migrations, err := store.ListMigrations(ctx)
	if err != nil {
		return
	}
	for _, m := range migrations {
		if _, aerr := coord.Advance(ctx, m.TenantID, m.Database); aerr != nil {
			slog.Warn("cluster-migration advance failed",
				slog.String("tenant", m.TenantID), slog.String("database", m.Database),
				slog.Any("error", aerr))
			continue
		}
		if _, rerr := coord.Reap(ctx, m.TenantID, m.Database); rerr != nil {
			slog.Warn("cluster-migration reap failed",
				slog.String("tenant", m.TenantID), slog.String("database", m.Database),
				slog.Any("error", rerr))
		}
	}
}

// daemonLocalRecycler implements clustermig.LocalRecycler by delegating to the
// local scoped encryption migrator — the exact in-process recycle the transports
// would have run directly in a single-node deployment. It maps the replicated
// migration record back to a BarrierScope + MigrationOptions, threading this
// node's own credential through.
type daemonLocalRecycler struct {
	migrator   service.EncryptionMigrator
	barrierReg *seal.BarrierRegistry
}

// Compile-time check.
var _ clustermig.LocalRecycler = (*daemonLocalRecycler)(nil)

// AtTarget reports whether this node's local barrier for the scope is already
// sealed by the migration's target strategy. The reconciler asks it before it
// takes a credential, which makes the recycle idempotent across the SYSTEM-scope
// in-process reboot (which tears down the data plane — including the reconciler
// and the request's held credential — before the ack can be written) and across a
// re-issue: after the reboot+unseal the new reconciler sees the keyed barrier and
// acks without a credential and without re-recycling. Fails open (false → attempt
// the recycle) when the barrier is unavailable. A strategy that cannot be read
// is an error, which the reconciler answers by asking again on its next pass.
func (r *daemonLocalRecycler) AtTarget(m *clustermig.ClusterMigration) (bool, error) {
	if r.barrierReg == nil {
		return false, nil
	}
	// Resolve the scope's current barrier once, then compare once.
	var b *seal.StorageBarrier
	if m.TenantID == "" && m.Database == "" {
		b = r.barrierReg.SystemBarrier()
	} else if tb, err := r.barrierReg.GetTenant(m.TenantID); err == nil && tb != nil {
		b = tb.Barrier()
	}
	if b == nil {
		return false, nil
	}
	strategy, err := barrierStrategy(b)
	if err != nil {
		return false, err
	}
	return strategy == m.Target, nil
}

// barrierStrategy returns the strategy b is sealed by, "" for a barrier never
// initialized. A status that fails for another part of the record, such as its
// initialization time, still leaves the strategy to be read: the active one,
// else the persisted one. A corrupt root key record names no strategy.
func barrierStrategy(b *seal.StorageBarrier) (seal.StrategyID, error) {
	st, err := b.Status()
	if err == nil {
		return st.Strategy, nil
	}
	if errors.Is(err, seal.ErrCorruptRootKey) {
		return "", err
	}
	if id := b.ActiveStrategy(); id != "" {
		return id, nil
	}
	if id := b.PersistedStrategy(context.Background()); id != "" {
		return id, nil
	}
	return "", err
}

// Recycle performs this node's local recycle for the migration record.
func (r *daemonLocalRecycler) Recycle(ctx context.Context, m *clustermig.ClusterMigration, credential []byte) error {
	if r.migrator == nil {
		return service.ErrMigrationProviderUnavailable
	}
	// Hand the recycle its OWN credential. The SYSTEM-scope recycle is async
	// across an in-process reboot: EnableEncryption returns early (the boot
	// loop cancels its context) while handleSystemMigration keeps reading the
	// credential to seal the keyed root key. The caller (reconciler) wipes the
	// opened plaintext as soon as Recycle returns, so a credential aliasing that
	// buffer would be zeroed out from under the still-running recycle — sealing
	// the root key under a zeroed passphrase. CredentialsFor decouples the two:
	// it seals its own copy of the material and leaves the reconciler's buffer
	// alone.
	creds, err := seal.CredentialsFor(ctx, credential)
	if err != nil {
		return err
	}
	opts := seal.MigrationOptions{
		TargetStrategy:  m.Target,
		Mechanism:       m.Mechanism,
		Availability:    seal.AvailabilityQuiesced,
		Credentials:     creds,
		ShamirThreshold: m.ShamirThreshold,
		ShamirTotal:     m.ShamirTotal,
	}
	if opts.Mechanism == "" {
		opts.Mechanism = seal.MechanismSwap
	}
	scope := service.BarrierScope{Kind: service.ScopeSystem}
	if m.TenantID != "" || m.Database != "" {
		scope = service.BarrierScope{Kind: service.ScopeTenant, TenantID: m.TenantID}
		// Tenant-scope recycle is SYNCHRONOUS (online, no reboot): EnableEncryption
		// fully consumes the credential before returning, so destroy it here. The
		// system scope is async across the in-process reboot — its credential is
		// consumed by the boot loop (handleSystemMigration), which owns destroying
		// it; destroying here would pull it out from under the still-running
		// recycle.
		defer seal.DestroyCredentials(creds)
	}
	return r.migrator.EnableEncryption(ctx, scope, opts)
}

// withCredentialBytes opens a credential's protected secret and calls fn with
// a view of the plaintext, valid only for the call; fn must not retain it. A
// credential with no secret yields fn(nil). The opened enclave is destroyed
// on return, so the plaintext exists only in locked memory and only for the
// width of fn.
func withCredentialBytes(ctx context.Context, creds seal.Credentials, fn func([]byte) error) error {
	if creds.Secret == nil {
		return fn(nil)
	}
	opened, err := creds.Secret.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { secure.LogRelease("cluster migration opened credential", opened.Destroy()) }()
	return opened.WithBytes(fn)
}

// clusterCoordinatorMigrator implements service.EncryptionMigrator for the
// transports: an enable-encryption request becomes a replicated migration intent
// that the per-node reconcilers act on. The intent carries no credential: this
// node holds the request's credential in memory for its own recycle, and every
// other owner supplies its own. The request returns once the intent is durably
// written; the operator observes per-node/cluster completion via barrier
// status. It maps the BarrierScope to the coordinator's (tenantID, database) —
// a tenant scope migrates the whole tenant barrier (empty database) since all
// of a tenant's dedicated-raft databases share one barrier.
type clusterCoordinatorMigrator struct {
	coord       *clustermig.Coordinator
	credentials *clustermig.LocalCredentials // this node's credential source
	self        string                       // this node's ID among the owners
	barrierReg  *seal.BarrierRegistry        // dedicated-barrier authority check; may be nil
	modeCheck   barrierModeChecker           // target-strategy entitlement check; may be nil
	leader      systemLeaderLocator          // names the coordinator shard's leader; may be nil
	leaderShard uint64                       // the shard whose leader writes the intent
}

// systemLeaderLocator is the slice of the Raft host that names a shard's
// current leader: its replica ID, and that replica's address in the locally
// committed membership. Both answers are local and never block.
type systemLeaderLocator interface {
	LeaderID(shardID uint64) (uint64, bool, error)
	ShardMembership(shardID uint64) (*quicraft.Membership, error)
}

// notLeaderRefusal is the coordinator's not-leader refusal as the typed
// *service.NotLeaderError every transport recognizes, naming the leader of the
// shard the intent is written on so the transport replays the request there:
// every node serves enable-encryption. While an election is in progress the
// leader is unknown and the refusal names none; the transports then answer
// Unavailable, the retryable "leadership is settling" signal.
func (m *clusterCoordinatorMigrator) notLeaderRefusal() error {
	nle := &service.NotLeaderError{ShardID: m.leaderShard}
	if m.leader == nil {
		return nle
	}
	leaderID, ok, err := m.leader.LeaderID(m.leaderShard)
	if err != nil || !ok {
		return nle
	}
	nle.LeaderID = leaderID
	if membership, merr := m.leader.ShardMembership(m.leaderShard); merr == nil && membership != nil {
		nle.LeaderAddress = membership.Nodes[leaderID]
	}
	return nle
}

// barrierModeChecker is the narrow slice of the tenant service the coordinator
// migrator needs to gate a tenant-scope request's target strategy against the
// tenant's entitlements (same governance as barrier-init). Satisfied by
// tenant.TenantServicer.
type barrierModeChecker interface {
	CheckBarrierMode(ctx context.Context, tenantID string, mode seal.StrategyID) error
}

// Compile-time check.
var _ service.EncryptionMigrator = (*clusterCoordinatorMigrator)(nil)

// EnableEncryption validates authority + entitlement, then writes the replicated
// migration intent for the scope. The gates run at REQUEST time (not just at
// per-node recycle time) so an unauthorized or unentitled request is rejected
// synchronously — before any credential is held or any intent is persisted —
// mirroring the scoped local migrator's gates (fail-fast + defense-in-depth).
func (m *clusterCoordinatorMigrator) EnableEncryption(ctx context.Context, scope service.BarrierScope, opts seal.MigrationOptions) error {
	tenantID := ""
	if scope.Kind == service.ScopeTenant {
		tenantID = scope.TenantID
		// Authority: a tenant may only migrate its OWN dedicated barrier. A tenant
		// without a registered dedicated barrier is on the shared system barrier and
		// cannot change its encryption.
		if m.barrierReg != nil {
			if _, err := m.barrierReg.GetTenant(tenantID); err != nil {
				if errors.Is(err, seal.ErrTenantNotFound) {
					return service.ErrSharedBarrierImmutable
				}
				return err
			}
		}
		// Governance: the tenant must be entitled to the requested target strategy.
		if m.modeCheck != nil {
			if err := m.modeCheck.CheckBarrierMode(ctx, tenantID, opts.TargetStrategy); err != nil {
				return err
			}
		}
	}
	// This node recycles with the request's own credential, held in protected
	// memory for the request's generation and never written anywhere. It is
	// held before the record is written, so this node's reconciler can never
	// read the record first and reach for a file instead. It is held only
	// when this node owns the scope and the target takes one: a Shamir target
	// mints its own key on every node.
	hold := func(rec *clustermig.ClusterMigration) (func(), error) {
		if rec.Target == seal.StrategyShamir || !slices.Contains(rec.Owners, m.self) {
			return nil, nil
		}
		held := false
		err := withCredentialBytes(ctx, opts.Credentials, func(credential []byte) error {
			if len(credential) == 0 {
				return nil
			}
			held = true
			return m.credentials.Hold(ctx, rec, credential)
		})
		if err != nil || !held {
			return nil, err
		}
		return func() { m.credentials.Release(rec) }, nil
	}
	_, err := m.coord.Request(ctx, tenantID, "", opts, clustermig.WithPrepare(hold))
	if errors.Is(err, clustermig.ErrNotLeader) {
		return m.notLeaderRefusal()
	}
	return err
}
