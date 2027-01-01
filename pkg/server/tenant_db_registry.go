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

package server

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

var _ service.TenantReplicaHosts = (*TenantHostRegistry)(nil)

// TenantHostRegistry lazily builds and caches one per-tenant Raft Host per
// IsolationVolume tenant and exposes its data-plane service set. A single Host
// (one local shard) backs all of a tenant's databases; the resolver applies the
// composite (tenant, db) namespace prefix on top so each database's keyspace is
// disjoint, mirroring how databases share the system shard.
//
// The Host's encrypted state lives under the tenant's DataRoot, keyed by the
// tenant barrier's DEK. The registry resolves the DataRoot from the tenant
// metadata and the barrier from the BarrierRegistry, both of which the daemon
// re-establishes (create or boot re-attach) before the registry is consulted.
//
// TenantHostRegistry is safe for concurrent use.
type TenantHostRegistry struct {
	barrierReg *seal.BarrierRegistry
	tenants    tenantInfoSource
	logger     *slog.Logger

	// localHomes holds a standalone tenant's home closed while its
	// encryption migration re-encrypts the home's files
	// (SetLocalHomeHolder); nil on a node without standalone homes.
	localHomesMu sync.Mutex
	localHomes   LocalHomeHolder

	// importSessionCfg bounds a chunked import session on every tenant Host
	// this registry builds (config.ImportSession, "import_session:" in
	// YAML). The zero value resolves to the package defaults
	// WithImportSessionLimits documents. See WithImportSessionConfig.
	importSessionCfg qrdbconfig.ImportSessionConfig

	// indexCfg caps the secondary indexes of every tenant Host this registry
	// builds (config.Index, "index:" in YAML). The zero value leaves them
	// unlimited. See WithTenantHostIndexConfig.
	indexCfg qrdbconfig.IndexConfig

	// tsCfg caps the metric names of every tenant Host this registry
	// builds (config.TimeSeries.MaxMetrics); the zero value leaves them
	// unlimited. See WithTenantHostTimeSeriesConfig.
	tsCfg qrdbconfig.TimeSeriesConfig

	// watchHubOpts configures every tenant Host's watch hub. See
	// WithTenantHostWatchHubOptions.
	watchHubOpts []watch.HubOption

	// raftCfg is the node's "raft" section, whose per-shard settings every
	// tenant Host's shard runs with. See withTenantHostRaftConfig.
	raftCfg qrdbconfig.RaftConfig

	// dataFeatures records the data features written to every tenant Host this
	// registry builds. See withTenantHostDataFeatures.
	dataFeatures dataFeatureRecord

	// recovering builds the Host of each tenant that came up waiting for its
	// recovery quorum, once the quorum opens it (reattachVolumeTenants).
	recovering recoveryAttach

	mu    sync.Mutex
	hosts map[string]*tenantHost

	// fenced holds, under mu, the tenants CloseFenced closed while their
	// barrier stayed unsealed, each with the barrier instance it fenced:
	// services refuses them with ErrTenantFenced until Attach (the explicit
	// re-attach) lifts the fence, or until it finds the barrier sealed,
	// unregistered or replaced by another instance -- the teardown's
	// DestroyTenant releases the fenced barrier, and a tenant re-created
	// under the same id registers a new one, which the fence does not
	// cover (#1912). A fence whose barrier is gone is dropped when services
	// next sees it and on every CloseFenced (pruneFencesLocked).
	fenced map[string]*seal.TenantBarrier

	// migrating marks tenants whose barrier is mid encryption-migration recycle.
	// While set, Services must NOT lazily (re)build the tenant Host: the barrier
	// is being swapped from the source (none) to a keyed barrier and the at-rest
	// stores are being re-encrypted, so a build started in this window would wrap
	// the host with the stale source barrier and fail to decrypt the already-keyed
	// WAL/SM — and cache that broken host. Set for the duration of
	// MigrateEncryption (up to the barrier replacement); a concurrent Services
	// returns ErrTenantMigrationInProgress (retryable) instead.
	migrating sync.Map // tenantID -> struct{}

	// moveHold, when set, is the volume-pool move hold (MoveStoreCloser):
	// while it holds a tenant, Services neither builds nor caches a Host
	// for it and returns ErrTenantMoveInProgress (retryable), so a request
	// cannot re-open the source directory a move step is closing. Attach,
	// the move's own reopen, is not held back by it.
	moveHold atomic.Pointer[moveHoldBox]

	// homeOps counts each tenant's in-flight standalone home-store
	// operations, which AdmitHome admits against migrating; MigrateEncryption
	// drains them before it touches the barrier. See tenant_home_admission.go.
	homeOps sync.Map // tenantID -> *homeOpGate

	// onMigrationPhase, when set, observes each journal checkpoint
	// MigrateEncryption writes, after it is durable; onHomeDrainWait observes
	// a drain that found operations in flight, before it waits. Tests set
	// them to act at an exact point in a migration without sleeping.
	onMigrationPhase func(tenantID string, phase seal.MigrationPhase)
	onHomeDrainWait  func(tenantID string)
	// onMigrationReattached observes MigrateEncryption once its own Host
	// reattach under the keyed barrier succeeded, before it returns.
	onMigrationReattached func(tenantID string)
	// swapStoreDir, when set, replaces database.SwapStoreDir in the commit
	// of MigrateEncryption, so a test can fail a swap after the point of no
	// return.
	swapStoreDir func(dir string) error
	// replaceBarrier, when set, replaces the registry's ReplaceTenantBarrier
	// in the commit of MigrateEncryption, so a test can fail the live
	// barrier's replacement after the keyed root key is adopted.
	replaceBarrier func(tenantID string, tb *seal.TenantBarrier) error

	// retainedHomes holds the standalone-home release of each migration
	// that failed past its commit before its keyed barrier was installed:
	// the home stays closed until the journal's recovery registers and
	// unseals a barrier other than the migration's source, with no
	// unfinished journal, and releaseRetainedHome releases it then. The
	// observer that does so is registered once, on the first retained hold.
	retainedHomes   sync.Map // tenantID -> *retainedHome
	retainedObserve sync.Once

	// raftShards is the server's raft backend factory, which runs a tenant's
	// dedicated raft shards -- its home group -- beside its Host under the same
	// tenant barrier, so the tenant's migration re-encrypts them with its Host's
	// stores. It is nil until the server that serves this registry wires it.
	raftShards atomic.Pointer[RaftBackendFactory]

	// startGate admits each Host build against a whole-node seal's pause
	// (ShardPauser.beginStart); ShardPauser.SetTenants installs it. Unset, it
	// admits every build.
	startGate atomic.Pointer[ShardPauser]
}

// tenantInfoSource is the minimal tenant-metadata lookup the registry needs to
// resolve a tenant's DataRoot. It is satisfied by lookupDataRootSource.
type tenantInfoSource interface {
	dataRootOf(ctx context.Context, tenantID string) (string, error)
	// isVolumeTenant reports whether the tenant's metadata names
	// IsolationVolume.
	isVolumeTenant(ctx context.Context, tenantID string) (bool, error)
}

// TenantHostRegistryOption configures optional TenantHostRegistry behavior at
// construction.
type TenantHostRegistryOption func(*TenantHostRegistry)

// WithTenantHostImportSessionConfig bounds a chunked import session on every
// tenant Host this registry builds. Omitting it leaves every tenant Host at
// the package defaults WithImportSessionLimits documents, not unbounded
// staging.
func WithTenantHostImportSessionConfig(cfg qrdbconfig.ImportSessionConfig) TenantHostRegistryOption {
	return func(r *TenantHostRegistry) { r.importSessionCfg = cfg }
}

// WithTenantHostIndexConfig caps the secondary indexes of every tenant Host
// this registry builds at cfg.MaxIndexes, each Host on its own. Omitting it
// leaves them unlimited.
func WithTenantHostIndexConfig(cfg qrdbconfig.IndexConfig) TenantHostRegistryOption {
	return func(r *TenantHostRegistry) { r.indexCfg = cfg }
}

// WithTenantHostTimeSeriesConfig caps the metric names of every tenant Host
// this registry builds at cfg.MaxMetrics, each Host on its own. Omitting it
// leaves them unlimited.
func WithTenantHostTimeSeriesConfig(cfg qrdbconfig.TimeSeriesConfig) TenantHostRegistryOption {
	return func(r *TenantHostRegistry) { r.tsCfg = cfg }
}

// WithTenantHostWatchHubOptions configures the watch hub of every tenant
// Host this registry builds: the node's watch.buffer_size and the
// watch.max_watchers limit its other hubs share. Omitting it leaves each hub
// at the package defaults, unlimited.
func WithTenantHostWatchHubOptions(opts ...watch.HubOption) TenantHostRegistryOption {
	return func(r *TenantHostRegistry) { r.watchHubOpts = opts }
}

// withTenantHostRaftConfig gives the shard of every tenant Host this registry
// builds the per-shard settings of the node's "raft" section
// (shardconfig.FromRaft).
func withTenantHostRaftConfig(cfg qrdbconfig.RaftConfig) TenantHostRegistryOption {
	return func(r *TenantHostRegistry) { r.raftCfg = cfg }
}

// withTenantHostDataFeatures records the data features written to every tenant
// Host this registry builds with rec. Omitting it records none.
func withTenantHostDataFeatures(rec dataFeatureRecord) TenantHostRegistryOption {
	return func(r *TenantHostRegistry) { r.dataFeatures = rec }
}

// NewTenantHostRegistry creates a registry that builds per-tenant volume Hosts
// using the given barrier registry (for the per-tenant encryptor) and tenant
// metadata source (for the DataRoot). Both must be non-nil for the registry to
// resolve any tenant.
func NewTenantHostRegistry(barrierReg *seal.BarrierRegistry, tenants tenantInfoSource, logger *slog.Logger, opts ...TenantHostRegistryOption) *TenantHostRegistry {
	if logger == nil {
		logger = slog.Default()
	}
	r := &TenantHostRegistry{
		barrierReg: barrierReg,
		tenants:    tenants,
		logger:     logger,
		hosts:      make(map[string]*tenantHost),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// NewTenantHostRegistryFromLookup is the composition-facing constructor that
// derives the tenant-metadata source from a TenantLookup.
//
// The registry is long-lived: it outlives any one tenant service in a
// composition that rebuilds its data plane in place (sdk/go/node recycles the
// whole service graph on a system-scope encryption migration, and the
// registry is deliberately kept running through it). lookup is therefore
// consulted on EVERY DataRoot resolution and never unwrapped into a captured
// *tenant.Service here; a composition whose tenant service can be swapped must
// pass a lookup that resolves the current one (go-qrdb#383).
func NewTenantHostRegistryFromLookup(barrierReg *seal.BarrierRegistry, lookup TenantLookup, logger *slog.Logger, opts ...TenantHostRegistryOption) *TenantHostRegistry {
	var source tenantInfoSource
	if lookup != nil {
		source = &lookupDataRootSource{registry: barrierReg, lookup: lookup}
	}
	return NewTenantHostRegistry(barrierReg, source, logger, opts...)
}

// lookupDataRootSource adapts a *seal.BarrierRegistry to the
// tenantInfoSource interface, resolving a tenant's DataRoot through its
// catalog Assignment at the moment it is asked. TenantInfo no longer
// carries a resolved path itself, only the pool name (VolumePool), so
// resolution goes through the registry rather than the tenant lookup.
type lookupDataRootSource struct {
	registry *seal.BarrierRegistry
	lookup   TenantLookup
}

// dataRootOf returns the local DataRoot resolved for the tenant, or an error.
func (s *lookupDataRootSource) dataRootOf(ctx context.Context, tenantID string) (string, error) {
	return s.registry.LocalTenantDataRoot(ctx, tenantID)
}

// isVolumeTenant reads the tenant's isolation from its metadata; with no
// lookup wired it reports false.
func (s *lookupDataRootSource) isVolumeTenant(ctx context.Context, tenantID string) (bool, error) {
	if s.lookup == nil {
		return false, nil
	}
	info, err := s.lookup.GetTenant(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return info != nil && info.EffectiveIsolationType() == tenant.IsolationVolume, nil
}

// Services returns the (un-namespaced) data-plane service set backing the named
// IsolationVolume tenant, building and caching the per-tenant Host on first
// access. The tenant's barrier must already be registered and unsealed; a
// sealed or missing barrier returns an error so the request fails closed.
func (r *TenantHostRegistry) Services(ctx context.Context, tenantID string) (*DatabaseServices, error) {
	return r.services(ctx, tenantID, true, nil)
}

// SetMoveHold installs the volume-pool move hold Services honours. Nil
// clears it.
func (r *TenantHostRegistry) SetMoveHold(h MoveHold) {
	if r == nil {
		return
	}
	if h == nil {
		r.moveHold.Store(nil)
		return
	}
	r.moveHold.Store(&moveHoldBox{hold: h})
}

// services is Services; honourMoveHold false is Attach, the move's own
// reopen, which runs while the move still holds the tenant. migration is the
// claim of the encryption migration making the call (attachUnderMigration):
// the build that migration's claim refuses to everyone else is its own.
func (r *TenantHostRegistry) services(ctx context.Context, tenantID string, honourMoveHold bool, migration *byte) (*DatabaseServices, error) {
	if r == nil || r.barrierReg == nil || r.tenants == nil {
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantHostUnavailable}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	// A move step holds the tenant from before it closes the Host until the
	// reopen: refuse even a cached Host, which the close is about to evict.
	if honourMoveHold {
		if h := r.moveHold.Load(); h != nil && h.hold.HoldsTenant(tenantID) {
			return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantMoveInProgress}
		}
	}
	if th, ok := r.hosts[tenantID]; ok {
		return th.services, nil
	}
	// Refuse to (re)build while an encryption migration is recycling this
	// tenant's barrier: a build here would wrap the host with the stale source
	// barrier and fail to decrypt the already-keyed at-rest stores. Retryable.
	if claim, migrating := r.migrating.Load(tenantID); migrating && (migration == nil || claim != migration) {
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantMigrationInProgress}
	}

	tb, err := r.barrierReg.GetTenant(tenantID)
	if err != nil {
		// A tenant absent from the in-process registry is not necessarily a
		// tenant that doesn't exist: under a degraded boot
		// (--allow-degraded-volume-boot, decision D10) a tenant assigned to
		// a pool this node could not open was never registered at all
		// (reattachVolumeTenants/reattachRaftTenants skip it). Resolve
		// through the volume allocator directly -- independent of whether
		// the barrier was ever registered -- so a caller sees the real
		// cause (*volume.PoolUnavailableError, classified Unavailable) in
		// place of the uninformative "tenant not found" the in-memory
		// lookup alone would give.
		if errors.Is(err, seal.ErrTenantNotFound) {
			if _, derr := r.tenants.dataRootOf(ctx, tenantID); derr != nil {
				return nil, &TenantHostError{TenantID: tenantID, Op: "data-root", Err: derr}
			}
		}
		delete(r.fenced, tenantID)
		return nil, &TenantHostError{TenantID: tenantID, Op: "barrier-lookup", Err: err}
	}
	if tb.IsSealed() {
		delete(r.fenced, tenantID)
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: seal.ErrSealed}
	}
	// A fenced close left the key in memory: only Attach (which does not
	// honour the move hold either) re-opens the tenant; its build below
	// lifts the fence. The fence covers only the barrier it was set on: a
	// different instance is a tenant re-registered (or re-created under
	// the same id) since, which the fence must not refuse.
	if fencedBarrier, fenced := r.fenced[tenantID]; fenced {
		if fencedBarrier != tb {
			delete(r.fenced, tenantID)
		} else if honourMoveHold {
			return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantFenced}
		}
	}

	dataRoot, err := r.tenants.dataRootOf(ctx, tenantID)
	if err != nil {
		return nil, &TenantHostError{TenantID: tenantID, Op: "data-root", Err: err}
	}
	if dataRoot == "" {
		return nil, &TenantHostError{TenantID: tenantID, Op: "data-root", Err: ErrTenantDataRootUnset}
	}

	// The Host is not listed for a seal's pause until it is registered
	// below, so the whole build is held against the pause.
	done, err := r.startGate.Load().beginStart()
	if err != nil {
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: err}
	}
	defer done()
	th, err := newTenantHost(ctx, tenantID, dataRoot, tb, r.importSessionCfg, r.indexCfg, r.tsCfg, r.raftCfg, r.watchHubOpts, r.logger, r.dataFeatures)
	if err != nil {
		return nil, err
	}
	r.hosts[tenantID] = th
	delete(r.fenced, tenantID)
	return th.services, nil
}

// Started reports whether tenantID's Host is already built on this node,
// without building it. A background task that must not be the reason a
// tenant's Host starts -- the collection sweeper -- asks this first.
func (r *TenantHostRegistry) Started(tenantID string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.hosts[tenantID]
	return ok
}

// shardHosts snapshots each started volume tenant's Raft host, by tenant ID,
// for the shard pauser.
func (r *TenantHostRegistry) shardHosts() map[string]shardHost {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]shardHost, len(r.hosts))
	for tenantID, th := range r.hosts {
		if th.host != nil {
			out[tenantID] = th.host
		}
	}
	return out
}

// startedServices returns the service set of every tenant Host already built
// on this node, keyed by tenant, without building any. The collection sweeper
// reads each started Host's work journal through it.
func (r *TenantHostRegistry) startedServices() map[string]*DatabaseServices {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]*DatabaseServices, len(r.hosts))
	for id, th := range r.hosts {
		out[id] = th.services
	}
	return out
}

// StartedHosts implements service.TenantReplicaHosts: the Host of every
// tenant already built on this node, keyed by tenant, without building any.
// The admin service's replica state hashes read each one.
func (r *TenantHostRegistry) StartedHosts() map[string]service.AdminHost {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]service.AdminHost, len(r.hosts))
	for id, th := range r.hosts {
		if th.adapter != nil {
			out[id] = th.adapter
		}
	}
	return out
}

// Attach builds (and caches) the per-tenant Host eagerly. It is used at boot to
// re-attach IsolationVolume tenants before serving so the first request does
// not pay the Host-construction cost. It is idempotent: an already-attached
// tenant is a no-op.
func (r *TenantHostRegistry) Attach(ctx context.Context, tenantID string) error {
	_, err := r.services(ctx, tenantID, false, nil)
	return err
}

// attachUnderMigration is Attach for the encryption migration holding
// claim on tenantID: it builds the Host under the keyed barrier the
// migration installed while the claim still excludes every other
// migration and Host build, so none can start between the install and the
// migration's own reattach and cleanup.
func (r *TenantHostRegistry) attachUnderMigration(ctx context.Context, tenantID string, claim *byte) error {
	_, err := r.services(ctx, tenantID, false, claim)
	return err
}

// HostsTenant reports whether durable tenant metadata names tenantID an
// IsolationVolume tenant, whose Host this registry serves.
func (r *TenantHostRegistry) HostsTenant(ctx context.Context, tenantID string) (bool, error) {
	if r == nil || r.tenants == nil {
		return false, nil
	}
	return r.tenants.isVolumeTenant(ctx, tenantID)
}

// Close stops and closes the named tenant's Host, releasing its Pebble lock,
// and evicts it from the cache. It is a no-op for a tenant with no live Host.
func (r *TenantHostRegistry) Close(tenantID string) error {
	r.mu.Lock()
	th, ok := r.hosts[tenantID]
	if ok {
		delete(r.hosts, tenantID)
	}
	r.mu.Unlock()
	if !ok {
		return nil
	}
	return th.Close()
}

// CloseFenced closes the tenant's Host like Close and, when the tenant's
// barrier is registered and unsealed, fences the tenant: since #1906 a Host
// close leaves the tenant key in memory, so without the fence the next
// Services would rebuild the Host on a pool being locked, for a tenant being
// torn down or on a move's source directory. While fenced, Services refuses
// with ErrTenantFenced; Attach, the explicit re-attach, lifts the fence. A
// sealed or unregistered barrier is not fenced: it refuses the rebuild
// itself, and its unseal or registration is the explicit re-open. The pool
// seal (CloseTenantStoresForPool), the teardown (CloseTenantRuntime) and the
// move-source close (MoveStoreCloser.CloseTenantStores) call it; see
// docs/plans/1912-trace.md.
func (r *TenantHostRegistry) CloseFenced(tenantID string) error {
	r.mu.Lock()
	th, ok := r.hosts[tenantID]
	if ok {
		delete(r.hosts, tenantID)
	}
	if r.barrierReg != nil {
		r.pruneFencesLocked()
		if tb, err := r.barrierReg.GetTenant(tenantID); err == nil && !tb.IsSealed() {
			if r.fenced == nil {
				r.fenced = make(map[string]*seal.TenantBarrier)
			}
			r.fenced[tenantID] = tb
		}
	}
	r.mu.Unlock()
	if !ok {
		return nil
	}
	return th.Close()
}

// pruneFencesLocked drops every fence whose barrier is no longer the
// tenant's registered, unsealed barrier: released (a teardown's
// DestroyTenant), sealed, or replaced by a re-registration. Such a fence
// refuses nothing (services drops it on sight), so pruning only keeps the
// map from holding the barriers of tenants torn down here. r.mu is held.
func (r *TenantHostRegistry) pruneFencesLocked() {
	for id, fencedBarrier := range r.fenced {
		if tb, err := r.barrierReg.GetTenant(id); err != nil || tb != fencedBarrier || tb.IsSealed() {
			delete(r.fenced, id)
		}
	}
}

// isFenced reports whether the registry still holds a CloseFenced fence for
// the tenant: no Attach lifted it, and neither services nor a prune has
// dropped it for a sealed, released or replaced barrier. Tests read it.
func (r *TenantHostRegistry) isFenced(tenantID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.fenced[tenantID]
	return ok
}

// Unfence lifts a CloseFenced fence without building the Host: the next
// Services call rebuilds it. A move whose source close failed calls it when
// its re-attach fails, so the tenant is not left fenced until a restart.
func (r *TenantHostRegistry) Unfence(tenantID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.fenced, tenantID)
}

// CloseAll stops and closes every live per-tenant Host, and ends the wait for
// tenants whose recovery quorum is outstanding. Errors are joined so a single
// failing Host does not prevent the rest from closing.
func (r *TenantHostRegistry) CloseAll() error {
	r.recovering.stop()
	r.mu.Lock()
	hosts := r.hosts
	r.hosts = make(map[string]*tenantHost)
	r.mu.Unlock()

	var errs []error
	for _, th := range hosts {
		if err := th.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
