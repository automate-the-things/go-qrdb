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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// listTenantsWhenReady lists tenants at boot, waiting out the ReadIndex
// warm-up window on a freshly elected leader. A linearizable read issued
// before the leader commits its first entry of the current term fails with
// quicraft.ErrReadIndexNotReady; that state resolves as soon as the no-op
// commit lands, so the read is retried on that specific transient. Any
// other error — and the transient persisting past the deadline — is
// returned to abort boot, preserving fail-closed behavior.
func listTenantsWhenReady(ctx context.Context, tenantSvc tenant.TenantServicer) ([]tenant.TenantInfo, error) {
	return whenReadIndexReady(ctx, "tenant list", func(actx context.Context) ([]tenant.TenantInfo, error) {
		return tenantSvc.ListTenants(actx)
	})
}

// TenantInfra is the assembled per-tenant isolation stack for one node. All
// three fields are optional — a nil field means the corresponding subsystem
// was not configured (e.g. no VolumePoolConfigured or no shared Host).
type TenantInfra struct {
	// Hosts is the IsolationVolume registry; non-nil when BarrierReg,
	// TenantSvc are present, and VolumePoolConfigured is true, in TenantInfraConfig.
	Hosts *TenantHostRegistry

	// Raft is the IsolationRaft factory; non-nil when Hosts is non-nil AND
	// Host is present in TenantInfraConfig.
	Raft *RaftBackendFactory

	// Reconciler drives ongoing placement-table convergence for IsolationRaft
	// shards. Non-nil when Raft is non-nil AND PlacementStore is present.
	// The caller is responsible for starting it with its own context:
	//
	//   if ti.Reconciler != nil { go ti.Reconciler.Run(ctx) }
	Reconciler *TenantShardReconciler
}

// TenantInfraConfig carries the dependencies required by BuildTenantInfra.
// All pointer fields are optional — nil values disable the corresponding
// subsystem and are propagated unchanged to the TenantInfra output.
type TenantInfraConfig struct {
	// Ctx is passed to RestoreVolumeTenants and the eager reattach passes.
	Ctx context.Context

	// ClusterSealer holds a tenant's shards while its cluster seal record is
	// sealed. Nil holds nothing.
	//
	// When set, BuildTenantInfra starts no tenant runtime at boot: it runs
	// before the composer can install the seal monitor (the monitor seals
	// through the registries returned here), so an eager re-attach would
	// start a tenant whose record says sealed before this node has read it.
	// The reconciler, which the composer starts only after installing the
	// monitor, and first access both consult the record and start it then.
	// Set it only on a node that installs a monitor.
	ClusterSealer clusterseal.Sealer

	// BarrierReg is the per-tenant barrier registry. Its presence (non-nil)
	// AND VolumePoolConfigured gate the entire IsolationVolume build.
	BarrierReg *seal.BarrierRegistry

	// TenantSvc provides the cluster-replicated tenant metadata (DataRoot,
	// isolation type, auto-unseal flag). Its presence AND BarrierReg AND
	// VolumePoolConfigured gate the IsolationVolume host registry build.
	TenantSvc tenant.TenantServicer

	// TenantLookup is the tenant-metadata lookup the LONG-LIVED registries
	// consult at use time. TenantSvc is read only by the one-shot boot passes
	// inside BuildTenantInfra; the TenantHostRegistry built here holds its
	// lookup for the life of the node, which in a composition that rebuilds
	// its service graph in place (sdk/go/node's system-scope encryption
	// migration) is longer than any one tenant service lives. Such a
	// composition passes a lookup that resolves the CURRENT service on every
	// call; one whose tenant service is never swapped (the daemon) passes the
	// service itself. Required whenever the IsolationVolume registry is built;
	// omitting it returns TenantInfraConfigError rather than silently capturing
	// TenantSvc (go-qrdb#383).
	TenantLookup TenantLookup

	// VolumePoolConfigured reports whether BarrierReg has a volume
	// allocator and resolver attached (seal.BarrierRegistry.HasVolumePool).
	// It gates the entire IsolationVolume + IsolationRaft build.
	VolumePoolConfigured bool

	// Logger is the structured logger. Defaults to slog.Default() when nil.
	Logger *slog.Logger

	// Host is the shared quicraft.Host that carries the IsolationRaft shards'
	// Raft log. Its presence gates the IsolationRaft factory build.
	Host *quicraft.Host

	// LeaderEvents is the relay installed as Host's event listener
	// (LeaderEvents.Listener). When set, the IsolationRaft factory is bound
	// to it, so a node that becomes ready to lead a tenant's home group is
	// told (RaftBackendFactory.OnHomeLeaderReady). Nil leaves the factory
	// unaware of leadership changes.
	LeaderEvents *LeaderEvents

	// Manager is the database manager that records persisted shard metadata.
	// Its data directory is the node's, where a node without a FeatureGate
	// records each data feature before a tenant shard's first write of it.
	// Required when Host is set: IsolationRaft needs a database.Manager to
	// track per-tenant shard IDs and to walk existing shards on reattach.
	// Passing a non-nil Host with a nil Manager returns TenantInfraConfigError.
	Manager *database.Manager

	// ReplicaID is this node's Raft replica ID.
	ReplicaID uint64

	// RaftAddr is this node's Raft address string (used as placement NodeID).
	RaftAddr string

	// SystemTenant is the tenant ID reserved for the system shard.
	SystemTenant string

	// PlacementStore, when non-nil, makes the replicated placement table the
	// canonical source for IsolationRaft shard resolution, and causes a
	// TenantShardReconciler to be built.
	PlacementStore *placement.Store

	// MultiplexLogDB, when non-nil, routes opted-in IsolationRaft shards to
	// per-tenant-KEY WALs inside the shared host's multiplex LogDB.
	MultiplexLogDB *database.MultiplexLogDB

	// FeatureGate, when non-nil, decides when the IsolationRaft shards on
	// Host may be sent guarded writes. Required when Host has a transport.
	FeatureGate *featuregate.Gate

	// ImportSession bounds a chunked import session on every database this
	// builds, IsolationVolume and IsolationRaft alike (config.ImportSession,
	// "import_session:" in YAML). The zero value resolves to the package
	// defaults WithImportSessionLimits documents, not unbounded staging.
	ImportSession qrdbconfig.ImportSessionConfig

	// Index caps the secondary indexes of every database this builds,
	// IsolationVolume and IsolationRaft alike (config.Index, "index:" in
	// YAML), each shard on its own. The zero value leaves them unlimited.
	Index qrdbconfig.IndexConfig

	// TimeSeries caps the metric names of every tenant shard, under
	// IsolationVolume and IsolationRaft alike (config.TimeSeries.MaxMetrics,
	// "timeseries.max_metrics" in YAML), each shard on its own. The zero
	// value leaves them unlimited.
	TimeSeries qrdbconfig.TimeSeriesConfig

	// WatchHub configures the watch hub of every database this builds,
	// IsolationVolume and IsolationRaft alike: the node's watch.buffer_size
	// and the watch.max_watchers limit the node's own hub shares. Nil
	// leaves each hub at the package defaults, unlimited.
	WatchHub []watch.HubOption

	// Raft is the node's "raft" section. Every shard this builds, under
	// IsolationVolume and IsolationRaft alike, an isolated tenant's home group
	// among them, runs with its per-shard settings (snapshot_entries,
	// compaction_overhead, max_in_mem_log_size, lease_read, check_quorum), as
	// the system shard does. The rest of the section is not read. The zero
	// value is go-quicraft's defaults with lease reads and the quorum check on.
	Raft qrdbconfig.RaftConfig

	// Lease sets the lease checkpoint interval and failover grace of every
	// IsolationRaft database (config.Lease, "lease:" in YAML). The zero value
	// resolves to the lease package defaults.
	Lease qrdbconfig.LeaseConfig

	// VolumeNodeID is this node's tenant-move node ID (the NodeReport node
	// ID its volume reporter writes). BuildTenantInfra sets it on BarrierReg
	// before the boot restore, so a tenant in the middle of a move opens
	// from the pool the move journal names for this node. Empty leaves it
	// unset: every tenant opens from its assignment's pool.
	VolumeNodeID string
}

// BuildTenantInfra assembles the per-tenant isolation stack from cfg and
// returns a TenantInfra whose fields are non-nil only for the subsystems
// that could be built given the available configuration. On error, any
// partially built registries are closed before returning.
//
// Configuration contract: Manager is required when Host is set. Violating
// this contract returns TenantInfraConfigError; IsolationRaft cannot operate
// without a database.Manager to track per-tenant shard metadata.
//
// The returned Reconciler (when non-nil) is NOT started; the caller starts
// it with its own long-lived context so lifecycle ownership stays with the
// caller -- and, when cfg.ClusterSealer is set, only after it has installed
// the seal monitor the sealer forwards to, so the reconciler's record check
// is the monitor's and not an unset Deferred's, which refuses nothing:
//
//	ti, err := BuildTenantInfra(cfg)
//	if err != nil { ... }
//	if ti.Reconciler != nil { go ti.Reconciler.Run(bootCtx) }
func BuildTenantInfra(cfg TenantInfraConfig) (*TenantInfra, error) {
	ti := &TenantInfra{}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	// Validate the configuration contract before any side effect: the barrier
	// restore below is not undone by an error return.
	if cfg.BarrierReg != nil && cfg.TenantSvc != nil && cfg.VolumePoolConfigured && cfg.TenantLookup == nil {
		return nil, &TenantInfraConfigError{
			Field:   "TenantLookup",
			Message: "required when the IsolationVolume registry is built; the registry outlives a single tenant service",
		}
	}

	// Wire the tenant-barrier crash recoverer BEFORE any barrier is restored:
	// RegisterVolumeTenant runs it over the tenant's freshly-opened backend so
	// a migration interrupted in the swap→adopt commit window is rolled
	// forward (or an uncommitted one rolled back) from its journal — with the
	// store-directory set and staged snapshots read from the journal itself —
	// before the barrier and then the tenant's data stores come up. This is
	// the tenant-scope analogue of the system barrier's boot-time
	// RecoverInterruptedMigration call, shared by the daemon and the embedded
	// node through this builder.
	if cfg.BarrierReg != nil {
		cfg.BarrierReg.Attach(seal.WithMigrationRecoverer(
			func(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
				return database.RecoverInterruptedMigration(ctx, backend, rootKeyPath, nil)
			}),
			seal.WithStartupReadRetry(func(ctx context.Context, op string, read func(context.Context) error) error {
				return WhileSystemShardSettling(ctx, systemShardLeaders(cfg.Host), op, read)
			}))
	}

	// Restore every per-tenant barrier (IsolationVolume + IsolationRaft) from
	// THIS node's own persisted tenant-root records before re-attaching either
	// tenant type. RestoreVolumeTenants re-registers and (for auto-unseal
	// tenants) unseals each barrier using the node-local DataRoot recorded by
	// RegisterVolumeTenant on a prior run. It is the only pass that does, so
	// its system-shard reads wait out the shard settling
	// (WhileSystemShardSettling, attached below): every node of a restarted
	// cluster comes up together, and a read made before the shard has a
	// leader would otherwise leave the tenant unrestored on this node until
	// the next restart. Failures that outlast the wait are logged rather than
	// aborting, except a recovery keyring a restored backup carried that was
	// not installed (*seal.CarriedKeyringInstallError): it is held in memory
	// only, so the start ends here and the restore that carries it runs again.
	//
	// Retired tenants are reclaimed FIRST: RestoreVolumeTenants restores a
	// barrier from any tenant-root record it finds, and a node that missed a
	// delete still holds the retired tenant's record and directories. The
	// reconcile releases the barrier, removes the directories and then drops
	// the record -- judged by the tombstone alone, never a missing
	// placement or tenant record, and never touching a directory a live
	// tenant claims. Nothing is running yet, so there is no runtime to stop.
	if cfg.BarrierReg != nil && cfg.TenantSvc != nil {
		reconcileDeletedTenantsAtBoot(cfg.Ctx, cfg.TenantSvc, logger)
	}
	if cfg.BarrierReg != nil && cfg.VolumeNodeID != "" {
		cfg.BarrierReg.SetVolumeNodeID(cfg.VolumeNodeID)
	}
	if cfg.BarrierReg != nil && cfg.VolumePoolConfigured {
		if err := cfg.BarrierReg.RestoreVolumeTenants(cfg.Ctx); err != nil {
			var notInstalled *seal.CarriedKeyringInstallError
			if errors.As(err, &notInstalled) {
				return nil, err
			}
			logger.Warn("start: RestoreVolumeTenants failed; some tenant barriers may be deferred",
				slog.Any("error", err))
		}
	}

	// Every tenant shard records the data features written to it on the node's
	// own directory, which is the one checked when a binary starts.
	dataFeatures := dataFeatureRecord{gate: cfg.FeatureGate}
	if cfg.Manager != nil {
		dataFeatures.ledgerDir = cfg.Manager.DataDir()
	}

	// IsolationVolume host registry. Each volume tenant runs a dedicated
	// single-node Raft Host on its own DataRoot, encrypted under the tenant
	// DEK. Boot re-attach eagerly rebuilds the Host of each volume tenant
	// whose barrier is locally available so persisted data is reachable after
	// a restart; tenants with no local barrier are deferred to lazy attach.
	if cfg.BarrierReg != nil && cfg.TenantSvc != nil && cfg.VolumePoolConfigured {
		ti.Hosts = NewTenantHostRegistryFromLookup(cfg.BarrierReg, cfg.TenantLookup, logger,
			WithTenantHostImportSessionConfig(cfg.ImportSession),
			WithTenantHostIndexConfig(cfg.Index),
			WithTenantHostTimeSeriesConfig(cfg.TimeSeries),
			WithTenantHostWatchHubOptions(cfg.WatchHub...),
			withTenantHostRaftConfig(cfg.Raft),
			withTenantHostDataFeatures(dataFeatures))
		if cfg.ClusterSealer != nil {
			logger.Info("start: volume tenants attach on first access; their cluster seal records are not read yet")
		} else if err := reattachVolumeTenants(cfg.Ctx, cfg.TenantSvc, cfg.BarrierReg, ti.Hosts, logger); err != nil {
			_ = ti.Hosts.CloseAll()
			return nil, err
		}
	}

	// IsolationRaft factory. Each IsolationRaft tenant runs one Raft shard
	// per database on the SHARED system Host. Boot re-attach re-registers and
	// (for system-managed tenants) unseals each raft tenant's barrier and
	// re-starts its database shards before serving.
	//
	// Validate the Host+Manager contract before entering the block: Manager is
	// required when Host is set (reattachRaftTenants calls manager.List() and
	// NewRaftBackendFactoryFromManager dereferences the manager unconditionally).
	// Return an explicit typed error rather than panicking on nil dereference.
	if cfg.Host != nil && cfg.Manager == nil {
		if ti.Hosts != nil {
			_ = ti.Hosts.CloseAll()
		}
		return nil, &TenantInfraConfigError{
			Field:   "Manager",
			Message: "required when Host is set; IsolationRaft needs a database manager to track shard metadata",
		}
	}
	if cfg.BarrierReg != nil && cfg.TenantSvc != nil && cfg.VolumePoolConfigured && cfg.Host != nil {
		var raftOpts []RaftBackendOption
		if cfg.PlacementStore != nil {
			raftOpts = append(raftOpts,
				WithPlacementInfoSource(cfg.PlacementStore, cfg.RaftAddr, cfg.BarrierReg.LocalTenantDataRoot))
		}
		if cfg.MultiplexLogDB != nil {
			raftOpts = append(raftOpts, WithMultiplexLogDB(cfg.MultiplexLogDB))
		}
		if cfg.FeatureGate != nil {
			raftOpts = append(raftOpts, WithFeatureGate(cfg.FeatureGate))
		}
		raftOpts = append(raftOpts,
			WithImportSessionConfig(cfg.ImportSession),
			WithIndexConfig(cfg.Index),
			WithTimeSeriesConfig(cfg.TimeSeries),
			WithWatchHubOptions(cfg.WatchHub...),
			withRaftConfig(cfg.Raft),
			withLedgerDir(dataFeatures.ledgerDir),
			WithLeaseConfig(cfg.Lease))
		ti.Raft = NewRaftBackendFactoryFromManager(
			cfg.Host, cfg.ReplicaID, cfg.RaftAddr, cfg.BarrierReg, cfg.Manager, logger, raftOpts...)
		if cfg.LeaderEvents != nil {
			cfg.LeaderEvents.Bind(ti.Raft.LeaderReady)
		}

		if cfg.ClusterSealer != nil {
			logger.Info("start: raft tenant shards start from the reconciler and on first access; their cluster seal records are not read yet")
		} else if err := reattachRaftTenants(cfg.Ctx, cfg.TenantSvc, cfg.BarrierReg, ti.Raft, cfg.Manager, logger); err != nil {
			_ = ti.Raft.CloseAll()
			if ti.Hosts != nil {
				_ = ti.Hosts.CloseAll()
			}
			return nil, err
		}

		// TenantShardReconciler drives ongoing convergence between the
		// replicated placement table and the set of locally started dedicated
		// raft shards. Built but not started here; the caller starts it with
		// its long-lived context.
		if cfg.PlacementStore != nil {
			ti.Reconciler = NewTenantShardReconciler(
				cfg.PlacementStore,
				ti.Raft,
				cfg.RaftAddr,
				logger,
				WithBarrierReadiness(cfg.BarrierReg),
				WithBarrierUnsealNotifier(cfg.BarrierReg),
				WithSealRecords(cfg.ClusterSealer),
				WithJoinObserver(ti.Raft),
				WithPromoter(newRaftPromoter(cfg.Host)),
			)
		}
	}

	// The on-demand reconcile must stop a retired tenant's runtimes before it
	// removes their directories; the runtimes exist from here on.
	if cfg.TenantSvc != nil && (ti.Hosts != nil || ti.Raft != nil) {
		WireTenantRuntimeCloser(cfg.TenantSvc, ti.Hosts, ti.Raft)
	}

	return ti, nil
}

// ServerOptions returns the server.ServerOption slice that wires this
// TenantInfra into a Server, matching the WithTenantHostRegistry /
// WithRaftBackendFactory calls in the daemon's server-options block.
func (ti *TenantInfra) ServerOptions() []ServerOption {
	var opts []ServerOption
	if ti.Hosts != nil {
		opts = append(opts, WithTenantHostRegistry(ti.Hosts))
	}
	if ti.Raft != nil {
		opts = append(opts, WithRaftBackendFactory(ti.Raft))
	}
	return opts
}

// reattachVolumeTenants eagerly rebuilds the per-tenant Raft Host of every
// IsolationVolume tenant whose per-tenant barrier is already available on
// THIS node after a restart. The barrier itself is restored beforehand by
// BarrierRegistry.RestoreVolumeTenants, which re-registers and (for
// auto-unseal tenants) unseals each barrier from the node-local persisted
// tenant-root record.
//
// TenantInfo is replicated cluster metadata, so this node sees every volume
// tenant — including those it holds no local key material for. A tenant
// ListTenants reports as refused (TenantInfo.Refusal) is skipped with an
// ERROR and its data is never opened; one such tenant never fails boot. A
// tenant whose barrier is absent from the local registry is skipped; its Host
// attaches lazily on first access. A self-managed tenant whose barrier is
// registered-but-sealed is left sealed for the tenant admin to unseal. For
// an auto-unseal tenant whose barrier is ready, the per-tenant Host is
// eagerly re-attached; a re-attach failure aborts boot. An auto-unseal tenant
// whose record waits for its recovery quorum (awaitsRecovery) stays sealed,
// and its Host attaches once the quorum opens the barrier.
func reattachVolumeTenants(
	ctx context.Context,
	tenantSvc tenant.TenantServicer,
	barrierReg *seal.BarrierRegistry,
	hostReg *TenantHostRegistry,
	logger *slog.Logger,
) error {
	tenants, err := listTenantsWhenReady(ctx, tenantSvc)
	if err != nil {
		return err
	}
	for i := range tenants {
		t := tenants[i]
		if t.EffectiveIsolationType() != tenant.IsolationVolume {
			continue
		}
		if t.Refusal != nil {
			logger.Error("volume tenant refused on this node; not re-attached",
				slog.String("tenant", t.ID), slog.Any("error", t.Refusal))
			continue
		}
		// The barrier is restored from this node's own tenant-root record by
		// RestoreVolumeTenants. When it is absent, this node holds no key
		// material for the tenant; defer to lazy attach.
		tb, gerr := barrierReg.GetTenant(t.ID)
		if gerr != nil {
			logger.Info("volume tenant not provisioned on this node; deferring Host attach",
				slog.String("tenant", t.ID))
			continue
		}
		// A self-managed tenant comes up SEALED: the tenant admin must re-unseal
		// before the data plane is reachable, and the per-tenant Host builds
		// lazily on first access after unseal. Do NOT unseal or build its Host
		// here. Only a system-managed (auto-unseal) tenant is unsealed
		// credential-free (the system barrier is the unseal authority) and its
		// Host eagerly re-attached.
		if !t.BarrierAutoUnseal {
			logger.Info("volume tenant left sealed for tenant-managed unseal",
				slog.String("tenant", t.ID))
			continue
		}
		// Auto-unseal tenants are unsealed by RestoreVolumeTenants. Tolerate a
		// still-sealed barrier here as a best-effort fallback before attaching.
		if tb.IsSealed() {
			awaits, rerr := awaitsRecovery(ctx, tb)
			if rerr != nil {
				return &VolumeReattachError{TenantID: t.ID, Err: rerr}
			}
			if awaits {
				logger.Warn("volume tenant left sealed until its recovery quorum opens it",
					slog.String("tenant", t.ID))
				// Services, unlike Attach, keeps to a move hold or a fence
				// set since the start.
				hostReg.recovering.await(ctx, tb, func(ctx context.Context) {
					if _, aerr := hostReg.Services(ctx, t.ID); aerr != nil {
						logger.Warn("volume tenant recovered; its Host attaches on first access",
							slog.String("tenant", t.ID), slog.Any("error", aerr))
						return
					}
					logger.Info("re-attached volume tenant after its recovery",
						slog.String("tenant", t.ID))
				})
				continue
			}
			if uerr := barrierReg.UnsealTenant(ctx, t.ID, seal.Credentials{}); uerr != nil && !errors.Is(uerr, seal.ErrAlreadyUnsealed) {
				return &VolumeReattachError{TenantID: t.ID, Err: uerr}
			}
		}
		if aerr := hostReg.Attach(ctx, t.ID); aerr != nil {
			return &VolumeReattachError{TenantID: t.ID, Err: aerr}
		}
		logger.Info("re-attached volume tenant",
			slog.String("tenant", t.ID),
			slog.String("volume_pool", t.VolumePool))
	}
	return nil
}

// reattachRaftTenants eagerly re-starts the dedicated raft database shards of
// every IsolationRaft tenant whose per-tenant barrier is already available on
// THIS node after a restart. The barrier itself is restored beforehand by
// BarrierRegistry.RestoreVolumeTenants, which re-registers and (for
// auto-unseal tenants) unseals each barrier from the node-local persisted
// tenant-root record.
//
// TenantInfo is replicated cluster metadata, so this node sees every raft
// tenant — including those it holds no local key material for (e.g. it never
// received key delivery). A tenant ListTenants reports as refused
// (TenantInfo.Refusal) is skipped with an ERROR and its data is never opened.
// A tenant whose barrier is absent from the local registry is skipped and
// deferred to the TenantShardReconciler, which attaches it once key delivery
// completes.
//
// A self-managed tenant whose barrier is registered-but-sealed is left sealed
// — the tenant admin re-unseals and the shards attach lazily on first access.
// For an auto-unseal tenant whose barrier is ready, every dedicated database
// shard known to the local manager is eagerly re-attached on the shared host
// before serving so its data is reachable immediately. A shard whose
// re-attach fails aborts boot. An auto-unseal tenant whose record waits for
// its recovery quorum (awaitsRecovery) stays sealed, and its shards attach
// once the quorum opens the barrier.
func reattachRaftTenants(
	ctx context.Context,
	tenantSvc tenant.TenantServicer,
	barrierReg *seal.BarrierRegistry,
	raftReg *RaftBackendFactory,
	manager *database.Manager,
	logger *slog.Logger,
) error {
	tenants, err := listTenantsWhenReady(ctx, tenantSvc)
	if err != nil {
		return err
	}
	// Snapshot the manager's database list once: it is invariant across the
	// loop, so re-listing per tenant would be O(tenants x databases). A nil
	// manager only reaches here in tests that exercise the skip-everything
	// path; production always supplies one (BuildTenantInfra enforces it).
	var allDatabases []database.DatabaseInfo
	if manager != nil {
		allDatabases = manager.List()
	}
	for i := range tenants {
		t := tenants[i]
		if t.EffectiveIsolationType() != tenant.IsolationRaft {
			continue
		}
		if t.Refusal != nil {
			logger.Error("raft tenant refused on this node; shards not attached",
				slog.String("tenant", t.ID), slog.Any("error", t.Refusal))
			continue
		}
		// The barrier is restored from this node's own tenant-root record by
		// RestoreVolumeTenants. When it is absent, this node holds no key
		// material for the tenant yet; defer to the reconciler.
		tb, gerr := barrierReg.GetTenant(t.ID)
		if gerr != nil {
			logger.Info("raft tenant not yet provisioned on this node; deferring shard attach to reconciler",
				slog.String("tenant", t.ID))
			continue
		}
		// Self-managed tenants stay sealed: the admin re-unseals and the shards
		// attach lazily on first access. Do not unseal or start shards here.
		if !t.BarrierAutoUnseal {
			logger.Info("raft tenant left sealed for tenant-managed unseal",
				slog.String("tenant", t.ID))
			continue
		}
		// Auto-unseal tenants are unsealed by RestoreVolumeTenants. Tolerate a
		// still-sealed barrier here as a best-effort fallback before attaching.
		if tb.IsSealed() {
			awaits, rerr := awaitsRecovery(ctx, tb)
			if rerr != nil {
				return &RaftReattachError{TenantID: t.ID, Err: rerr}
			}
			if awaits {
				logger.Warn("raft tenant left sealed until its recovery quorum opens it",
					slog.String("tenant", t.ID))
				raftReg.recovering.await(ctx, tb, func(ctx context.Context) {
					// The tenant's databases may have changed since the start.
					var databases []database.DatabaseInfo
					if manager != nil {
						databases = manager.List()
					}
					if aerr := attachRaftDatabases(ctx, t.ID, databases, raftReg, logger); aerr != nil {
						logger.Warn("raft tenant recovered; its remaining shards attach on first access",
							slog.String("tenant", t.ID), slog.Any("error", aerr))
					}
				})
				continue
			}
			if uerr := barrierReg.UnsealTenant(ctx, t.ID, seal.Credentials{}); uerr != nil && !errors.Is(uerr, seal.ErrAlreadyUnsealed) {
				return &RaftReattachError{TenantID: t.ID, Err: uerr}
			}
		}
		// Eagerly re-start every dedicated raft database shard owned by this
		// tenant that the local manager knows about. The databases were
		// opened from the database catalog (placeholder backend + the
		// catalog record carrying the persisted shard ID); here we re-bind the live shard on
		// the shared host. Databases not present locally are attached by the
		// reconciler instead.
		if aerr := attachRaftDatabases(ctx, t.ID, allDatabases, raftReg, logger); aerr != nil {
			return aerr
		}
	}
	return nil
}

// attachRaftDatabases attaches the dedicated raft shard of each of databases
// that tenantID owns. It stops at the first that fails, with a
// *RaftReattachError.
func attachRaftDatabases(
	ctx context.Context,
	tenantID string,
	databases []database.DatabaseInfo,
	raftReg *RaftBackendFactory,
	logger *slog.Logger,
) error {
	for _, info := range databases {
		if info.TenantID != tenantID || info.Backend != database.BackendRaft {
			continue
		}
		if err := raftReg.Attach(ctx, tenantID, info.Name); err != nil {
			return &RaftReattachError{TenantID: tenantID, Database: info.Name, Err: err}
		}
		logger.Info("re-attached raft database shard",
			slog.String("tenant", tenantID),
			slog.String("database", info.Name),
			slog.Uint64("shard_id", info.ShardID))
	}
	return nil
}

// awaitsRecovery reports whether tb's root-key record is an installed recovery
// keyring: a record of an auto-unseal strategy that holds no wrap of the root
// key for it, which only the recovery holders' quorum opens. A record that
// cannot be read or decoded is not one; its unseal reports what is wrong. It
// returns an error for an installed keyring whose recovery domain is missing
// or cannot be read: no quorum opens that tenant.
func awaitsRecovery(ctx context.Context, tb *seal.TenantBarrier) (bool, error) {
	raw, err := tb.Barrier().ExportSealedBlob(ctx)
	if err != nil {
		return false, nil
	}
	var record seal.SealedRootKey
	if err := json.Unmarshal(raw, &record); err != nil {
		return false, nil
	}
	switch record.Strategy {
	case "", seal.StrategyNone, seal.StrategyShamir:
		return false, nil
	}
	if len(record.Ciphertext) != 0 || len(record.Nonce) != 0 ||
		len(record.HardwarePayload) != 0 || len(record.Metadata) != 0 {
		return false, nil
	}
	if _, _, err := tb.Barrier().HolderRoster(ctx, seal.DomainRecovery); err != nil {
		return false, fmt.Errorf("recovery keyring: %w", err)
	}
	return true, nil
}

// recoveryAttach runs the attaches that wait for a tenant's recovery quorum
// for the registry that owns it. The zero value is ready.
type recoveryAttach struct {
	mu      sync.Mutex
	stopped bool
	cancels []context.CancelFunc
	running sync.WaitGroup
}

// await runs attach once, on its own goroutine, when tb is next unsealed, or
// now when it already is. attach's context has ctx's values but outlives ctx;
// stop ends it.
func (a *recoveryAttach) await(ctx context.Context, tb *seal.TenantBarrier, attach func(context.Context)) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		cancel()
		return
	}
	a.cancels = append(a.cancels, cancel)
	a.mu.Unlock()

	start := sync.OnceFunc(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.stopped {
			return
		}
		a.running.Go(func() {
			defer cancel()
			attach(ctx)
		})
	})
	tb.Barrier().OnUnsealed(func(context.Context) { start() })
	// The quorum may have opened the barrier before the observer was set.
	if !tb.IsSealed() {
		start()
	}
}

// stop ends the wait: no attach starts after it, and one that is running is
// cancelled and has returned when stop does.
func (a *recoveryAttach) stop() {
	a.mu.Lock()
	a.stopped = true
	cancels := a.cancels
	a.cancels = nil
	a.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	a.running.Wait()
}
