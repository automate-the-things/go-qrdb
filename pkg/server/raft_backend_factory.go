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

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Compile-time interface assertion: RaftBackendFactory satisfies
// service.ShardRestarter, enabling ONLINE backup restore (stop -> import ->
// restart) for the dedicated per-database Raft shards it manages.
var _ service.ShardRestarter = (*RaftBackendFactory)(nil)

// placementResolveTimeout bounds a placement-table lookup performed while
// resolving a dedicated-raft database's shard, so a stalled read pipeline does
// not block shard resolution indefinitely.
const placementResolveTimeout = 5 * time.Second

// ErrRaftDatabaseUnknown is returned when a dedicated-raft database cannot be
// resolved to a persisted shard (no on-disk metadata for the (tenant, db) pair).
var ErrRaftDatabaseUnknown = errors.New("server: dedicated-raft database not found")

// ErrRaftBackendUnavailable is returned when the RaftBackendFactory is consulted
// without the shared host, barrier registry, or database-info source configured.
var ErrRaftBackendUnavailable = errors.New("server: raft backend factory not configured")

// ErrShardMigrationInProgress is returned by Services while a tenant's dedicated
// raft shards are being recycled by an encryption migration. It is retryable:
// once the keyed barrier is installed and the shards re-attach, the resolve
// succeeds.
var ErrShardMigrationInProgress = errors.New("server: tenant raft shard encryption migration in progress")

// refusalFromPlacement returns *database.DroppingError when p's replicated
// drop fence (placement.Placement.Dropping) is set, so Services refuses a
// dedicated-raft database's shard -- before starting one for a database
// already being torn down, and before returning an already-cached bundle
// for a drop that started after it was cached (go-qrdb#482).
//
// Unlike database.Manager's own local fence, this one is checked
// identically on every node: the placement table is replicated, so every
// replica answers the same way regardless of which node issued the Drop or
// which one currently leads the shard.
//
// p is nil when the configured info source carries no placement entry at
// all -- a Phase-4b single-node database created before placement existed,
// or a fallback-only info source with no replicated table behind it -- and
// that is not a refusal: there is no replicated fence to check, and the
// database's own local database.Manager fence (see Manager.Get) already
// covers it.
func refusalFromPlacement(db string, p *placement.Placement) error {
	if p != nil && p.Dropping {
		return &database.DroppingError{Name: db}
	}
	return nil
}

// RaftBackendError wraps a failure starting, resolving, or stopping a dedicated
// per-database raft shard. It identifies the (tenant, db) pair and the operation.
type RaftBackendError struct {
	TenantID string
	Database string
	Op       string
	Err      error
}

// Error implements the error interface.
func (e *RaftBackendError) Error() string {
	return "server: raft backend " + e.Op + " for " + e.TenantID + "/" + e.Database + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for errors.Is/As.
func (e *RaftBackendError) Unwrap() error { return e.Err }

// ShardNotManagedError is returned by RaftBackendFactory's
// service.ShardRestarter methods (StopForRestore, RestartAfterRestore) when
// shardID is not a dedicated per-database Raft shard this factory manages —
// e.g. the system shard, a shard hosted on a different node, or (for
// RestartAfterRestore) a shard with no pending StopForRestore call.
type ShardNotManagedError struct {
	ShardID uint64
}

// Error implements the error interface.
func (e *ShardNotManagedError) Error() string {
	return "server: shard " + strconv.FormatUint(e.ShardID, 10) + " is not a dedicated raft shard managed by this node"
}

// raftShardKey identifies a dedicated raft shard by its owning tenant and
// database name. Two tenants may use the same database name; the composite key
// keeps their dedicated shards distinct.
type raftShardKey struct {
	tenantID string
	database string
}

// raftShard owns one dedicated per-database raft group running on the shared
// system Host. Its on-disk state-machine data lives under the tenant's DataRoot
// ({DataRoot}/databases/{db}/shard-<N>), encrypted at rest under the tenant
// barrier's DEK; the Raft log stays in the shared host LogDB. It exposes a full
// data-plane service set (KV/MVCC/lease/watch/timeseries/...) bound to its shard.
type raftShard struct {
	tenantID string
	database string
	shardID  uint64
	// replicaID is this node's replica ID in the shard -- the
	// placement-assigned one, not necessarily the factory's localReplicaID.
	replicaID uint64
	dataDir   string // absolute shard DataDir (absDir); SM Pebble at {dataDir}/shard-{shardID}
	// explicitRoot is set when dataDir is the explicit data_dir the
	// database's catalog record names, which may lie outside the node group
	// root and the volume pools; purgeShard removes it by
	// requireExplicitPurgeable instead of requirePurgeablePath.
	explicitRoot bool
	// stateStorage is the store the group's state machine runs on; a
	// memory state machine keeps no {dataDir}/shard-{shardID} store, its
	// durable state being the WAL and the snapshots it references.
	stateStorage database.BackendType
	hub          *watch.Hub
	lessor       *lease.Lessor
	services     *DatabaseServices
	cancel       context.CancelFunc
	// vector is the shard's own vector service, built on the first
	// resolution once the shard serves reads; closeVector stops it.
	vectorMu      sync.Mutex
	vector        service.VectorServicer
	vectorBundle  *DatabaseServices
	closeVector   func() error
	vectorStopped bool

	// dedicatedWAL is the per-tenant-KEY WAL store registered in the shared
	// host's multiplex for this shard (4d Option C), or nil when the shard uses
	// the shared system-barrier WAL. On teardown it is unregistered and closed.
	dedicatedWAL logdb.LogDB

	// startedObserver records that the local replica was started with
	// quicraftconfig.Config.IsObserver set — i.e. the placement listed it as
	// a (not-yet-promoted) observer at start time. go-quicraft latches this
	// LOCAL role for the life of the in-process replica and cross-checks it
	// against the replicated membership on every config change
	// (checkSelfRole), so once the shard's leader promotes this replica to a
	// voting member the running replica must be restarted with the flag
	// clear or it refuses to campaign or serve leader reads forever. The
	// TenantShardReconciler reads this through StartedAsObserver to drive
	// exactly that restart.
	startedObserver bool

	// hadPlacement records whether THIS shard was resolved through a real
	// placement entry (pInfo != nil) at the time it was started, as opposed
	// to the Phase-4b fallback path (no placement store wired in at all, or
	// no entry for this database). Services' cache-hit branch uses it to
	// tell two identically-shaped "placementInfo returned ok=false" results
	// apart: a fallback shard that never had placement to check in the
	// first place (ok=false forever, by design) versus a placement-resolved
	// shard whose entry has since been deleted entirely -- which only
	// happens at the very end of a completed drop
	// (finishRaftPlacementTeardown) -- and must be refused even though there
	// is no longer a Dropping flag anywhere to read (go-qrdb#482 round 3,
	// finding 6). The reconciler evicts a dropped database's cache entry
	// asynchronously (on its next tick), so without this check a request
	// landing in the window between the placement delete and that eviction
	// would succeed against a database gone everywhere else in the cluster.
	hadPlacement bool
}

// raftDatabaseInfoSource resolves the dedicated shard ID and on-disk DataDir for
// a (tenant, db) pair from the persisted database metadata. It is satisfied by
// a database.Manager via managerRaftInfoSource and by the replicated placement
// table via placementRaftInfoSource.
type raftDatabaseInfoSource interface {
	// databaseInfo returns the allocated shard ID and on-disk DataDir for the
	// (tenant, db) database, or ok=false when no such database exists or it is
	// not owned by the tenant. ignoreFence resolves a database whose local
	// drop fence is set: the drop itself (FenceServices) is the one caller
	// that must reach a database its own fence refuses.
	databaseInfo(tenantID, db string, ignoreFence bool) (shardID uint64, dataDir string, ok bool)

	// placementInfo returns the full Placement for (tenantID, db) when
	// placement-based routing is configured and the local node hosts a replica
	// of that database. It reports false when no placement entry exists, when
	// the local node has no assigned replica, or when placement routing is not
	// configured (meta-derived sources always return false). A placement
	// table that cannot be READ is an error, never "no entry": answering a
	// read failure with "unknown" is what a drop reads as "no store to
	// clear".
	placementInfo(tenantID, db string) (*placement.Placement, bool, error)

	// dedicatedWAL reports whether the (tenant, db) database opted into a
	// per-tenant-KEY WAL (4d Option C). Meta-derived sources read the persisted
	// DatabaseInfo flag; the placement source reads the replicated entry so a
	// follower honors the same WAL routing the leader chose at create time.
	// A placement table that cannot be read is an error, never "no entry".
	dedicatedWAL(tenantID, db string) (bool, error)

	// stateStorage returns the store the (tenant, db) database records for
	// its group's state machine, or empty when it records none. The
	// placement source falls back to the catalog only when no placement
	// entry exists; a placement read failure is an error, so a transient
	// fault never starts the group on another state store.
	stateStorage(tenantID, db string) (database.BackendType, error)

	// recordedIncarnation returns the incarnation the replicated catalog
	// records for the (tenant, db) database, or ok=false when it records
	// none. FenceServices reads it to refuse a shard the name resolves to
	// that is not the dropping incarnation's. A catalog that cannot be read
	// is an error, never "no record".
	recordedIncarnation(ctx context.Context, tenantID, db string) (incarnation string, ok bool, err error)

	// recordedDataDir returns the explicit data_dir the replicated catalog
	// records for the (tenant, db) database, or ok=false when it records
	// none. A placed group starts there. A catalog that cannot be read is
	// an error, never "no record".
	recordedDataDir(ctx context.Context, tenantID, db string) (dataDir string, ok bool, err error)
}

// RaftBackendFactory manages the lifecycle of dedicated per-database raft groups
// for IsolationRaft tenants. Each dedicated raft database runs as its own shard
// on the SHARED system Host: the shard's on-disk state-machine data is rooted
// under the tenant's DataRoot (via quicraftconfig.Config.DataDir) while the Raft
// log remains in the shared host LogDB. The factory builds and caches the
// data-plane service set per (tenant, db); the resolver routes IsolationRaft
// requests to it, and the daemon boot re-attaches each tenant's shards.
//
// RaftBackendFactory is safe for concurrent use.
type RaftBackendFactory struct {
	host *quicraft.Host
	// nodeGroupRoot is {nodeDataDir}/tenants (WithNodeGroupRoot); empty
	// means a purge accepts only a local volume pool path.
	nodeGroupRoot string
	// leaderOf reads a shard's current leader replica. It is the host's
	// LeaderID; LeadsShard reads leadership through it alone.
	leaderOf    func(shardID uint64) (replicaID uint64, known bool, err error)
	adapter     *raftbackend.HostAdapter
	featureGate *featuregate.Gate
	// isolationPolicy is the live cluster isolation policy every database
	// group's vector service enforces (strict isolation refuses a
	// system-tenant namespace); without it no vector service is built.
	isolationPolicy tenant.ClusterIsolationPolicyReader
	localReplicaID  uint64
	localRaftAddr   string
	barrierReg      *seal.BarrierRegistry
	dbInfo          raftDatabaseInfoSource
	logger          *slog.Logger

	// walMux, when non-nil, is the shared host's multiplex LogDB into which a
	// dedicated per-tenant-KEY WAL is registered for a shard that opted into
	// 4d Option C. A shard that requires a dedicated WAL does not start on a
	// host without one (database.TenantWALUnavailableError).
	walMux *database.MultiplexLogDB

	// mu guards shards, starting, pendingRestore and generation. It is never
	// held across a Raft read or propose, nor across a wait for an election:
	// a shard start resolves its placement and its members' identities with
	// mu released (planStart), since those read the system shard, and waits
	// for the shard to serve with mu released (startPlanned), since that
	// lasts as long as the shard's election. A system shard that stalls, or
	// a shard whose quorum has not formed, must not stall every other
	// database's resolve and stop on this node behind it.
	mu     sync.Mutex
	shards map[raftShardKey]*raftShard

	// sealWatched records the tenant barriers carrying this factory's
	// OnSealing observer, so each barrier gets exactly one however many of
	// its shards start. Guarded by mu.
	sealWatched map[*seal.StorageBarrier]struct{}
	// isolation reports a tenant's isolation, so a prefix tenant's group
	// (which has no tenant barrier) runs under the node barrier. Nil means
	// every tenant must have a tenant barrier.
	isolation TenantIsolationLookup
	// sealing records the watched barriers that have begun to seal and not
	// been unsealed since: no shard of theirs starts while one is listed, so
	// nothing opens a tenant's WAL between the seal's drain of its shards and
	// the wipe of its key (go-qrdb#683). Guarded by mu.
	sealing map[*seal.StorageBarrier]struct{}

	// starting holds the starts in flight: a shard started on the host and
	// waiting to serve, cached in shards only once it does. A caller that
	// would have queued behind the start on mu waits on its ready channel
	// instead (awaitStartsLocked), so what each caller observes is what it
	// observed when the start held mu throughout.
	starting map[raftShardKey]*startingShard

	// purging holds the purges in flight: a database whose shard has been
	// forgotten and is being stopped and removed from disk. A recreate of
	// the same name starts its group under the same parent directory, so no
	// start of the key begins until the purge closes the channel
	// (reservePurgeLocked); otherwise the purge's RemoveAll would delete
	// the successor's files. Guarded by mu.
	purging map[raftShardKey]chan struct{}

	// failedPurges records, per key, the incarnation whose purge stopped
	// and forgot its shard but failed to remove the replica's log or its
	// data directory. The shard is no longer cached, so ListStarted and a
	// repeated CloseAndPurge cannot find it: the record is what a retry
	// (CloseAndPurge for the same shard ID, or RetryFailedPurges on the
	// reconciler's next pass) completes, and it is dropped only once both
	// removals have succeeded. Guarded by mu.
	failedPurges map[raftShardKey]*failedPurge

	// purgeHook, when non-nil, runs at the start of a purge, after the key
	// is forgotten and reserved and before the shard stops. It is a
	// TEST-ONLY seam, used to hold a purge open while a recreate starts.
	// Production leaves it nil.
	purgeHook func(key raftShardKey)
	// purgeWaitHook, when non-nil, runs when a resolve of key begins to
	// wait for a purge in flight. TEST-ONLY, like purgeHook.
	purgeWaitHook func(key raftShardKey)

	// generation counts the shards removed from shards (forgetLocked,
	// CloseAll) and the purges of a database, cached or not (CloseAndPurge).
	// A start planned with mu released re-checks it before starting: a
	// change means another pass stopped a shard or purged a database while
	// the plan read, so the plan may rest on a placement that no longer
	// holds and is made again.
	generation uint64

	// identitiesOverride, when non-nil, replaces service.MemberIdentities
	// in planStart. It is a TEST-ONLY seam, used to hold the system-shard
	// read a start makes and show no lock is held across it. Production
	// leaves it nil.
	identitiesOverride func(ctx context.Context, shardID, replicaID uint64, join bool, peers map[uint64]string) (map[uint64]string, error)

	// pendingRestore tracks shards evicted from shards by StopForRestore that
	// have not yet been restarted by RestartAfterRestore, keyed by shard ID
	// so RestartAfterRestore (which is given only the shard ID by
	// service.RestoreShardOnline) can recover which (tenant, database) to
	// re-Attach. An entry lives here only for the brief window between the
	// two calls during an online backup restore.
	pendingRestore map[uint64]raftShardKey

	// migrating marks tenant IDs whose barrier is mid-encryption-recycle. While
	// set, Services returns ErrShardMigrationInProgress for ANY of that tenant's
	// databases instead of lazily rebuilding a shard against the stale
	// (pre-migration) tenant barrier — the IsolationRaft analogue of
	// TenantHostRegistry.migrating. Keyed by tenantID (string).
	migrating sync.Map

	// recodeOverride, when non-nil, replaces the per-store re-encryption step in
	// MigrateTenantEncryption. It is a TEST-ONLY seam used to inject a recode
	// failure and exercise the crash-safe rollback path (staging removal, journal
	// failure, barrier-untouched, shard re-attach). Production leaves it nil.
	recodeOverride recodeFunc

	// importSessionCfg bounds a chunked import session on every shard this
	// factory builds (config.ImportSession, "import_session:" in YAML). The
	// zero value resolves to the package defaults WithImportSessionLimits
	// documents. See WithImportSessionConfig.
	importSessionCfg qrdbconfig.ImportSessionConfig

	// indexCfg caps the secondary indexes of every shard this factory builds
	// (config.Index, "index:" in YAML), each shard on its own. The zero value
	// leaves them unlimited. See WithIndexConfig.
	indexCfg qrdbconfig.IndexConfig

	// tsCfg caps the metric names of every shard this factory builds
	// (config.TimeSeries.MaxMetrics), each shard on its own. The zero value
	// leaves them unlimited. See WithTimeSeriesConfig.
	tsCfg qrdbconfig.TimeSeriesConfig

	// watchHubOpts configures every shard's watch hub. See
	// WithWatchHubOptions.
	watchHubOpts []watch.HubOption

	// snapshotEntries and compactionOverhead are the automatic snapshot
	// cadence of every shard this factory starts: the system shard's
	// raft.snapshot_entries and raft.compaction_overhead. Zero takes
	// go-quicraft's default, exactly as it does for the system shard. See
	// WithSnapshotSettings.
	snapshotEntries    uint64
	compactionOverhead uint64

	// leaseCfg sets the lease checkpoint interval and failover grace of every
	// shard this factory builds (config.Lease, "lease:" in YAML). The zero
	// value resolves to the lease package defaults. See WithLeaseConfig.
	leaseCfg qrdbconfig.LeaseConfig

	// startGate admits each shard start against a whole-node seal's pause
	// (ShardPauser.beginStart); ShardPauser.SetTenants installs it. Unset, it
	// admits every start.
	startGate atomic.Pointer[ShardPauser]

	// homeLeaderReady is told the tenant whose home group this node has
	// become ready to lead (OnHomeLeaderReady). Unset, LeaderReady does
	// nothing.
	homeLeaderReady atomic.Pointer[func(tenantID string)]
}

// RaftBackendOption customizes a RaftBackendFactory.
type RaftBackendOption func(*RaftBackendFactory)

// WithFeatureGate makes the factory's shards propose guarded writes only once
// gate enables them for the shard's group. It is required whenever the shared
// Host has a transport: without it such a Host's shards are never sent a
// command an older replica could not apply (see raftbackend.HostAdapter.
// FeatureEnabled).
// TenantIsolationLookup reports a tenant's isolation mode.
type TenantIsolationLookup func(ctx context.Context, tenantID string) (tenant.IsolationType, error)

// WithTenantIsolation sets the tenant isolation lookup. With it, a backend:
// raft database of a prefix tenant runs its own group under the node barrier
// (the node encryptor); without it, every tenant needs a tenant barrier.
func WithTenantIsolation(lookup TenantIsolationLookup) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.isolation = lookup }
}

// WithNodeGroupRoot names the node-dir root, {nodeDataDir}/tenants, under
// which IsolationRootResolver places a prefix or barrier tenant's groups. A
// purge accepts a shard directory inside it as well as one inside a local
// volume pool; without it, only a volume pool path is purged.
func WithNodeGroupRoot(nodeDataDir string) RaftBackendOption {
	return func(f *RaftBackendFactory) {
		if nodeDataDir != "" {
			f.nodeGroupRoot = filepath.Join(nodeDataDir, "tenants")
		}
	}
}

// requirePurgeablePath fails unless dir is strictly inside the node group
// root or inside one of this node's local volume pools.
func (f *RaftBackendFactory) requirePurgeablePath(dir string) error {
	if f.nodeGroupRoot != "" {
		if rel, err := filepath.Rel(f.nodeGroupRoot, filepath.Clean(dir)); err == nil &&
			rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return nil
		}
	}
	return f.barrierReg.RequirePathInsideLocalPools(context.Background(), dir)
}

// requireShardPurgeable fails unless rs's data directory may be removed: an
// explicit data_dir by requireExplicitPurgeable, any other by
// requirePurgeablePath.
func (f *RaftBackendFactory) requireShardPurgeable(rs *raftShard) error {
	if rs.explicitRoot {
		return f.requireExplicitPurgeable(rs.dataDir)
	}
	return f.requirePurgeablePath(rs.dataDir)
}

// requireExplicitPurgeable fails for an explicit data_dir no purge may
// remove: empty, the filesystem root, a relative or unclean path, the node
// group root itself or any of its ancestors. The placement resolver checks
// an explicit data_dir against the tenant's root when the tenant owns one;
// the database's data_dir root claim keeps another database out of it.
func (f *RaftBackendFactory) requireExplicitPurgeable(dir string) error {
	refuse := func(reason string) error {
		return fmt.Errorf("explicit raft data_dir %q is not purgeable: %s", dir, reason)
	}
	switch {
	case dir == "":
		return refuse("empty path")
	case !filepath.IsAbs(dir):
		return refuse("not an absolute path")
	case filepath.Clean(dir) != dir:
		return refuse("not a clean path")
	case dir == string(filepath.Separator) || filepath.Dir(dir) == dir:
		return refuse("filesystem root")
	}
	if f.nodeGroupRoot != "" {
		rel, err := filepath.Rel(dir, filepath.Clean(f.nodeGroupRoot))
		if err == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel))) {
			return refuse("the node group root or one of its ancestors")
		}
	}
	return nil
}

// ExplicitDataDirForeignError refuses a replica's explicit raft data_dir
// that already holds an entry the database's own shard does not own. The
// data_dir is copied from the catalog record, written on the creating
// node, so on a replica with a different disk layout it can name another
// store; the shard neither opens there nor deletes it at drop.
type ExplicitDataDirForeignError struct {
	Dir     string
	Entry   string
	ShardID uint64
}

func (e *ExplicitDataDirForeignError) Error() string {
	return fmt.Sprintf("explicit raft data_dir %q holds %q, which shard %d does not own", e.Dir, e.Entry, e.ShardID)
}

// explicitShardEntries are the names a shard creates under its data
// directory: its state-machine store and, only when the shard has a WAL of
// its own (dedicatedWAL), that WAL. A shard on the shared host WAL owns no
// `wal` entry: one there is another store's, never the shard's to remove.
func explicitShardEntries(shardID uint64, dedicatedWAL bool) []string {
	own := []string{"shard-" + strconv.FormatUint(shardID, 10)}
	if dedicatedWAL {
		own = append(own, dedicatedWALSubdir)
	}
	return own
}

// requireExplicitShardDir validates, on this replica, the explicit
// data_dir the catalog names before the shard opens anything under it:
// the path rules of requireExplicitPurgeable, and a directory that is
// missing, empty or holds only the shard's own entries (explicitShardEntries:
// a `wal` entry counts as the shard's only when dedicatedWAL).
func (f *RaftBackendFactory) requireExplicitShardDir(dir string, shardID uint64, dedicatedWAL bool) error {
	if err := f.requireExplicitPurgeable(dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("inspect explicit raft data_dir %q: %w", dir, err)
	}
	own := explicitShardEntries(shardID, dedicatedWAL)
	for _, e := range entries {
		if !slices.Contains(own, e.Name()) {
			return &ExplicitDataDirForeignError{Dir: dir, Entry: e.Name(), ShardID: shardID}
		}
	}
	return nil
}

// purgeExplicitShardDir removes only what the shard owns under an explicit
// data_dir, its state-machine store and, when it has one (dedicatedWAL), its
// dedicated WAL, and then the directory itself only when nothing else is
// left in it. A shard on the shared host WAL never removes a `wal` entry.
func purgeExplicitShardDir(dir string, shardID uint64, dedicatedWAL bool) error {
	for _, name := range explicitShardEntries(shardID, dedicatedWAL) {
		if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	entries, err := os.ReadDir(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil
	case err != nil:
		return err
	case len(entries) > 0:
		return nil
	}
	if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// groupBarrier returns the barrier a tenant's database groups run under: the
// tenant barrier for a barrier, volume or raft tenant, the node barrier for a
// prefix tenant (nodeScoped). Anything else fails closed.
func (f *RaftBackendFactory) groupBarrier(ctx context.Context, tenantID string) (tb *seal.TenantBarrier, nodeScoped bool, err error) {
	tb, err = f.barrierReg.GetTenant(tenantID)
	if err == nil {
		return tb, false, nil
	}
	if !errors.Is(err, seal.ErrTenantNotFound) || f.isolation == nil {
		return nil, false, err
	}
	iso, lerr := f.isolation(ctx, tenantID)
	if lerr != nil {
		return nil, false, lerr
	}
	if iso != tenant.IsolationPrefix {
		return nil, false, err
	}
	sys := f.barrierReg.SystemBarrier()
	if sys == nil {
		return nil, false, err
	}
	return seal.WrapTenantBarrier(tenantID, sys), true, nil
}

// GroupBarrierReady reports whether the barrier tenantID's groups run under is
// present and unsealed; a prefix tenant resolves to the node barrier.
func (f *RaftBackendFactory) GroupBarrierReady(ctx context.Context, tenantID string) (bool, error) {
	tb, _, err := f.groupBarrier(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return tb != nil && !tb.IsSealed(), nil
}

// HostsShard reports whether this factory has started the (tenant, db) group.
func (f *RaftBackendFactory) HostsShard(tenantID, db string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	return ok
}

// HostsDatabase reports whether (tenant, db) is a backend: raft database
// this factory serves: its group is started here, or its info source knows
// its shard.
func (f *RaftBackendFactory) HostsDatabase(tenantID, db string) (bool, error) {
	if f == nil {
		return false, nil
	}
	if f.HostsShard(tenantID, db) {
		return true, nil
	}
	if src, ok := f.dbInfo.(*placementRaftInfoSource); ok && src != nil {
		// A placement that names only other nodes (*placement.NotAReplicaError)
		// or cannot be read is returned, never answered "not a group": the
		// caller would then serve the database from the shared store, which
		// the real replicas never see. The refusal is what forwards the
		// request to a replica.
		_, _, _, found, err := src.databaseAndPlacementInfo(tenantID, db)
		if err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
		// No placement: a dropping database still routes here, so its fence
		// refuses requests.
		_, _, ok := src.fallback.databaseInfo(tenantID, db, true)
		return ok, nil
	}
	// A dropping database still routes here, so its fence refuses requests.
	_, _, ok := f.dbInfo.databaseInfo(tenantID, db, true)
	return ok, nil
}

func WithFeatureGate(gate *featuregate.Gate) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.featureGate = gate }
}

// WithClusterIsolationPolicy wires the live cluster isolation policy into
// every database group's vector service -- the same reader lifecycle wires
// into the shared vector service. A factory without one builds no vector
// service rather than one that skips the strict-isolation check.
func WithClusterIsolationPolicy(r tenant.ClusterIsolationPolicyReader) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.isolationPolicy = r }
}

// WithImportSessionConfig bounds a chunked import session on every shard
// this factory builds. Omitting it leaves every shard at the package
// defaults WithImportSessionLimits documents, not unbounded staging.
func WithImportSessionConfig(cfg qrdbconfig.ImportSessionConfig) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.importSessionCfg = cfg }
}

// WithIndexConfig caps the secondary indexes of every shard this factory
// builds at cfg.MaxIndexes, each shard on its own. Omitting it leaves them
// unlimited.
func WithIndexConfig(cfg qrdbconfig.IndexConfig) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.indexCfg = cfg }
}

// WithTimeSeriesConfig caps the metric names of every shard this factory
// builds at cfg.MaxMetrics, each shard on its own. Omitting it leaves them
// unlimited.
func WithTimeSeriesConfig(cfg qrdbconfig.TimeSeriesConfig) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.tsCfg = cfg }
}

// WithWatchHubOptions configures the watch hub of every shard this factory
// builds: the node's watch.buffer_size and the watch.max_watchers limit its
// other hubs share. Omitting it leaves each hub at the package defaults,
// unlimited.
func WithWatchHubOptions(opts ...watch.HubOption) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.watchHubOpts = opts }
}

// WithSnapshotSettings gives every shard the factory starts the system
// shard's automatic snapshot cadence: a snapshot every snapshotEntries
// applied entries, keeping compactionOverhead entries of log behind it. A
// dedicated shard, an isolated tenant's home group among them, then compacts its
// log as the system shard does, and a replica that falls behind the
// compacted log catches up by snapshot install. Zero takes go-quicraft's
// default for that field.
func WithSnapshotSettings(snapshotEntries, compactionOverhead uint64) RaftBackendOption {
	return func(f *RaftBackendFactory) {
		f.snapshotEntries = snapshotEntries
		f.compactionOverhead = compactionOverhead
	}
}

// WithLeaseConfig sets the checkpoint interval and failover grace the lease
// sweeper of every shard this factory builds runs with. Omitting it leaves
// both at the lease package defaults.
func WithLeaseConfig(cfg qrdbconfig.LeaseConfig) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.leaseCfg = cfg }
}

// WithMultiplexLogDB wires the shared host's multiplex LogDB so the factory can
// register a dedicated per-tenant-KEY WAL for shards that opted into 4d Option C.
// When unset (single-node/standalone, or seal disabled) every shard uses the
// shared system-barrier WAL (Route A) and the opt-in is ignored with a log line.
func WithMultiplexLogDB(mux *database.MultiplexLogDB) RaftBackendOption {
	return func(f *RaftBackendFactory) { f.walMux = mux }
}

// LocalRootResolver resolves the local volume-pool DataRoot for a tenant
// without opening any storage. It is injected into placementRaftInfoSource so
// follower replicas (whose placement Replica.DataRoot is empty) can determine
// their own local shard DataDir. It is satisfied by
// (*seal.BarrierRegistry).LocalTenantDataRoot.
type LocalRootResolver func(ctx context.Context, tenantID string) (string, error)

// TenantServiceIsolation adapts a tenant service to a TenantIsolationLookup.
func TenantServiceIsolation(svc tenant.TenantServicer) TenantIsolationLookup {
	return func(ctx context.Context, tenantID string) (tenant.IsolationType, error) {
		info, err := svc.GetTenant(ctx, tenantID)
		if err != nil {
			return "", err
		}
		return info.IsolationType, nil
	}
}

// IsolationRootResolver resolves the root a tenant's database groups live
// under (OD-1 A): a volume or raft tenant's own data root (tenantRoot), and
// for a prefix or barrier tenant, which has no data root of its own,
// {nodeDataDir}/tenants/<tenant> on the node's data dir. A group's data then
// sits at {root}/databases/<db>/shard-<N>.
func IsolationRootResolver(lookup TenantIsolationLookup, nodeDataDir string, tenantRoot LocalRootResolver) LocalRootResolver {
	return func(ctx context.Context, tenantID string) (string, error) {
		iso, err := lookup(ctx, tenantID)
		if err != nil {
			return "", err
		}
		switch iso {
		case tenant.IsolationPrefix, tenant.IsolationBarrier:
			if nodeDataDir == "" {
				return "", fmt.Errorf("server: no node data dir for the raft groups of %s tenant %q", iso, tenantID)
			}
			return filepath.Join(nodeDataDir, "tenants", tenantID), nil
		default:
			if tenantRoot == nil {
				return "", &RaftGroupVolumePoolRequiredError{TenantID: tenantID, Isolation: iso}
			}
			return tenantRoot(ctx, tenantID)
		}
	}
}

// RaftGroupVolumePoolRequiredError refuses a raft database group of a
// tenant whose isolation roots it in a volume pool (IsolationVolume,
// IsolationRaft) on a node that has no volume pool configured. Prefix and
// barrier tenants' groups root on the node data dir and need no pool.
type RaftGroupVolumePoolRequiredError struct {
	TenantID  string
	Isolation tenant.IsolationType
}

func (e *RaftGroupVolumePoolRequiredError) Error() string {
	return fmt.Sprintf("server: %s tenant %q: its raft database groups need a volume pool, and none is configured on this node", e.Isolation, e.TenantID)
}

// WithPlacementInfoSource makes the replicated placement table the source of
// truth for resolving a dedicated-raft database's shard. When a placement entry
// for (tenant, db) exists and assigns a replica to localNodeID, that entry's
// shard ID and the local replica's DataRoot are used; otherwise resolution
// falls back to the catalog-derived source so Phase-4b single-node databases
// (created before placement) keep working unchanged. store and localNodeID must
// be non-empty for the override to take effect.
//
// resolver is optional: when non-nil it is called to compute the local
// DataRoot for a follower replica whose placement Replica.DataRoot is empty
// (BUG 1 fix — leaders record "" for remote replicas so each node resolves
// its own path). When resolver is nil, replicas with an empty DataRoot fall
// back to the meta-derived source.
func WithPlacementInfoSource(store *placement.Store, localNodeID string, resolver ...LocalRootResolver) RaftBackendOption {
	return func(f *RaftBackendFactory) {
		if store == nil || localNodeID == "" || f.dbInfo == nil {
			return
		}
		var res LocalRootResolver
		if len(resolver) > 0 {
			res = resolver[0]
		}
		f.dbInfo = &placementRaftInfoSource{
			store:             store,
			localNodeID:       localNodeID,
			fallback:          f.dbInfo,
			timeout:           placementResolveTimeout,
			localRootResolver: res,
			isolation:         f.isolation,
			logger:            f.logger,
		}
	}
}

// PlacementReplicaNodes reads the replica nodes of a backend: raft
// database's own Raft group from the replicated placement table, for the
// binding block database info reports. A database without a placement entry,
// or one the table cannot be read for, names none.
func PlacementReplicaNodes(store *placement.Store) database.RaftReplicaNodes {
	return func(tenantID, db string) []string {
		if store == nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), placementResolveTimeout)
		defer cancel()
		p, err := store.Get(ctx, tenantID, db)
		if err != nil || p == nil {
			return nil
		}
		nodes := make([]string, 0, len(p.Replicas))
		for _, r := range p.Replicas {
			nodes = append(nodes, r.NodeID)
		}
		return nodes
	}
}

// NewRaftBackendFactory creates a factory that hosts dedicated per-database raft
// groups on the shared system Host. localReplicaID and localRaftAddr identify
// the local replica on the shared host (used as the single member of each MVP
// single-node shard). barrierReg supplies the per-tenant at-rest encryptor and
// sealed-state gate; dbInfo resolves the persisted shard ID and DataRoot path
// for each (tenant, db) database. All four dependencies must be non-nil for the
// factory to resolve any database.
func NewRaftBackendFactory(
	host *quicraft.Host,
	localReplicaID uint64,
	localRaftAddr string,
	barrierReg *seal.BarrierRegistry,
	dbInfo raftDatabaseInfoSource,
	logger *slog.Logger,
	opts ...RaftBackendOption,
) *RaftBackendFactory {
	if logger == nil {
		logger = slog.Default()
	}
	var (
		adapter  *raftbackend.HostAdapter
		leaderOf func(uint64) (uint64, bool, error)
	)
	if host != nil {
		adapter = raftbackend.New(host)
		leaderOf = host.LeaderID
	}
	f := &RaftBackendFactory{
		host:           host,
		leaderOf:       leaderOf,
		adapter:        adapter,
		localReplicaID: localReplicaID,
		localRaftAddr:  localRaftAddr,
		barrierReg:     barrierReg,
		dbInfo:         dbInfo,
		logger:         logger,
		shards:         make(map[raftShardKey]*raftShard),
		pendingRestore: make(map[uint64]raftShardKey),
	}
	for _, opt := range opts {
		opt(f)
	}
	if host != nil {
		f.adapter = raftbackend.New(host, raftbackend.WithFeatureGate(f.featureGate))
	}
	return f
}

// NewRaftBackendFactoryFromManager is the daemon-facing constructor that derives
// the database-info source from a database.Manager.
func NewRaftBackendFactoryFromManager(
	host *quicraft.Host,
	localReplicaID uint64,
	localRaftAddr string,
	barrierReg *seal.BarrierRegistry,
	manager *database.Manager,
	logger *slog.Logger,
	opts ...RaftBackendOption,
) *RaftBackendFactory {
	return NewRaftBackendFactory(host, localReplicaID, localRaftAddr, barrierReg,
		&managerRaftInfoSource{manager: manager}, logger, opts...)
}

// refusalForCached re-checks the replicated placement fence for (tenantID,
// db) against a shard already known to be cached (rs), and is what Services'
// cache-hit branch and RefuseIfDropping both delegate to. pInfo, infoOK are
// the placement entry the caller read for the database with f.mu released:
// the read is a Raft read of the system shard.
//
// pInfo, infoOK are re-read from the info source on every call rather than
// cached on rs, because the whole point is to observe a fence set (or an
// entry deleted) AFTER rs was populated (go-qrdb#482).
//
// A shard ID mismatch (the stale-incarnation case cachedServices evicts
// on) is deliberately NOT checked here. RefuseIfDropping, this
// function's other caller, re-reads f.shards fresh on every call (see its
// own comment), so rs by the time it gets here is already whatever the
// cache currently holds -- not a shard pinned once when some earlier handle
// was built. Comparing rs.shardID against the current placement would then
// only ever compare the cache's latest entry against itself, which can
// never observe a mismatch no matter how stale the ORIGINAL caller's
// resolution was. The comparison was briefly added for this reason before
// the review that caught it, and it is unneeded for a further reason: a
// dedicated-raft database's vector service is bound to its own shard ID, so
// a vector handle resolved before a drop proposes into that shard, never
// into a successor's. See the shared-store side instead
// (restServiceRegistry.refuseIfDropping).
func refusalForCached(db string, rs *raftShard, pInfo *placement.Placement, infoOK bool) error {
	if infoOK {
		return refusalFromPlacement(db, pInfo)
	}
	if rs.hadPlacement {
		// This shard was originally resolved through a real placement
		// entry, and that entry is now gone entirely -- not merely marked
		// dropping, but deleted, which only happens at the very end of a
		// completed drop (finishRaftPlacementTeardown). There is no
		// Dropping flag left anywhere to read, and the reconciler has not
		// evicted this cache entry yet (its teardown is asynchronous), so
		// without this check a request landing in this window would
		// succeed against a database that no longer exists anywhere else
		// in the cluster (go-qrdb#482 round 3, finding 6). A shard that
		// never had placement to begin with (rs.hadPlacement false -- the
		// Phase-4b fallback path) reports infoOK=false permanently and
		// must not be refused on that basis alone.
		return &database.DroppingError{Name: db}
	}
	return nil
}

// cachedServices decides what a cached shard may serve. It reads the
// database's placement, a Raft read of the system shard, so the caller MUST
// NOT hold f.mu: it takes f.mu itself only to evict.
//
// A shard is cached by (tenant, database) NAME, but a database dropped and
// created again under that name is a different database on a different
// shard -- shard IDs are never issued twice (database.Manager), so the shard
// ID identifies the incarnation. The cached shard is therefore checked
// against the current placement on every call:
//
//   - placement names a DIFFERENT shard: the cached one belongs to a dropped
//     incarnation. It is removed from the cache and retired here (stop, purge
//     its state-machine directory), and again tells the caller to resolve
//     the current shard instead. If another caller removed it during the
//     read, that caller retires it. Serving it would route the new
//     database's writes into the old one; fencing through it would unfence
//     a shard being torn down.
//   - placement is GONE for a shard resolved through placement: its database
//     was dropped. Services refuses with DroppingError; FenceServices
//     reports the database unknown -- it has no current store to mark, and
//     the doomed one must not be.
//   - placement cannot be READ: an error, on either path. It is never
//     treated as "gone".
//   - otherwise the cached services are served, after Services re-consults
//     the replicated drop marker (a drop that started after the shard was
//     cached).
func (f *RaftBackendFactory) cachedServices(key raftShardKey, rs *raftShard, honorFence bool) (svcs *DatabaseServices, again bool, err error) {
	tenantID, db := key.tenantID, key.database
	pInfo, infoOK, err := f.dbInfo.placementInfo(tenantID, db)
	if err != nil {
		return nil, false, &RaftBackendError{TenantID: tenantID, Database: db, Op: "placement-lookup", Err: err}
	}
	switch {
	case infoOK && pInfo.ShardID != rs.shardID:
		if f.forgetIfCached(key, rs) {
			f.logger.Info("evicting a dropped incarnation's shard; the database was created again on a new shard",
				slog.String("tenant", tenantID), slog.String("database", db),
				slog.Uint64("old_shard_id", rs.shardID), slog.Uint64("shard_id", pInfo.ShardID))
			f.retireShard(rs)
		}
		return nil, true, nil
	case !infoOK && rs.hadPlacement && !honorFence:
		return nil, false, &RaftBackendError{TenantID: tenantID, Database: db, Op: "resolve", Err: ErrRaftDatabaseUnknown}
	}
	if honorFence {
		if err := refusalForCached(db, rs, pInfo, infoOK); err != nil {
			return nil, false, err
		}
	}
	return f.withVector(rs), false, nil
}

// forgetLocked drops key's shard, if cached, from the cache and advances
// generation, so a start planned before the removal is planned again. The caller MUST hold
// f.mu.
func (f *RaftBackendFactory) forgetLocked(key raftShardKey) {
	delete(f.shards, key)
	f.generation++
}

// forgetIfCached drops rs from the cache if the cache still holds it under
// key, and reports whether it did: a decision made on a read taken with f.mu
// released holds only for the shard it was made on.
func (f *RaftBackendFactory) forgetIfCached(key raftShardKey, rs *raftShard) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.shards[key] != rs {
		return false
	}
	f.forgetLocked(key)
	return true
}

// retireShard stops a shard evicted from the cache and removes its own
// state-machine directory. It MUST be called without f.mu: stopping waits on
// the Raft host. The database's data directory is shared by every
// incarnation of the name, so only the retired shard's shard-<id>
// subdirectory is removed and the current shard's survives.
// watchSealLocked arranges for every shard of tenantID to be stopped before
// tb's key is wiped, whichever path seals it. A sealed tenant's dedicated WAL
// cannot encrypt, and go-quicraft fails permanently every shard in a commit
// batch whose SaveState errors: left running, one tenant's seal would take the
// system shard down with it. The observer runs inside StorageBarrier.Seal with
// the key still live, and stops the shards -- closed, not purged -- so the
// tenant's reconciler starts them again once it is unsealed. The caller MUST
// hold f.mu.
func (f *RaftBackendFactory) watchSealLocked(tenantID string, tb *seal.TenantBarrier) {
	sb := tb.Barrier()
	if sb == nil {
		return
	}
	if _, ok := f.sealWatched[sb]; ok {
		return
	}
	if f.sealWatched == nil {
		f.sealWatched = make(map[*seal.StorageBarrier]struct{})
	}
	f.sealWatched[sb] = struct{}{}
	sb.OnSealing(func(context.Context) error { return f.stopTenantShards(tenantID, sb) })
	sb.OnUnsealed(func(context.Context) {
		f.mu.Lock()
		delete(f.sealing, sb)
		f.mu.Unlock()
	})
}

// stopTenantShards evicts and stops every shard this node runs for tenantID,
// joining the errors so one failing shard does not keep the rest running.
// It first lists sb as sealing, so no new start of the tenant begins, and
// waits out every start of the tenant already in flight: a founding shard
// still waiting to serve runs on the host and is cached, and so stopped
// here, or has failed and stopped itself, before the key is wiped.
func (f *RaftBackendFactory) stopTenantShards(tenantID string, sb *seal.StorageBarrier) error {
	f.mu.Lock()
	if sb != nil {
		if f.sealing == nil {
			f.sealing = make(map[*seal.StorageBarrier]struct{})
		}
		f.sealing[sb] = struct{}{}
	}
	f.awaitStartsLocked(func(k raftShardKey, _ *startingShard) bool { return k.tenantID == tenantID })
	var stopping []*raftShard
	for key, rs := range f.shards {
		if key.tenantID == tenantID {
			delete(f.shards, key)
			stopping = append(stopping, rs)
		}
	}
	f.mu.Unlock()

	var errs []error
	for _, rs := range stopping {
		if err := f.stopShard(rs); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (f *RaftBackendFactory) retireShard(rs *raftShard) {
	if err := f.stopShard(rs); err != nil {
		f.logger.Warn("failed to stop a dropped incarnation's shard",
			slog.String("tenant", rs.tenantID), slog.String("database", rs.database),
			slog.Uint64("shard_id", rs.shardID), slog.Any("error", err))
		return
	}
	smDir := filepath.Join(rs.dataDir, "shard-"+strconv.FormatUint(rs.shardID, 10))
	if err := os.RemoveAll(smDir); err != nil {
		f.logger.Warn("failed to remove a dropped incarnation's shard data",
			slog.String("tenant", rs.tenantID), slog.String("database", rs.database),
			slog.Uint64("shard_id", rs.shardID), slog.Any("error", err))
	}
}

// RefuseIfDropping re-checks the replicated placement fence for (tenantID,
// db) against whatever shard bundle is CURRENTLY cached for it -- read fresh
// from f.shards on every call, not a specific shard pinned once at some
// earlier resolution -- WITHOUT resolving or caching a new one.
//
// Writes to a dedicated-raft database do not need it: they carry the drop
// fence guard into the database's own shard, which refuses them at apply
// time. It exists for the vector view's check-before-write fence
// (databaseFence), built unconditionally by resolve's IsolationRaft branch
// for every branch: a dedicated-raft database's bundle carries its own
// vector service (newRaftShardVector), and this check runs before each of
// its writes.
//
// A database this factory has never resolved at all reports no refusal:
// there is nothing cached to check staleness against, and the NEXT
// Services call for it performs the identical cold-path check on its own.
func (f *RaftBackendFactory) RefuseIfDropping(tenantID, db string) error {
	if f == nil || f.dbInfo == nil {
		return nil
	}
	f.mu.Lock()
	rs, ok := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	f.mu.Unlock()
	if !ok {
		return nil
	}
	pInfo, infoOK, err := f.dbInfo.placementInfo(tenantID, db)
	if err != nil {
		return &RaftBackendError{TenantID: tenantID, Database: db, Op: "placement-lookup", Err: err}
	}
	return refusalForCached(db, rs, pInfo, infoOK)
}

// Services returns the data-plane service set backing the dedicated raft
// database (tenantID, db), starting and caching the shard on first access. The
// tenant's barrier must already be registered and unsealed; a sealed or missing
// barrier returns an error so the request fails closed.
//
// When the configured info source carries a placement entry for (tenantID, db)
// that assigns a replica to the local node, Services starts the shard as a
// placement-aware member: every assigned replica bootstraps with the full
// placement member set (join=false, replicaID=placement-assigned), the same
// membership model the system shard uses. This is correct for both initial
// creation and restart re-attach. If no placement is found the existing
// single-node path is used unchanged (Phase-4b compatibility).
func (f *RaftBackendFactory) Services(ctx context.Context, tenantID, db string) (*DatabaseServices, error) {
	return f.services(ctx, tenantID, db, true)
}

// FenceServices returns the same service set Services does, WITHOUT
// refusing a database whose replicated placement entry is marked dropping.
//
// It exists for exactly one caller: DROP DATABASE writing -- or, on a failed
// drop, removing -- the drop fence inside the database's own shard
// (service.StoreResolver.FenceTarget). The replicated placement marker is
// set before that write, so Services would refuse the very drop that set
// it. Nothing else may use it: every data-plane resolution goes through
// Services, which is what keeps a database being dropped unresolvable.
//
// The shard is resolved by name, so it is returned only while the catalog
// records incarnation for the name: a drop that resumes after another drop
// finished it and the name was created again would otherwise fence the
// successor's new shard, which is live while its marker is absent. The
// catalog is read after the shard is resolved, and a successor's shard
// exists only after the successor's record does, which is only once this
// incarnation's record is gone; so a record of incarnation read here means
// the shard resolved is not a successor's. Anything else is refused with
// *database.DropSupersededError (go-qrdb#893).
func (f *RaftBackendFactory) FenceServices(ctx context.Context, tenantID, db, incarnation string) (*DatabaseServices, error) {
	svcs, err := f.services(ctx, tenantID, db, false)
	if err != nil {
		return nil, err
	}
	recorded, ok, err := f.dbInfo.recordedIncarnation(ctx, tenantID, db)
	if err != nil {
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "incarnation-lookup", Err: err}
	}
	if !ok || recorded != incarnation {
		return nil, &database.DropSupersededError{Name: db, TenantID: tenantID}
	}
	return svcs, nil
}

// services is Services and FenceServices. honorFence selects whether the
// replicated placement drop marker refuses the resolution.
func (f *RaftBackendFactory) services(ctx context.Context, tenantID, db string, honorFence bool) (*DatabaseServices, error) {
	if f == nil || f.host == nil || f.barrierReg == nil || f.dbInfo == nil {
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "resolve", Err: ErrRaftBackendUnavailable}
	}

	key := raftShardKey{tenantID: tenantID, database: db}
	// f.mu is taken only to read and change the cache, never across a Raft
	// read: each pass snapshots the cache, reads the system shard with f.mu
	// released, and acts only if the cache still says what the read was
	// decided on. A pass whose snapshot went stale makes way for the next.
	forceJoin := false
	for {
		f.mu.Lock()
		rs, cached := f.shards[key]
		inFlight := f.starting[key]
		purge := f.purging[key]
		generation := f.generation
		f.mu.Unlock()

		switch {
		case purge != nil && !cached:
			// A purge of this name's previous shard is stopping it and
			// removing its directory, which a successor's group shares: no
			// start of the name begins until the purge is done.
			if hook := f.purgeWaitHook; hook != nil {
				hook(key)
			}
			select {
			case <-purge:
			case <-ctx.Done():
				return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "resolve", Err: ctx.Err()}
			}
			continue
		case cached:
			services, again, err := f.cachedServices(key, rs, honorFence)
			if !again {
				return services, err
			}
		case inFlight != nil:
			// Another caller's start of this shard is waiting for it to
			// serve. The next pass serves the shard it cached or, if that
			// start failed, makes a start of its own -- what this caller did
			// when it queued behind the start on f.mu, ctx or no ctx.
			<-inFlight.ready
			continue
		default:
			// Do not lazily rebuild any shard whose TENANT barrier is mid-recycle:
			// it would open the stale (pre-migration) barrier against data being
			// re-encrypted and cache the broken shard. Guard is tenant-granular
			// (keyed by tenantID) so a db that was not yet started when the
			// recycle began is also blocked. The caller retries once the
			// migration completes.
			if _, migrating := f.migrating.Load(tenantID); migrating {
				return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "resolve", Err: ErrShardMigrationInProgress}
			}
			plan, err := f.planStart(ctx, tenantID, db, honorFence, forceJoin)
			if err != nil {
				return nil, err
			}
			rs, again, err := f.startPlanned(ctx, key, plan, generation)
			switch {
			case again:
			case err == nil:
				return f.withVector(rs), nil
			case !forceJoin && plan.isObserver && !plan.join && errors.Is(err, quicraft.ErrNonVotingRoleInMembers):
				// An ObserverReady replica with NO persisted shard state: its
				// prior join bootstrap was wiped (demotion purge racing a
				// re-add, an operator clearing the volume) while the placement
				// still records the post-bootstrap state. Starting it
				// join=false would seed a fresh voting membership naming an
				// observer, which go-quicraft rejects on first start. Re-enter
				// the join bootstrap window instead — the replica has no data,
				// so streaming the leader's snapshot again is exactly the
				// recovery it needs.
				f.logger.Warn("observer replica has no persisted state; re-entering join bootstrap window",
					slog.String("tenant", tenantID),
					slog.String("database", db),
					slog.Uint64("shard_id", plan.shardID),
					slog.Uint64("replica_id", plan.replicaID))
				forceJoin = true
			default:
				return nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "resolve", Err: err}
		}
	}
}

// shardStartPlan is what starting a database's shard was decided on: the
// barrier, placement and member identities planStart read with f.mu
// released. startPlanned acts on it only while the cache still agrees.
type shardStartPlan struct {
	tenantID string
	db       string
	shardID  uint64
	dataDir  string
	// explicitRoot is set when dataDir is the explicit data_dir the
	// database's catalog record names (raftShard.explicitRoot).
	explicitRoot bool
	tb           *seal.TenantBarrier
	replicaID    uint64
	join         bool
	isObserver   bool
	members      map[uint64]string
	peers        map[uint64]string
	identities   map[uint64]string
	dedicatedWAL bool
	hadPlacement bool
	// stateStorage is the store the database records for its group's
	// state machine; empty runs it over the default.
	stateStorage database.BackendType
}

// planStart resolves everything starting (tenantID, db)'s shard needs. The
// placement entry and the members' identities are Raft reads of the system
// shard, so the caller MUST NOT hold f.mu. forceJoin re-enters the join
// bootstrap window for an ObserverReady replica that has no persisted state.
func (f *RaftBackendFactory) planStart(ctx context.Context, tenantID, db string, honorFence, forceJoin bool) (*shardStartPlan, error) {
	tb, nodeScoped, err := f.groupBarrier(ctx, tenantID)
	if err != nil {
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "barrier-lookup", Err: err}
	}
	if tb.IsSealed() {
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "resolve", Err: seal.ErrSealed}
	}
	// The observer is registered under f.mu, which guards sealWatched; it is
	// released before the Raft reads below. A prefix tenant's group runs
	// under the node barrier, whose seal pauses every shard of the node, so
	// it registers no per-tenant observer.
	f.mu.Lock()
	if !nodeScoped {
		f.watchSealLocked(tenantID, tb)
	}
	f.mu.Unlock()

	// M2: single store.Get covers both the shard info and the placement entry.
	// When the info source is a placementRaftInfoSource, databaseAndPlacementInfo
	// is called once; for all other source types we use the standard two-step.
	var (
		shardID      uint64
		dataDir      string
		pInfo        *placement.Placement
		explicitRoot bool
	)
	if src, ok := f.dbInfo.(*placementRaftInfoSource); ok {
		var (
			resolved bool
			perr     error
		)
		shardID, dataDir, pInfo, explicitRoot, resolved, perr = src.databaseAndPlacementLocation(tenantID, db)
		if perr != nil {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "placement-lookup", Err: perr}
		}
		if !resolved {
			// Placement table had no entry (or resolver not wired); fall back.
			shardID, dataDir, resolved = src.fallback.databaseInfo(tenantID, db, !honorFence)
			if !resolved {
				return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "db-info", Err: ErrRaftDatabaseUnknown}
			}
		}
	} else {
		var resolved bool
		shardID, dataDir, resolved = f.dbInfo.databaseInfo(tenantID, db, !honorFence)
		if !resolved {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "db-info", Err: ErrRaftDatabaseUnknown}
		}
		var perr error
		pInfo, _, perr = f.dbInfo.placementInfo(tenantID, db)
		if perr != nil {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "placement-lookup", Err: perr}
		}
	}

	// Cold-path check, mirroring the cache-hit one above: refuse before
	// ever starting or attaching a shard for a database whose replicated
	// placement entry is already marked dropping (go-qrdb#482).
	if honorFence {
		if err := refusalFromPlacement(db, pInfo); err != nil {
			return nil, err
		}
	}

	// Phase 4c-1d: when the info source carries a placement entry that assigns a
	// replica to the local node, start the dedicated shard as a placement member.
	//
	// Every assigned replica bootstraps with the FULL placement member set and
	// join=false, mirroring the system shard's membership model. This is correct
	// for both initial creation (all replicas bootstrap the group together once
	// their barrier key arrives and quorum forms) and restart re-attach (the
	// shared host LogDB restores each replica's persisted log and committed
	// membership; re-applying the bootstrap members on top is safe — see
	// go-quicraft Host.StartShard, which reconciles membership from committed
	// config-change entries).
	//
	// A follower MUST NOT re-attach with join=true: go-quicraft treats a
	// join=true start as a brand-new joining replica (peer.MarkJoining) with no
	// initial membership, which defers serving its state machine until a fresh
	// snapshot arrives from the leader. An already-populated replica restarted
	// that way answers reads with 404 until then — silently stranding committed
	// data on whichever node happens to serve the request (the dedicated-group
	// no-data-loss restart bug).
	//
	// Phase 4c-2 (observer-first, see the elastic-scaling design doc
	// §B.2/§D.4): a replica added DYNAMICALLY after group formation (via
	// PlaceAdditional / DatabaseService.ScaleForTenant) has no committed log
	// of its own and MUST start with join=true so go-quicraft streams it a
	// snapshot from the leader — the leader admits it as a NON-VOTING
	// observer (RaftHost.AddObserver) BEFORE this attach, so the join
	// bootstrap window never changes the group's existing voting quorum.
	// Founding members, and any replica that has already caught up from a
	// prior join=true bootstrap (whether or not it has since been promoted
	// to a full voter), always use join=false — this is the no-data-loss
	// restart invariant, and it is orthogonal to voter/observer status: that
	// status lives entirely in the committed Raft config, restored from
	// LogDB on any join=false restart regardless of this flag. The
	// placement-entry's Replica.State distinguishes the states: it is
	// ReplicaStateObserver exactly once, for a replica's first attach after
	// being placed by PlaceAdditional and admitted as an observer, and is
	// promoted by TenantShardReconciler to ReplicaStateObserverReady once
	// go-quicraft reports the join bootstrap window closed (see
	// JoinObserver), then to ReplicaStateActive once the shard's current
	// leader promotes the observer to a full voting member (see Promoter).
	// ReplicaStateActive is the zero value, so every placement entry
	// persisted before this field existed (no "state" key) and every
	// Scheduler.Place-computed founding placement decodes to join=false
	// unchanged.
	// 4d Option C: resolve whether this shard opted into a per-tenant-KEY WAL.
	// The placement entry is authoritative cluster-wide (so followers agree with
	// the leader); the meta-derived source covers Phase-4b single-node databases.
	// The group's state storage comes from the same one placement read: a
	// second read that failed must never swap in another store.
	dedicatedWAL := false
	var stateStorage database.BackendType
	if pInfo != nil {
		dedicatedWAL = pInfo.DedicatedWAL
		stateStorage = database.BackendType(pInfo.StateStorage)
	} else {
		var werr, serr error
		dedicatedWAL, werr = f.dbInfo.dedicatedWAL(tenantID, db)
		stateStorage, serr = f.dbInfo.stateStorage(tenantID, db)
		if err := errors.Join(werr, serr); err != nil {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "placement-lookup", Err: err}
		}
	}
	if nodeScoped && dedicatedWAL {
		// The per-tenant-KEY WAL needs a tenant key; a prefix tenant has none.
		// The shard does not start: a database that asked for its own WAL is
		// never silently moved onto the shared, node-keyed one.
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "dedicated-wal",
			Err: &database.TenantWALUnavailableError{TenantID: tenantID, ShardID: shardID, Err: database.ErrDedicatedWALNoTenantKey}}
	}
	if !nodeScoped && f.isolation != nil {
		// A volume tenant's group log always lives under its own key and root.
		iso, ierr := f.isolation(ctx, tenantID)
		if ierr != nil {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "isolation-lookup", Err: ierr}
		}
		if iso == tenant.IsolationVolume {
			dedicatedWAL = true
		}
	}

	// An explicit data_dir comes from the catalog record, written on the
	// creating node: on this replica it may name a root or another store.
	// Validate it here, against the WAL this shard resolves to and before
	// the shard opens anything under it.
	if explicitRoot {
		if err := f.requireExplicitShardDir(dataDir, shardID, dedicatedWAL); err != nil {
			return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "explicit-data-dir", Err: err}
		}
	}

	local := map[uint64]string{f.localReplicaID: f.localRaftAddr}
	plan := &shardStartPlan{
		tenantID:     tenantID,
		db:           db,
		shardID:      shardID,
		dataDir:      dataDir,
		explicitRoot: explicitRoot,
		tb:           tb,
		replicaID:    f.localReplicaID,
		members:      local,
		peers:        local,
		dedicatedWAL: dedicatedWAL,
		stateStorage: stateStorage,
	}
	if pInfo != nil {
		if localReplica, rOK := pInfo.ReplicaForNode(f.localRaftAddr); rOK {
			members := pInfo.Members()
			// Every replica the placement names, kept apart from members
			// (which the join path clears): it is who the founding
			// identities cover and who a joiner accepts its bootstrap from.
			peers := pInfo.Members()
			join := localReplica.State == placement.ReplicaStateObserver
			// The LOCAL role must agree with the replicated membership for
			// the whole observer window (go-quicraft checkSelfRole latches a
			// disagreement and refuses campaigning and leader reads): the
			// leader admits the replica via AddObserver before this attach,
			// and it stays an observer in committed membership through
			// ObserverReady until the leader's promotion — so IsObserver
			// covers BOTH states, while join marks only the very first
			// attach (the snapshot-bootstrap window).
			isObserver := localReplica.State == placement.ReplicaStateObserver ||
				localReplica.State == placement.ReplicaStateObserverReady
			// A joining observer bootstraps from the leader's snapshot; the
			// members map seeds a fresh voting membership and must not name
			// a non-voting replica (go-quicraft NonVotingRoleInMembersError),
			// so the join path passes none at all.
			if forceJoin && isObserver {
				join = true
			}
			if join {
				members = nil
			}
			plan.replicaID = localReplica.ReplicaID
			plan.join, plan.isObserver = join, isObserver
			plan.members, plan.peers = members, peers
			plan.hadPlacement = true
		}
	}

	// Every peer is placed on an existing cluster node, whose identity the
	// system shard has already committed.
	identities, err := f.memberIdentities(ctx, plan.shardID, plan.replicaID, plan.join, plan.peers)
	if err != nil {
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "member-identities", Err: err}
	}
	plan.identities = identities
	return plan, nil
}

// memberIdentities resolves the identities plan's peers committed to the
// system shard, through identitiesOverride when a test set one.
func (f *RaftBackendFactory) memberIdentities(ctx context.Context, shardID, replicaID uint64, join bool, peers map[uint64]string) (map[uint64]string, error) {
	if f.identitiesOverride != nil {
		return f.identitiesOverride(ctx, shardID, replicaID, join, peers)
	}
	return service.MemberIdentities(ctx, f.host, shardID, replicaID, join, peers)
}

// startingShard is a start in flight (RaftBackendFactory.starting). ready
// closes when the start ends, served or failed.
type startingShard struct {
	shardID uint64
	ready   chan struct{}
}

// startPlanned starts plan's shard and caches it, unless the cache moved
// while the plan was read: another pass started the shard or is starting it
// (the next pass serves it), a shard was removed (the plan may rest on a
// placement that no longer holds), or the tenant's migration began. again
// reports that case, and the caller plans again.
//
// The start on the host runs under f.mu, so two passes never start one
// shard; it is local -- it registers the WAL and starts the shard -- and
// reads nothing from the system shard. A founding replica then waits for
// the shard to serve with f.mu released, recorded in f.starting, and is
// cached only once it serves: until then no caller is handed a shard that
// cannot answer, and a failed start leaves nothing behind.
func (f *RaftBackendFactory) startPlanned(ctx context.Context, key raftShardKey, plan *shardStartPlan, generation uint64) (rs *raftShard, again bool, err error) {
	f.mu.Lock()
	if _, cached := f.shards[key]; cached || f.starting[key] != nil || f.purging[key] != nil || f.generation != generation {
		f.mu.Unlock()
		return nil, true, nil
	}
	if _, migrating := f.migrating.Load(key.tenantID); migrating {
		f.mu.Unlock()
		return nil, true, nil
	}
	if plan.tb != nil {
		if _, sealing := f.sealing[plan.tb.Barrier()]; sealing {
			f.mu.Unlock()
			return nil, false, &RaftBackendError{TenantID: plan.tenantID, Database: plan.db, Op: "resolve", Err: seal.ErrSealed}
		}
	}
	rs, err = f.startShardAsMember(plan)
	if err != nil {
		f.mu.Unlock()
		return nil, false, err
	}
	// Wait for leadership only when this node is a founding replica
	// (join=false). A joining follower is never the initial leader; waiting
	// on it would block until the leader is elected on another node.
	if plan.join {
		f.shards[key] = rs
		f.mu.Unlock()
		return rs, false, nil
	}
	start := &startingShard{shardID: plan.shardID, ready: make(chan struct{})}
	if f.starting == nil {
		f.starting = make(map[raftShardKey]*startingShard)
	}
	f.starting[key] = start
	f.mu.Unlock()

	if werr := WaitForShardServing(ctx, f.host, plan.shardID); werr != nil {
		_ = f.stopShard(rs)
		err = &RaftBackendError{TenantID: plan.tenantID, Database: plan.db, Op: "await-leader", Err: werr}
	}
	f.mu.Lock()
	delete(f.starting, key)
	if err == nil {
		f.shards[key] = rs
	}
	close(start.ready)
	f.mu.Unlock()
	if err != nil {
		return nil, false, err
	}
	return rs, false, nil
}

// awaitStartsLocked returns once no start in flight matches, waiting on
// each match's ready channel with f.mu released: a stop, a restore or a
// migration that would have queued behind the start on f.mu acts on the
// start's outcome, as it did then. The caller MUST hold f.mu, and holds it
// again on return.
func (f *RaftBackendFactory) awaitStartsLocked(match func(raftShardKey, *startingShard) bool) {
	for {
		var pending *startingShard
		for key, start := range f.starting {
			if match(key, start) {
				pending = start
				break
			}
		}
		if pending == nil {
			return
		}
		f.mu.Unlock()
		<-pending.ready
		f.mu.Lock()
	}
}

// LeadsDatabase reports whether this node's replica currently leads the
// dedicated Raft group of (tenantID, db). It consults only shards this node
// has already started -- it never attaches one -- so asking about a database
// this node is not a member of is free of side effects and answers false.
// The reclaim sweeper uses it to decide which node sweeps a dedicated-group
// database's reclaim jobs (go-qrdb#547).
func (f *RaftBackendFactory) LeadsDatabase(tenantID, db string) bool {
	if f == nil || f.host == nil {
		return false
	}
	f.mu.Lock()
	rs, ok := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	f.mu.Unlock()
	if !ok {
		return false
	}
	info, err := f.host.ShardInfo(rs.shardID)
	return err == nil && info != nil && info.IsLeader
}

// OnHomeLeaderReady registers fn to be told, by LeaderReady, each tenant whose
// home group this node has become ready to lead. It replaces any handler
// registered before.
func (f *RaftBackendFactory) OnHomeLeaderReady(fn func(tenantID string)) {
	f.homeLeaderReady.Store(&fn)
}

// LeaderReady is the host's OnLeaderReady (LeaderEvents). When info reports
// this replica as the leader of a tenant's home group, ready to serve
// linearizable reads, it calls the OnHomeLeaderReady handler with the tenant.
// It runs on quicraft's event dispatcher goroutine. A start registers its
// shard under mu before the shard can elect, so the lookup here, taken under
// mu, sees every shard an event can name.
func (f *RaftBackendFactory) LeaderReady(info quicraftconfig.LeaderInfo) {
	if info.LeaderID == 0 || info.LeaderID != info.ReplicaID {
		return
	}
	fn := f.homeLeaderReady.Load()
	if fn == nil {
		return
	}
	if tenantID, ok := f.homeTenantOf(info.ShardID); ok {
		(*fn)(tenantID)
	}
}

// homeTenantOf returns the tenant whose home group is shardID, among the
// shards this factory runs or is starting.
func (f *RaftBackendFactory) homeTenantOf(shardID uint64) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key, rs := range f.shards {
		if rs.shardID == shardID {
			return key.tenantID, key.database == database.TenantHomeName
		}
	}
	for key, start := range f.starting {
		if start.shardID == shardID {
			return key.tenantID, key.database == database.TenantHomeName
		}
	}
	return "", false
}

// Attach starts (and caches) a dedicated raft shard eagerly. It is used at boot
// to re-attach IsolationRaft databases before serving. It is idempotent: an
// already-attached database is a no-op.
func (f *RaftBackendFactory) Attach(ctx context.Context, tenantID, db string) error {
	_, err := f.Services(ctx, tenantID, db)
	return err
}

// StartedShard identifies a locally started dedicated raft shard.
type StartedShard struct {
	// TenantID is the tenant that owns the database.
	TenantID string
	// Database is the database name.
	Database string
	// Placed reports that the shard was started from a placement table
	// entry (a dedicated group, OD-1 A) rather than opened from the
	// database catalog. Only a placed shard whose entry is gone is purged
	// by the reconciler's catch-up for a missed delete event.
	Placed bool
	// shard is the start this entry lists, nil for a start still in
	// flight: CloseAndPurgeStarted acts only while the cache holds it, so
	// a successor started under the same name since the listing is left
	// alone.
	shard *raftShard
}

// ListStarted returns a snapshot of every (TenantID, Database) pair whose
// dedicated raft shard is currently started on this node and serving. It is
// used by the TenantShardReconciler to detect orphans (locally running shards
// with no matching placement entry). A start still waiting to serve is not
// listed: a caller that only acts on serving shards must not wait out an
// election. A caller that stops shards or reclaims their storage lists them
// with ListOnHost instead.
func (f *RaftBackendFactory) ListStarted() []StartedShard {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]StartedShard, 0, len(f.shards))
	for k, rs := range f.shards {
		out = append(out, StartedShard{TenantID: k.tenantID, Database: k.database, Placed: rs.hadPlacement, shard: rs})
	}
	return out
}

// ListOnHost returns a snapshot of every (TenantID, Database) pair whose
// dedicated raft shard is started on the host: serving, as ListStarted
// reports, or still waiting to serve. A start in flight runs on the host
// before it is cached, so a caller that seals a tenant or reclaims its
// storage enumerates through this, and Close then waits for each start in
// flight before it stops the shard. Listing one in ListStarted alone would
// leave it running over a wiped key or a removed directory.
func (f *RaftBackendFactory) ListOnHost() []StartedShard {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]StartedShard, 0, len(f.shards)+len(f.starting))
	for k, rs := range f.shards {
		out = append(out, StartedShard{TenantID: k.tenantID, Database: k.database, Placed: rs.hadPlacement, shard: rs})
	}
	for k := range f.starting {
		out = append(out, StartedShard{TenantID: k.tenantID, Database: k.database})
	}
	return out
}

// LeadsShard reports whether this node's replica currently leads the started
// dedicated shard for (tenantID, db). False for a shard that is not started
// here, and whenever leadership cannot be read. A background task that must
// run once per shard rather than once per replica -- the collection sweeper --
// asks this first, so its proposals come from the replica that would serve
// them anyway.
func (f *RaftBackendFactory) LeadsShard(tenantID, db string) bool {
	f.mu.Lock()
	rs, ok := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	f.mu.Unlock()
	if !ok || f.leaderOf == nil {
		return false
	}
	id, known, err := f.leaderOf(rs.shardID)
	return err == nil && known && id == rs.replicaID
}

// StartedAsObserver reports whether the locally running shard for
// (tenantID, db) was started with the observer role latched into its local
// go-quicraft configuration. False for a shard that is not started. The
// TenantShardReconciler uses this to detect a replica the shard's leader
// has since promoted to a voting member: the local role cannot change
// in-process, so the reconciler restarts the shard with the flag clear (see
// raftShard.startedObserver).
func (f *RaftBackendFactory) StartedAsObserver(tenantID, db string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs, ok := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	return ok && rs.startedObserver
}

// startShardAsMember builds the per-shard subsystems and starts plan's shard
// on the shared host with explicit membership control. plan.replicaID is the
// placement-assigned replica ID for the local node (the factory's own for a
// Phase-4b single-node shard). When plan.join is false, this node bootstraps
// with plan.members containing all initial replicas; when it is true, this
// node joins an existing group (members is ignored and may be empty). The
// caller holds f.mu, and the plan already carries every system-shard read
// the start needs (planStart). It does not wait for the shard to serve:
// startPlanned does, with f.mu released.
func (f *RaftBackendFactory) startShardAsMember(plan *shardStartPlan) (*raftShard, error) {
	tenantID, db, shardID, replicaID := plan.tenantID, plan.db, plan.shardID, plan.replicaID
	join, isObserver, tb := plan.join, plan.isObserver, plan.tb
	// quicraftconfig.Config.DataDir must be an absolute path; the volume-pool
	// DataRoot is contained but normalize defensively so a relative pool path
	// does not fail shard start.
	absDir, err := filepath.Abs(plan.dataDir)
	if err != nil {
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "data-dir", Err: err}
	}

	lessor := lease.NewLessor()
	hub := watch.NewHub(f.watchHubOpts...)
	createFn, err := newDataPlaneCreateFunc(tb, lessor, hub, plan.stateStorage)
	if err != nil {
		hub.Close()
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "state-storage", Err: err}
	}

	// 4d Option C: when the database opted into a per-tenant-KEY WAL and the
	// shared host carries a multiplex LogDB, open a dedicated single-barrier WAL
	// under the tenant's DataRoot encrypted by the tenant barrier and register it
	// for this shard BEFORE starting the shard, so the shard's recovery reads and
	// first appends route to it. Registration also makes the host's snapshot
	// encryptor (via WithShardBarriers) seal this shard's snapshots under the same
	// tenant barrier. If the opt-in cannot be honored (no multiplex, sealed/absent
	// barrier, or the WAL fails to open) the shard does not start.
	registeredWAL, err := f.openAndRegisterDedicatedWAL(tenantID, db, shardID, absDir, tb, plan.dedicatedWAL)
	if err != nil {
		return nil, err
	}

	shardCfg := quicraftconfig.Config{
		ShardID:    shardID,
		ReplicaID:  replicaID,
		DataDir:    absDir,
		IsObserver: isObserver,

		SnapshotEntries:    f.snapshotEntries,
		CompactionOverhead: f.compactionOverhead,
		MemberIdentities:   plan.identities,
	}
	// Only the start itself is held against a seal's pause: once StartShard
	// returns, the pause lists the shard and pauses it, so a slow election
	// below never holds a seal back.
	done, err := f.startGate.Load().beginStart()
	if err == nil {
		err = f.host.StartShard(plan.members, join, createFn, shardCfg)
		done()
	}
	if err != nil {
		if registeredWAL != nil {
			if detached, ok := f.walMux.Unregister(shardID); ok && detached != nil {
				_ = detached.Close()
			}
		}
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "start-shard", Err: err}
	}

	ctx, cancel := context.WithCancel(context.Background())
	rs := &raftShard{
		tenantID:     tenantID,
		database:     db,
		shardID:      shardID,
		replicaID:    replicaID,
		dataDir:      absDir,
		explicitRoot: plan.explicitRoot,
		stateStorage: plan.stateStorage,
		hub:          hub,
		lessor:       lessor,
		services:     buildDataPlaneServices(f.adapter, shardID, tenantID, hub, f.importSessionCfg, f.indexCfg, f.tsCfg, service.WithDedicatedKeyspace()),
		cancel:       cancel,
		dedicatedWAL: registeredWAL,

		startedObserver: isObserver,
		hadPlacement:    plan.hadPlacement,
	}
	rs.services.Name = db

	// Leader-side lease-expiry sweeper. The gate re-checks each tick so it is
	// correct across elections: only the current leader proposes revocations.
	// replicaID (the placement-assigned ID for this node) is used rather than
	// f.localReplicaID so multi-replica shards correctly gate on the right ID.
	if rs.services.Lease != nil {
		expiryOpts, err := service.LeaseExpiryOptions(f.adapter, shardID, f.leaseCfg)
		if err != nil {
			cancel()
			return nil, err
		}
		localReplicaID := replicaID
		go rs.lessor.RunExpiry(ctx, lease.DefaultExpiryInterval,
			func() bool {
				id, ok, lerr := f.host.LeaderID(shardID)
				return lerr == nil && ok && id == localReplicaID
			},
			rs.services.Lease.Revoke,
			f.logger,
			expiryOpts...,
		)
	}

	f.logger.Info("dedicated raft database shard started",
		slog.String("tenant", tenantID),
		slog.String("database", db),
		slog.Uint64("shard_id", shardID),
		slog.Uint64("replica_id", replicaID),
		slog.Bool("join", join),
		slog.Bool("observer", isObserver),
		slog.Bool("dedicated_wal", registeredWAL != nil),
		slog.String("data_dir", absDir))

	return rs, nil
}

// dedicatedWALSubdir is the subdirectory under a dedicated-raft database's
// DataRoot that holds its per-tenant-KEY WAL store (4d Option C). It is a
// sibling of the state-machine data so both live under the tenant's encrypted
// DataRoot subtree.
const dedicatedWALSubdir = "wal"

// openAndRegisterDedicatedWAL opens a dedicated single-barrier WAL under the
// shard's DataRoot encrypted by the tenant barrier and registers it in the
// shared host's multiplex for shardID. It returns the registered LogDB on
// success, and nil for a shard that did not ask for one. A shard that did ask
// and whose WAL cannot be had -- no multiplex wired, the barrier absent or
// sealed, the WAL failing to open or register -- gets a
// database.TenantWALUnavailableError and does not start: it never falls back
// to the shared WAL, which is under the node key. The caller holds f.mu.
func (f *RaftBackendFactory) openAndRegisterDedicatedWAL(
	tenantID, db string,
	shardID uint64,
	absDir string,
	tb *seal.TenantBarrier,
	dedicatedWAL bool,
) (logdb.LogDB, error) {
	if !dedicatedWAL {
		return nil, nil
	}
	unavailable := func(cause error) (logdb.LogDB, error) {
		f.logger.Error("dedicated tenant WAL unavailable; the shard does not start",
			slog.String("tenant", tenantID), slog.String("database", db),
			slog.Uint64("shard_id", shardID), slog.Any("error", cause))
		return nil, &RaftBackendError{TenantID: tenantID, Database: db, Op: "open-dedicated-wal",
			Err: &database.TenantWALUnavailableError{TenantID: tenantID, ShardID: shardID, Err: cause}}
	}
	if f.walMux == nil {
		return unavailable(database.ErrDedicatedWALNotWired)
	}
	if tb == nil {
		return unavailable(seal.ErrTenantNotFound)
	}
	if tb.IsSealed() {
		return unavailable(seal.ErrSealed)
	}
	barrier := tb.Barrier().EpochBarrier()
	walDir := filepath.Join(absDir, dedicatedWALSubdir)
	collector := database.NewRaftMetrics(
		syncwatch.WithLogger(f.logger),
		syncwatch.WithAttrs(slog.Uint64("shard_id", shardID), slog.String("database", db), slog.String("wal_dir", walDir)),
	)
	dedDB, err := database.OpenWAL(walDir, waldb.WithBarrier(barrier), waldb.WithMetrics(collector))
	if err != nil {
		return unavailable(err)
	}
	if err := f.walMux.Register(shardID, dedDB, barrier); err != nil {
		_ = dedDB.Close()
		return unavailable(err)
	}
	f.logger.Info("dedicated tenant WAL opened (per-tenant-KEY WAL, 4d Option C)",
		slog.String("tenant", tenantID), slog.String("database", db),
		slog.Uint64("shard_id", shardID), slog.String("wal_dir", walDir))
	return dedDB, nil
}

// Close stops the named tenant database's dedicated shard (releasing the Pebble
// lock on its DataRoot subtree) and evicts it from the cache. It does NOT close
// the shared host. It is a no-op for an unknown (tenant, db) pair.
func (f *RaftBackendFactory) Close(tenantID, db string) error {
	f.mu.Lock()
	key := raftShardKey{tenantID: tenantID, database: db}
	f.awaitStartsLocked(func(k raftShardKey, _ *startingShard) bool { return k == key })
	rs, ok := f.shards[key]
	if ok {
		f.forgetLocked(key)
	}
	f.mu.Unlock()
	if !ok {
		return nil
	}
	return f.stopShard(rs)
}

// CloseAndPurge stops the named tenant database's dedicated shard (as Close
// does) and then removes its on-disk dataDir subtree. It is used by
// TenantShardReconciler ONLY for demotion (placement says this node is no
// longer a replica) and full-database-delete teardown — NEVER for graceful
// process shutdown (CloseAll), which must leave data on disk for the next
// restart's re-attach. Purging on demotion closes a pre-existing
// encrypted-at-rest retention gap: a demoted replica's ciphertext previously
// remained on disk indefinitely after RebalanceService MOVE, scale-down, or
// DropForTenant. It is a no-op for an unknown (tenant, db) pair.
//
// shardID binds the purge to the incarnation the caller read (the shard the
// deleted or demoting placement named): a delete event delivered after the
// database was created again under the same name finds a shard with another
// ID cached and leaves it, and its data, alone.
func (f *RaftBackendFactory) CloseAndPurge(tenantID, db string, shardID uint64) error {
	f.mu.Lock()
	key := raftShardKey{tenantID: tenantID, database: db}
	f.awaitStartsLocked(func(k raftShardKey, _ *startingShard) bool { return k == key })
	f.awaitPurgeLocked(key)
	rs, ok := f.shards[key]
	if ok && rs.shardID != shardID {
		f.mu.Unlock()
		return nil
	}
	// Forget the key even when no shard is cached: a start planned with mu
	// released may have read the placement this purge follows, and holds
	// neither a cached shard nor a start in flight for the purge to find.
	// The generation it moves sends that plan back to read the placement
	// again, which no longer names the database; the delete event that
	// called this is consumed, so nothing would stop a shard it started.
	f.forgetLocked(key)
	if !ok {
		f.mu.Unlock()
		// A purge of this incarnation that stopped the shard but failed
		// to remove its log or directory left only its record: finish it.
		return f.retryFailedPurge(key, shardID)
	}
	release := f.reservePurgeLocked(key)
	f.mu.Unlock()
	defer release()
	return f.purgeShard(key, rs)
}

// CloseAndPurgeStarted is CloseAndPurge for the one start s names (a
// ListStarted or ListOnHost entry): it stops and purges the shard only if
// the cache still holds that start, compared under the factory lock, and is
// a no-op otherwise. A caller that decided on a listing -- the reconciler's
// purge of a shard whose placement is gone -- uses it so a drop and
// recreate in between never stops or purges the successor.
func (f *RaftBackendFactory) CloseAndPurgeStarted(s StartedShard) error {
	f.mu.Lock()
	key := raftShardKey{tenantID: s.TenantID, database: s.Database}
	f.awaitStartsLocked(func(k raftShardKey, _ *startingShard) bool { return k == key })
	f.awaitPurgeLocked(key)
	rs, ok := f.shards[key]
	if !ok || s.shard == nil || rs != s.shard {
		f.mu.Unlock()
		return nil
	}
	f.forgetLocked(key)
	release := f.reservePurgeLocked(key)
	f.mu.Unlock()
	defer release()
	return f.purgeShard(key, rs)
}

// reservePurgeLocked marks key as being purged, so no start of it begins
// (services waits, startPlanned plans again) until the returned release
// runs once the shard is stopped and its directory removed. A drop and
// recreate of the same name start the successor's group under the same
// parent directory the purge removes. Called with f.mu held; release takes
// it itself.
func (f *RaftBackendFactory) reservePurgeLocked(key raftShardKey) (release func()) {
	done := make(chan struct{})
	if f.purging == nil {
		f.purging = make(map[raftShardKey]chan struct{})
	}
	f.purging[key] = done
	return func() {
		f.mu.Lock()
		if f.purging[key] == done {
			delete(f.purging, key)
		}
		close(done)
		f.mu.Unlock()
	}
}

// awaitPurgeLocked waits, with f.mu released, until no purge of key is in
// flight. Called and returns with f.mu held.
func (f *RaftBackendFactory) awaitPurgeLocked(key raftShardKey) {
	for {
		done := f.purging[key]
		if done == nil {
			return
		}
		f.mu.Unlock()
		<-done
		f.mu.Lock()
	}
}

// failedPurge is a stopped, forgotten incarnation whose purge failed
// (RaftBackendFactory.failedPurges). logRemoved records that the replica's
// log is already gone, so a retry removes only the directory.
type failedPurge struct {
	rs         *raftShard
	logRemoved bool
}

// purgeShard stops rs, already forgotten by the cache, and removes its log
// and data directory. A removal that fails after the stop is recorded in
// failedPurges for a retry.
func (f *RaftBackendFactory) purgeShard(key raftShardKey, rs *raftShard) error {
	if hook := f.purgeHook; hook != nil {
		hook(key)
	}
	if err := f.stopShard(rs); err != nil {
		return err
	}
	return f.cleanupRecorded(key, &failedPurge{rs: rs}, true)
}

// cleanupRecorded runs the removals of fp's stopped shard and keeps
// f.failedPurges in step: the record is stored when a removal fails and
// dropped once both have succeeded. removeDir false removes only the log
// (and an explicit root's shard-own entries): a successor of the same key
// now owns the shared directory. The caller holds the key's purge
// reservation.
func (f *RaftBackendFactory) cleanupRecorded(key raftShardKey, fp *failedPurge, removeDir bool) error {
	err := f.cleanupShard(fp, removeDir)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		if f.failedPurges == nil {
			f.failedPurges = make(map[raftShardKey]*failedPurge)
		}
		f.failedPurges[key] = fp
		return err
	}
	if f.failedPurges[key] == fp {
		delete(f.failedPurges, key)
	}
	return nil
}

// RetryFailedPurges completes every recorded purge whose log or directory
// removal failed (failedPurges). The reconciler calls it on each pass: the
// failed shard is no longer started, so its listing cannot find it. Errors
// are joined; a purge that fails again stays recorded.
func (f *RaftBackendFactory) RetryFailedPurges() error {
	f.mu.Lock()
	keys := make([]raftShardKey, 0, len(f.failedPurges))
	for k := range f.failedPurges {
		keys = append(keys, k)
	}
	f.mu.Unlock()
	var errs []error
	for _, k := range keys {
		if err := f.retryFailedPurge(k, 0); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// retryFailedPurge retries key's recorded purge, if any; shardID nonzero
// limits it to that incarnation. A successor of the key started since then
// keeps the shared directory: only the old replica's log (and an explicit
// root's shard-own entries) is removed.
func (f *RaftBackendFactory) retryFailedPurge(key raftShardKey, shardID uint64) error {
	f.mu.Lock()
	f.awaitStartsLocked(func(k raftShardKey, _ *startingShard) bool { return k == key })
	f.awaitPurgeLocked(key)
	fp := f.failedPurges[key]
	if fp == nil || (shardID != 0 && fp.rs.shardID != shardID) {
		f.mu.Unlock()
		return nil
	}
	_, successor := f.shards[key]
	release := f.reservePurgeLocked(key)
	f.mu.Unlock()
	defer release()
	return f.cleanupRecorded(key, fp, !successor || fp.rs.explicitRoot)
}

// cleanupShard removes fp's stopped shard's log and, when removeDir, its
// data directory.
func (f *RaftBackendFactory) cleanupShard(fp *failedPurge, removeDir bool) error {
	rs := fp.rs
	tenantID, db := rs.tenantID, rs.database
	// The replica's log entries, raft state and bootstrap record live in
	// the host's LogDB, not under rs.dataDir: remove them, which also retires
	// the replica ID (a re-added node rejoins under a new one, as Raft
	// requires). A dedicated WAL is unregistered by stopShard and lives under
	// rs.dataDir, so the RemoveAll below takes it.
	// Delete only inside this node's own volume pool or its node group root,
	// or the explicit data_dir the database's record names: a shard
	// directory is resolved locally, so anything else is a path this node
	// does not own, and is refused however the shard came to name it. The
	// check runs before the log is removed, so a refused shard keeps it.
	if err := f.requireShardPurgeable(rs); err != nil {
		return &RaftBackendError{TenantID: tenantID, Database: db, Op: "purge-data-dir", Err: err}
	}
	if !fp.logRemoved {
		if err := f.host.RemoveData(rs.shardID, rs.replicaID); err != nil {
			return &RaftBackendError{TenantID: tenantID, Database: db, Op: "purge-log", Err: err}
		}
		fp.logRemoved = true
	}
	if !removeDir {
		return nil
	}
	// An explicit data_dir is a path the catalog record names, not one this
	// node reserved: remove only the shard's own entries in it.
	purge := func() error { return os.RemoveAll(rs.dataDir) }
	if rs.explicitRoot {
		// Against the shard's own WAL configuration: on the shared host
		// WAL no `wal` entry is the shard's.
		purge = func() error { return purgeExplicitShardDir(rs.dataDir, rs.shardID, rs.dedicatedWAL != nil) }
	}
	if err := purge(); err != nil {
		return &RaftBackendError{TenantID: tenantID, Database: db, Op: "purge-data-dir", Err: err}
	}
	f.logger.Info("dedicated raft database shard data purged",
		slog.String("tenant", tenantID),
		slog.String("database", db),
		slog.String("data_dir", rs.dataDir))
	return nil
}

// IsShardJoining reports whether shardID is still in its join bootstrap
// window on this host's shared quicraft.Host: started locally with
// join=true and not yet given its first snapshot. Satisfies
// server.JoinObserver so TenantShardReconciler can promote a locally hosted
// ReplicaStateObserver replica to ReplicaStateObserverReady once it has
// caught up. Returns false when no adapter is wired (e.g. a test double
// factory).
func (f *RaftBackendFactory) IsShardJoining(shardID uint64) bool {
	if f.adapter == nil {
		return false
	}
	return f.adapter.IsShardJoining(shardID)
}

// CloseAll stops every live dedicated shard. Errors are joined so a single
// failing shard does not prevent the rest from stopping. The shared host is not
// closed.
func (f *RaftBackendFactory) CloseAll() error {
	f.mu.Lock()
	f.awaitStartsLocked(func(raftShardKey, *startingShard) bool { return true })
	shards := f.shards
	f.shards = make(map[raftShardKey]*raftShard)
	f.generation++
	f.mu.Unlock()

	var errs []error
	for _, rs := range shards {
		if err := f.stopShard(rs); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// stopShard cancels the shard's lease sweeper, stops it on the shared host, and
// — for a per-tenant-KEY WAL shard (4d Option C) — unregisters and closes the
// dedicated WAL. Closing releases the WAL's file handles; the actual crypto-shred
// of the tenant DEKs is performed by the tenant barrier purge on tenant delete,
// and the on-disk ciphertext is removed when the tenant DataRoot subtree is
// deleted on database drop.
func (f *RaftBackendFactory) stopShard(rs *raftShard) error {
	if rs.cancel != nil {
		rs.cancel()
	}
	if err := f.host.StopShard(rs.shardID); err != nil {
		return &RaftBackendError{TenantID: rs.tenantID, Database: rs.database, Op: "stop-shard", Err: err}
	}
	rs.vectorMu.Lock()
	if rs.closeVector != nil {
		_ = rs.closeVector()
	}
	rs.vector, rs.vectorBundle, rs.closeVector, rs.vectorStopped = nil, nil, nil, true
	rs.vectorMu.Unlock()
	if rs.dedicatedWAL != nil && f.walMux != nil {
		if detached, ok := f.walMux.Unregister(rs.shardID); ok && detached != nil {
			if err := detached.Close(); err != nil {
				f.logger.Warn("failed to close dedicated tenant WAL on shard stop",
					slog.String("tenant", rs.tenantID), slog.String("database", rs.database),
					slog.Uint64("shard_id", rs.shardID), slog.Any("error", err))
			}
		}
	}
	f.logger.Info("dedicated raft database shard stopped",
		slog.String("tenant", rs.tenantID),
		slog.String("database", rs.database),
		slog.Uint64("shard_id", rs.shardID),
		slog.Bool("dedicated_wal", rs.dedicatedWAL != nil))
	return nil
}

// newRaftShardVector builds a raft database's own vector service: every
// write is an OpVector* proposal into the database's group and every read an
// engine lookup through host, as a local binding's vector service does over
// its binding store. The returned close stops the service.
func newRaftShardVector(host service.Host, shardID uint64, policy tenant.ClusterIsolationPolicyReader) (service.VectorServicer, func() error, error) {
	if policy == nil {
		// A vector service without the policy reader skips the
		// strict-isolation check on namespace create: refuse to build one.
		return nil, nil, errRaftVectorNoIsolationPolicy
	}
	l, err := logger.New(logger.LogConfig{Level: "warn", Format: "json", Output: "stderr"})
	if err != nil {
		return nil, nil, err
	}
	svc, err := service.NewVectorService(nil, logger.NewAdapter(l), service.WithVectorApplyHost(host, shardID),
		service.WithClusterIsolationPolicyReader(policy))
	if err != nil {
		return nil, nil, err
	}
	closeFn := func() error {
		if c, ok := svc.(io.Closer); ok {
			return c.Close()
		}
		return nil
	}
	return svc, closeFn, nil
}

// errRaftVectorNoIsolationPolicy refuses a database group vector service
// built without the cluster isolation policy reader.
var errRaftVectorNoIsolationPolicy = errors.New("raft database vector service: no cluster isolation policy reader wired")

// withVector returns rs's services with its own vector service, building
// that service on the first call. A build that fails leaves the bundle
// without one and is retried on the next call.
func (f *RaftBackendFactory) withVector(rs *raftShard) *DatabaseServices {
	// No host wired (a test double factory, as IsShardJoining treats it):
	// the shard serves its own services. A nil *HostAdapter must never be
	// wrapped in a non-nil service.Host, whose first read would dereference it.
	if f.adapter == nil {
		return rs.services
	}
	rs.vectorMu.Lock()
	defer rs.vectorMu.Unlock()
	if rs.vector == nil && !rs.vectorStopped {
		vec, closeVec, err := newRaftShardVector(f.adapter, rs.shardID, f.isolationPolicy)
		if err != nil {
			f.logger.Warn("dedicated raft database vector service unavailable",
				slog.String("tenant", rs.tenantID), slog.String("database", rs.database),
				slog.Uint64("shard_id", rs.shardID), slog.Any("error", err))
			return rs.services
		}
		rs.vector, rs.closeVector = vec, closeVec
	}
	if rs.vector == nil {
		return rs.services
	}
	if rs.vectorBundle == nil {
		out := *rs.services
		out.Vector = rs.vector
		rs.vectorBundle = &out
	}
	return rs.vectorBundle
}

// shardOwner returns the (tenantID, database) pair owning the locally started
// dedicated shard identified by shardID, or ok=false if this factory does not
// manage it. Caller must hold f.mu.
func (f *RaftBackendFactory) shardOwner(shardID uint64) (raftShardKey, bool) {
	for k, rs := range f.shards {
		if rs.shardID == shardID {
			return k, true
		}
	}
	return raftShardKey{}, false
}

// StopForRestore stops the dedicated shard identified by shardID, releasing
// its lease-sweeper goroutine and (for a 4d Option C shard) unregistering and
// closing its dedicated per-tenant-KEY WAL — exactly what a graceful Close
// does — then evicts it from the factory's cache so a subsequent Attach/
// Services call rebuilds it fresh rather than returning the now-stopped
// cached service set. The (tenantID, database) owning shardID is stashed so
// RestartAfterRestore can restart it with the same identity.
//
// It satisfies service.ShardRestarter for server.RaftBackendFactory's
// dedicated per-database Raft shards. Returns ShardNotManagedError when
// shardID is not one this factory manages (e.g. the system shard, or a shard
// on a different node).
func (f *RaftBackendFactory) StopForRestore(shardID uint64) error {
	f.mu.Lock()
	f.awaitStartsLocked(func(_ raftShardKey, start *startingShard) bool { return start.shardID == shardID })
	key, ok := f.shardOwner(shardID)
	if !ok {
		f.mu.Unlock()
		return &ShardNotManagedError{ShardID: shardID}
	}
	rs := f.shards[key]
	f.forgetLocked(key)
	f.mu.Unlock()

	if err := f.stopShard(rs); err != nil {
		// Restore the cache entry: the shard was never actually stopped, so
		// the factory's view of "what is running" must not diverge from
		// reality.
		f.mu.Lock()
		f.shards[key] = rs
		f.mu.Unlock()
		return err
	}

	f.mu.Lock()
	f.pendingRestore[shardID] = key
	f.mu.Unlock()
	return nil
}

// RestartAfterRestore restarts the shard identified by shardID that a prior
// StopForRestore call stopped, using its original (tenantID, database)
// identity — Attach re-derives the exact start configuration (voting
// membership, state-machine factory, on-disk paths) the same way a boot-time
// re-attach does. It is also the rollback path for a failed snapshot import:
// the caller invokes it whether or not the import between StopForRestore and
// this call succeeded, so a failed online restore never leaves the shard
// down.
//
// It satisfies service.ShardRestarter. Returns ShardNotManagedError when
// shardID has no pending StopForRestore call (e.g. RestartAfterRestore
// called twice, or called for a shard this factory never stopped).
func (f *RaftBackendFactory) RestartAfterRestore(ctx context.Context, shardID uint64) error {
	f.mu.Lock()
	key, ok := f.pendingRestore[shardID]
	if !ok {
		f.mu.Unlock()
		return &ShardNotManagedError{ShardID: shardID}
	}
	delete(f.pendingRestore, shardID)
	f.mu.Unlock()

	return f.Attach(ctx, key.tenantID, key.database)
}

// managerRaftInfoSource adapts a database.Manager to the raftDatabaseInfoSource
// interface, resolving the persisted shard ID and DataDir for a (tenant, db)
// pair and enforcing per-tenant ownership. It reads only the databases open on
// this node (Manager.Local): the factory sits beneath the database catalog,
// which resolves an isolated tenant's home store through this factory, so a
// catalog lookup from here would recurse.
type managerRaftInfoSource struct {
	manager *database.Manager
}

// databaseInfo resolves the shard ID and DataDir for a dedicated-raft database
// owned by the tenant. It returns ok=false when the database is not open on
// this node, is dropping (unless ignoreFence), or is not raft-backed.
func (s *managerRaftInfoSource) databaseInfo(tenantID, db string, ignoreFence bool) (uint64, string, bool) {
	if s.manager == nil {
		return 0, "", false
	}
	dbase, ok := s.manager.Local(db, tenantID)
	if !ok || (!ignoreFence && dbase.Dropping()) {
		return 0, "", false
	}
	info := dbase.Info()
	if info.Backend != database.BackendRaft {
		return 0, "", false
	}
	if info.ShardID == 0 || info.DataDir == "" {
		return 0, "", false
	}
	return info.ShardID, info.DataDir, true
}

// placementInfo always returns false for the meta-derived source: it does not
// carry a replicated placement table.
func (s *managerRaftInfoSource) placementInfo(_ string, _ string) (*placement.Placement, bool, error) {
	return nil, false, nil
}

// dedicatedWAL reports the persisted per-tenant-KEY WAL opt-in for the database.
func (s *managerRaftInfoSource) dedicatedWAL(tenantID, db string) (bool, error) {
	if s.manager == nil {
		return false, nil
	}
	dbase, ok := s.manager.Local(db, tenantID)
	if !ok || dbase.Dropping() {
		return false, nil
	}
	return dbase.Info().DedicatedWAL, nil
}

func (s *managerRaftInfoSource) stateStorage(tenantID, db string) (database.BackendType, error) {
	if s.manager == nil {
		return "", nil
	}
	dbase, ok := s.manager.Local(db, tenantID)
	if !ok {
		return "", nil
	}
	info := dbase.Info()
	if info.Raft != nil {
		return info.Raft.StateStorage, nil
	}
	return "", nil
}

func (s *managerRaftInfoSource) recordedIncarnation(ctx context.Context, tenantID, db string) (string, bool, error) {
	if s.manager == nil {
		return "", false, ErrRaftBackendUnavailable
	}
	return s.manager.RecordedIncarnation(ctx, tenantID, db)
}

func (s *managerRaftInfoSource) recordedDataDir(ctx context.Context, tenantID, db string) (string, bool, error) {
	if s.manager == nil {
		return "", false, ErrRaftBackendUnavailable
	}
	return s.manager.RecordedDataDir(ctx, tenantID, db)
}

// compile-time check that managerRaftInfoSource satisfies the interface.
var _ raftDatabaseInfoSource = (*managerRaftInfoSource)(nil)

// placementRaftInfoSource resolves a dedicated-raft database's shard from the
// replicated placement table, falling back to a catalog-derived source when
// no placement entry exists. It makes the placement table the source of truth
// for (tenant, db) -> (shardID, dataRoot) while preserving Phase-4b single-node
// behavior: a single-replica placement whose only replica is the local node
// resolves to exactly the same shard ID and DataRoot the manager would return.
type placementRaftInfoSource struct {
	store             *placement.Store
	localNodeID       string
	fallback          raftDatabaseInfoSource
	timeout           time.Duration
	localRootResolver LocalRootResolver
	// isolation reports a tenant's isolation mode, which decides whether an
	// explicit data_dir must lie under the tenant root. Nil checks every
	// explicit data_dir against the root.
	isolation TenantIsolationLookup
	// logger records the refusals databaseInfo cannot return. Nil is
	// slog.Default().
	logger *slog.Logger
}

// databaseInfo returns the local replica's shard ID and DataRoot for the
// (tenant, db) database. When a placement entry exists and assigns a replica to
// the local node, that entry wins; when no placement entry exists it falls back
// to the meta-derived source. A placement entry that does NOT assign a replica
// to the local node resolves nothing: the node is not a replica.
//
// Placement records no path for any replica, so each node resolves its own:
// databaseInfo calls the localRootResolver to compute this node's
// {pool_root}/{tenantID} and returns {pool_root}/{tenantID}/databases/{db}.
// A record that carries a path is refused (*placement.ReplicaDataRootError).
//
// Its signature cannot carry an error, so every refusal it drops is logged:
// at DEBUG when this node is simply not a replica -- the common case on every
// node the placement does not name -- and at ERROR otherwise.
func (s *placementRaftInfoSource) databaseInfo(tenantID, db string, ignoreFence bool) (uint64, string, bool) {
	shardID, dataDir, _, ok, err := s.databaseAndPlacementInfo(tenantID, db)
	if err != nil {
		logger := s.logger
		if logger == nil {
			logger = slog.Default()
		}
		level := slog.LevelError
		var nar *placement.NotAReplicaError
		if errors.As(err, &nar) {
			level = slog.LevelDebug
		}
		logger.Log(context.Background(), level, "placement: database not resolved on this node",
			slog.String("tenant", tenantID),
			slog.String("database", db),
			slog.Any("error", err))
		return 0, "", false
	}
	if ok {
		return shardID, dataDir, true
	}
	return s.fallback.databaseInfo(tenantID, db, ignoreFence)
}

// databaseAndPlacementInfo performs a single placement-table lookup and returns
// the shard ID, resolved DataDir, the full Placement, and ok=true when the
// local node hosts a replica for (tenantID, db). A placement entry that names
// only other nodes is *placement.NotAReplicaError, never ok=false: ok=false
// means "no placement", which callers resolve through the local catalog. This
// avoids two separate store.Get calls in Services (M2 optimization).
func (s *placementRaftInfoSource) databaseAndPlacementInfo(tenantID, db string) (shardID uint64, dataDir string, p *placement.Placement, ok bool, err error) {
	shardID, dataDir, p, _, ok, err = s.databaseAndPlacementLocation(tenantID, db)
	return shardID, dataDir, p, ok, err
}

// databaseAndPlacementLocation is databaseAndPlacementInfo, also reporting
// whether dataDir is the explicit data_dir the database's catalog record
// names rather than the default under this node's tenant root. A purge
// removes an explicit directory by its own rule (requireExplicitPurgeable).
func (s *placementRaftInfoSource) databaseAndPlacementLocation(tenantID, db string) (shardID uint64, dataDir string, p *placement.Placement, explicitRoot, ok bool, err error) {
	shardID, dataDir, p, ok, err = s.placementLocation(tenantID, db, &explicitRoot)
	return shardID, dataDir, p, explicitRoot, ok, err
}

// placementLocation resolves the database's shard and this node's directory
// for it from its placement entry, setting *explicitRoot when the directory
// is the catalog record's explicit data_dir.
func (s *placementRaftInfoSource) placementLocation(tenantID, db string, explicitRoot *bool) (shardID uint64, dataDir string, p *placement.Placement, ok bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	p, err = s.store.Get(ctx, tenantID, db)
	if err != nil {
		if errors.Is(err, placement.ErrPlacementNotFound) {
			return 0, "", nil, false, nil
		}
		return 0, "", nil, false, err
	}
	if p == nil || p.ShardID == 0 {
		return 0, "", nil, false, nil
	}
	if refusal, refused := p.RefusalForNode(s.localNodeID); refused {
		// The placement names other nodes. Never fall back to the local
		// catalog here: that started a single-node shard on a node that is not
		// a replica, which acknowledged writes the real replicas never saw.
		return 0, "", nil, false, refusal
	}
	r, _ := p.ReplicaForNode(s.localNodeID)
	// A placement record names no path: one would name the disk of the node
	// that wrote it. Refuse a record that carries one rather than open it.
	if r.DataRoot != "" {
		return 0, "", nil, false, &placement.ReplicaDataRootError{
			TenantID: tenantID, Database: db, NodeID: r.NodeID, DataRoot: r.DataRoot,
		}
	}
	// Resolve this node's own directory for the tenant.
	if s.localRootResolver == nil {
		return 0, "", nil, false, nil
	}
	resolveCtx, resolveCancel := context.WithTimeout(context.Background(), s.timeout)
	defer resolveCancel()
	tenantRoot, rerr := s.localRootResolver(resolveCtx, tenantID)
	if rerr != nil {
		return 0, "", nil, false, rerr
	}
	// A database created with an explicit data_dir runs its group there:
	// the catalog record names it (the placement names no path), and the
	// data_dir root claims and the drop guard protect that directory. It
	// must lie strictly under this node's tenant root. A catalog that
	// cannot be read fails the lookup rather than start at the default.
	explicit, hasExplicit, derr := s.recordedDataDir(resolveCtx, tenantID, db)
	if derr != nil {
		return 0, "", nil, false, derr
	}
	if hasExplicit {
		// Only a volume or raft tenant has a data root of its own that an
		// explicit data_dir must lie under (docs/databases/architecture.md);
		// a prefix or barrier tenant's data_dir is honored as created, the
		// rule database.ResolveBinding applies at create.
		ownsRoot, oerr := s.tenantOwnsRoot(resolveCtx, tenantID)
		if oerr != nil {
			return 0, "", nil, false, oerr
		}
		if ownsRoot {
			if err := database.CheckDataDirUnderTenantRoot(db, explicit, tenantRoot); err != nil {
				return 0, "", nil, false, err
			}
		}
		*explicitRoot = true
		return p.ShardID, filepath.Clean(explicit), p, true, nil
	}
	return p.ShardID, filepath.Join(tenantRoot, "databases", db), p, true, nil
}

// tenantOwnsRoot reports whether the tenant has a data root of its own
// (volume, raft isolation) that an explicit data_dir must lie under. A
// prefix or barrier tenant's group root is a node directory, not the
// tenant's. Without an isolation lookup every tenant is treated as owning
// its root, so an explicit data_dir is always checked.
func (s *placementRaftInfoSource) tenantOwnsRoot(ctx context.Context, tenantID string) (bool, error) {
	if s.isolation == nil {
		return true, nil
	}
	iso, err := s.isolation(ctx, tenantID)
	if err != nil {
		return false, err
	}
	switch iso {
	case tenant.IsolationPrefix, tenant.IsolationBarrier:
		return false, nil
	default:
		return true, nil
	}
}

// placementInfo returns the full Placement for (tenantID, db) when an entry
// exists and assigns a replica to the local node. It delegates to
// databaseAndPlacementInfo so callers do not pay an additional store.Get.
func (s *placementRaftInfoSource) placementInfo(tenantID, db string) (*placement.Placement, bool, error) {
	_, _, p, ok, err := s.databaseAndPlacementInfo(tenantID, db)
	return p, ok, err
}

// dedicatedWAL reads the per-tenant-KEY WAL opt-in from the replicated placement
// entry (authoritative cluster-wide) and falls back to the meta-derived source
// for databases without a placement entry.
func (s *placementRaftInfoSource) dedicatedWAL(tenantID, db string) (bool, error) {
	_, _, p, ok, err := s.databaseAndPlacementInfo(tenantID, db)
	if err != nil {
		return false, err
	}
	if ok && p != nil {
		return p.DedicatedWAL, nil
	}
	return s.fallback.dedicatedWAL(tenantID, db)
}

// stateStorage reads the store the placement recorded for the group, as
// dedicatedWAL does: a replica placed on a node that never opened the
// database has no local catalog record to read it from.
func (s *placementRaftInfoSource) stateStorage(tenantID, db string) (database.BackendType, error) {
	_, _, p, ok, err := s.databaseAndPlacementInfo(tenantID, db)
	if err != nil {
		return "", err
	}
	if ok && p != nil {
		return database.BackendType(p.StateStorage), nil
	}
	return s.fallback.stateStorage(tenantID, db)
}

// recordedIncarnation reads the catalog through the fallback: a placement
// entry names a shard, never the incarnation it belongs to.
func (s *placementRaftInfoSource) recordedIncarnation(ctx context.Context, tenantID, db string) (string, bool, error) {
	return s.fallback.recordedIncarnation(ctx, tenantID, db)
}

func (s *placementRaftInfoSource) recordedDataDir(ctx context.Context, tenantID, db string) (string, bool, error) {
	return s.fallback.recordedDataDir(ctx, tenantID, db)
}

// compile-time check that placementRaftInfoSource satisfies the interface.
var _ raftDatabaseInfoSource = (*placementRaftInfoSource)(nil)
