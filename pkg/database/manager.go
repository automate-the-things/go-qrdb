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

package database

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

const (
	databasesDir = "databases"
	dataSubDir   = "data"

	// legacyMetaFile is the node-local database record a version before the
	// catalog wrote in each database's directory. Nothing reads it; OpenAll
	// refuses a node that still holds one (UnmigratedDatabasesError).
	legacyMetaFile = "meta.json"

	// tenantDatabasesDir holds every non-system tenant's database
	// directories (see dbDir). Its "." is outside a database name's
	// alphabet, so no system database's directory can be it.
	tenantDatabasesDir = "tenants.d"

	// barrierMetaSubDir is the per-database subdirectory (under dbDir) that
	// stores a database barrier's own bootstrap
	// key-wrapping metadata (its wrapped root key and epoch bookkeeping).
	// It is always kept separate from dataSubDir -- the application data
	// plane a barrier encrypts -- so the barrier's own bootstrap material
	// never mixes into the application keyspace a List/Range enumerates,
	// and so it remains reachable (to unseal) independent of whatever
	// dedicated DataDir the caller chose for application data.
	barrierMetaSubDir = "barrier"
)

// reservedDataSubdirs lists node-internal subdirectory names, relative to
// the manager's own data root, that a per-database DataDir must never equal
// or overlap. These are conventional locations for system-level state
// (barrier key material, Raft WAL/snapshot artifacts, node metadata) that
// are never a legitimate per-database storage target. This list is a
// defense-in-depth complement to -- not a substitute for -- the exhaustive
// per-database collision check in validateDataDir, which is what actually
// prevents one database's DataDir from being pointed at another's.
var reservedDataSubdirs = []string{"seal", "wal", "snapshot", "snapshots", "system", "raft", "meta", droppedDir, releasingDir,
	// The node's own control-plane stores, one per storage engine.
	"pebble", "file", "vector", "objstore",
	// The default local object store's commit-journal sibling.
	"objstore.journal",
	// The objstore backend's local Pebble state and its object cache.
	"objstore-lsm", "objstore-lsm-cache"}

// ReservedRootsReporter is implemented by a BackendFactory that knows node
// stores at the paths storage opens them (the write-ahead log directory, a
// local object store, its physical root and its commit-journal sibling). The
// Manager refuses a database data directory overlapping any of them, and never
// removes one. An error means a store's location cannot be resolved; the
// Manager then refuses the data directory (fail closed).
type ReservedRootsReporter interface {
	ReservedRoots() ([]string, error)
}

// TenantHomeRoot is one known tenant's home directory on this node: the
// directory holding its home store, its barrier metadata and its databases'
// default stores.
type TenantHomeRoot struct {
	TenantID string
	Root     string
}

// TenantHomeRootsReporter is implemented by a BackendFactory that knows the
// home directory of every tenant on this node -- the default
// <dataDir>/tenants/<id> and a volume-pool tenant's data root -- whether or
// not the tenant is sealed and whether or not it has databases. No
// database's data directory may equal or contain any tenant's home, nor lie
// inside another tenant's home: a drop removes the directory it owns, and
// that would take the tenant's IAM and barrier store with it. An error
// means a home cannot be located, and the data directory is refused.
type TenantHomeRootsReporter interface {
	TenantHomeRoots() ([]TenantHomeRoot, error)
}

// Manager manages the lifecycle of all databases. It creates isolated
// storage directories for each database and provides CRUD operations.
//
// Storage directory layout:
//
//	{dataDir}/
//	  databases/
//	    {name}/                    # a system-tenant database
//	      data/                    # actual storage files
//	    tenants.d/{sha256(tenant)}/{name}/
//
// A database's DatabaseMeta is its record in the replicated Catalog, not a
// file under its directory.
type Manager struct {
	// raftReplicas names the replica nodes of a backend: raft database's
	// own Raft group for the binding block; unset, no nodes are reported
	// (see SetRaftReplicaNodes).
	raftReplicas atomic.Pointer[RaftReplicaNodes]

	logger    *slog.Logger
	dataDir   string
	databases sync.Map // dbKey -> *Database
	factory   BackendFactory
	// objstore opens and reclaims the stores of databases with backend
	// "objstore" (WithObjstoreOpener); nil refuses them.
	objstore   ObjstoreOpener
	barrierMgr *DatabaseBarrierManager
	claimer    atomic.Pointer[claimerRef]
	catalogRef atomic.Pointer[catalogRef]
	reclaimer  KeyspaceReclaimer
	// dropFenced runs inside a drop once no write can land in the
	// database and before its data is reclaimed (see SetDropFencedHook).
	dropFenced atomic.Pointer[DropFencedHook]
	// logReclaimer deletes a dropped database's verifiable logs inside the
	// fenced teardown (see SetLogReclaimer); nil reclaims none.
	logReclaimer atomic.Pointer[logReclaimerRef]
	localNode    atomic.Pointer[string] // see SetLocalNode
	// etcdObserver follows every database's applied etcd setting on this
	// node (see SetEtcdObserver); nil observes nothing.
	etcdObserver atomic.Pointer[etcdObserverRef]
	// catalogTenants names the tenants whose catalog records live in a home
	// of their own, for FollowCatalog (see SetCatalogTenants).
	catalogTenants atomic.Pointer[func() []string]
	// followTimeout bounds the catalog read and each tenant's follow in one
	// FollowCatalog pass, every one on its own clock; zero is catalogTimeout.
	followTimeout time.Duration
	// defaults are the node's database_defaults, filled into a new
	// database's record at create (WithDefaults).
	defaults Defaults
	// sealedNode is set by WithSealedNode: create refuses a database whose
	// store lies outside the seal barrier (objstore).
	sealedNode bool

	// dropping holds the name of every database with a Drop in flight, so
	// two concurrent drops of one database cannot both report success. Drop
	// no longer removes the catalog entry first (see Drop), and that entry
	// was what used to decide the race: DropForTenant releases quota on a
	// successful drop, so two successes would release it twice.
	dropping sync.Map // dbKey -> struct{}

	// inFlight holds the name of every database whose node-local resources
	// are being created, opened, released or torn down by a drop: one of
	// them at a time per name (see tryClaim). See CreateWithCredentials for
	// why two creates or opens must not interleave, and drop for why its
	// teardown must not interleave with either. The channel is closed when
	// the claim is released, for a drop waiting to take it (awaitClaim).
	inFlight sync.Map // dbKey -> chan struct{}

	// createRoots holds the data roots of every create in flight, from
	// before its root checks until it commits or rolls back
	// (reserveCreateRoots). The root checks see only committed databases;
	// without it a create of /x and one of /x/child could both pass them,
	// and the rollback of the one that then failed its post-open check
	// would remove the other's committed store. Guarded by createRootsMu.
	createRootsMu sync.Mutex
	createRoots   map[*createRootReservation]struct{}

	// createFence is read-held by every create from its start to its
	// return; FenceCreates write-locks it to wait out the creates in
	// flight and set createsFenced, which refuses every later create until
	// the fence is released. An encryption migration enumerates the
	// database stores under the fence, so no store is created after the
	// listing and left unmigrated. createsFenced is guarded by createFence.
	createFence   sync.RWMutex
	createsFenced bool
}

// FenceCreates refuses every database create that starts after it returns
// (*CreatesFencedError) until release is called, and returns only once
// every create already in flight has finished, committed or rolled back.
// release is idempotent. A nil manager fences nothing.
func (m *Manager) FenceCreates() (release func()) {
	if m == nil {
		return func() {}
	}
	m.createFence.Lock()
	m.createsFenced = true
	m.createFence.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.createFence.Lock()
			m.createsFenced = false
			m.createFence.Unlock()
		})
	}
}

// createRootReservation is the set of canonical data roots one in-flight
// create holds (see Manager.createRoots).
type createRootReservation struct {
	key   dbKey
	roots []string
}

// dbKey identifies a database on this node: its owning tenant, normalized,
// and its name. It is the pair the catalog keys its records by (CatalogKey),
// so two tenants may each hold a database of one name, on one node or many.
type dbKey struct {
	tenant string
	name   string
}

// keyFor returns the key of tenantID's database name.
func keyFor(tenantID, name string) dbKey {
	return dbKey{tenant: tenantid.Normalize(tenantID), name: name}
}

// asDatabase returns the *Database a databases-map value holds. The map only
// ever stores *Database, so any other type is a broken registry and an error.
func asDatabase(value any) (*Database, error) {
	db, ok := value.(*Database)
	if !ok {
		return nil, fmt.Errorf("database: registry holds %T, not *Database", value)
	}
	return db, nil
}

// mustDatabase is asDatabase for the callers that cannot return an error
// (map iteration callbacks and registrations): a value of another type
// breaks the registry's invariant, so it panics.
func mustDatabase(value any) *Database {
	db, err := asDatabase(value)
	if err != nil {
		panic(err)
	}
	return db
}

// catalogTimeout bounds a catalog read or write made by a method whose
// signature carries no context.
const catalogTimeout = 30 * time.Second

// NewManager creates a new Manager rooted at the given data directory.
// Pass a nil logger to use slog.Default(). Pass a nil factory to use
// the default EmbeddedBackendFactory.
func NewManager(logger *slog.Logger, dataDir string, opts ...ManagerOption) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	m := &Manager{
		logger:  logger,
		dataDir: dataDir,
	}
	for _, opt := range opts {
		opt(m)
	}
	if m.factory == nil {
		m.factory = newEmbeddedBackendFactoryWith(m.objstore)
	} else if f, ok := m.factory.(*EmbeddedBackendFactory); ok && f.objstore == nil && m.objstore != nil {
		// A database with no Objstore block opens through the same node
		// opener the manager destroys it with. The caller's factory is
		// left as it was: this manager uses a copy carrying the opener.
		withOpener := *f
		withOpener.objstore = m.objstore
		m.factory = &withOpener
	}
	return m
}

// ManagerOption configures optional Manager behavior.
type ManagerOption func(*Manager)

// WithSealedNode marks the node as running under the seal barrier. Such a
// node's manager refuses to create or open a database whose store lies
// outside the barrier -- an objstore database with its own Objstore block,
// whose provider's objects the barrier never reaches -- with
// *SealedNodeBackendError, so no runtime-created database adds an
// unencrypted-at-rest gap. An objstore database with no block is served
// from the node's provider through the ObjstoreOpener, which seals its
// objects and local files under the node barrier.
func WithSealedNode(sealed bool) ManagerOption {
	return func(m *Manager) {
		m.sealedNode = sealed
	}
}

// outsideSealBarrier reports whether cfg's store lies outside the node's
// seal barrier: an objstore database with its own Objstore block.
func outsideSealBarrier(cfg DatabaseConfig) bool {
	return cfg.Backend == BackendObjstore && cfg.Objstore != nil
}

// WithBackendFactory sets a custom BackendFactory for the Manager.
func WithBackendFactory(f BackendFactory) ManagerOption {
	return func(m *Manager) {
		m.factory = f
	}
}

// SetBackendFactory installs the factory every later open uses, for a
// node that can build its factory only after the Manager exists (the
// standalone start builds the binding factory once the node encryptor is
// up). It is refused with a *BackendFactoryInUseError while the Manager
// holds any open database: a database already opened through the old
// factory would otherwise be closed and reopened through different stores.
// A nil f keeps the current factory and returns nil. On success the
// replaced factory is closed and its Close error returned. It must be
// called before the Manager is shared with concurrent callers.
func (m *Manager) SetBackendFactory(f BackendFactory) error {
	if f == nil {
		return nil
	}
	open := 0
	m.databases.Range(func(_, _ any) bool {
		open++
		return true
	})
	if open > 0 {
		return &BackendFactoryInUseError{Open: open}
	}
	old := m.factory
	m.factory = f
	if old == nil {
		return nil
	}
	return old.Close()
}

// WithBarrierManager sets the DatabaseBarrierManager for barrier operations.
func WithBarrierManager(bm *DatabaseBarrierManager) ManagerOption {
	return func(m *Manager) {
		m.barrierMgr = bm
	}
}

// BarrierManager returns the barrier manager, or nil if not configured.
func (m *Manager) BarrierManager() *DatabaseBarrierManager {
	return m.barrierMgr
}

// barrierModeSupported reports whether a database barrier can be configured in
// mode: a built-in mode, or a strategy the barrier manager's registry holds.
// Without a barrier manager only the built-in modes are supported.
func (m *Manager) barrierModeSupported(mode string) bool {
	if m.barrierMgr != nil {
		return m.barrierMgr.SupportsMode(mode)
	}
	return mode == "" || mode == BarrierModePassphrase || mode == BarrierModeShamir
}

// SetBarrierManager sets or replaces the DatabaseBarrierManager used for
// barrier operations, and re-registers the barrier for every already-open
// database whose configuration has barrier encryption enabled on a
// dedicated store.
//
// This handles two ordering problems that WithBarrierManager (a construction
// -time-only option) cannot: (1) daemon boot rehydrates database metadata via
// OpenAll before the seal subsystem's BarrierRegistry exists, since the
// Manager is constructed before the barrier is unsealed; SetBarrierManager
// lets the caller wire the manager in once the registry becomes available,
// and this re-registration catches every database OpenAll already loaded.
// (2) an in-process cluster migration rebuilds the registry against a new
// root key; calling SetBarrierManager again re-registers every barrier
// -enabled database against the new registry.
//
// Registration failures for individual databases are logged and do not abort
// the call. A shared-store database is silently skipped: it was already
// rejected by EnsureBarrier/UpdateBarrier at the time its Barrier.Enabled
// flag was set, so its presence here would indicate on-disk metadata that
// predates that guard.
func (m *Manager) SetBarrierManager(bm *DatabaseBarrierManager) {
	m.barrierMgr = bm
	if bm == nil {
		return
	}
	m.databases.Range(func(key, value any) bool {
		k, _ := key.(dbKey)
		name := k.name
		db := mustDatabase(value)
		cfg := db.Config()
		if cfg.Barrier == nil || !cfg.Barrier.Enabled || !cfg.HasDedicatedStore() {
			return true
		}
		barrierMetaBackend, err := m.openBarrierMetaBackend(m.dbDir(k.tenant, name), name)
		if err != nil {
			m.logger.Warn("failed to open barrier metadata backend",
				slog.String("database", name),
				slog.Any("error", err))
			return true
		}
		storageAdapter := NewBackendStorageAdapter(barrierMetaBackend)
		if err := bm.RegisterBarrier(name, cfg.TenantID, cfg.Barrier, storageAdapter); err != nil {
			_ = barrierMetaBackend.Close()
			m.logger.Warn("failed to register database barrier",
				slog.String("database", name),
				slog.Any("error", err))
			return true
		}
		encryptor := bm.GetBarrier(name, cfg.TenantID)
		if encryptor == nil {
			_ = barrierMetaBackend.Close()
			m.logger.Warn("barrier registered but encryptor unavailable",
				slog.String("database", name))
			return true
		}
		// Always (re)wrap the immutable raw backend, never the possibly
		// already-wrapped Backend(): this makes repeated SetBarrierManager
		// calls (e.g. a cluster migration rebuilding the registry against a
		// new root key) idempotent instead of nesting BarrierBackend
		// wrappers.
		db.setActiveBackend(layerDatabaseBarrier(db.rawDataBackend(), encryptor))
		db.setBarrierMetaBackend(barrierMetaBackend)
		db.SetBarrierEnabled(true)
		db.SetStatus(StatusSealed)
		return true
	})
}

// Create creates a new database with the given configuration. The database
// is opened immediately after creation.
func (m *Manager) Create(cfg DatabaseConfig) (*Database, error) {
	return m.CreateWithCredentials(context.Background(), cfg, seal.Credentials{})
}

// CreateWithCredentials creates a new database with the given configuration
// and barrier credentials. When barrier encryption is enabled, the credentials
// are used to initialize the barrier and the database is immediately usable.
func (m *Manager) CreateWithCredentials(ctx context.Context, cfg DatabaseConfig, creds seal.Credentials) (*Database, error) {
	return m.create(ctx, cfg, creds, false)
}

// Provision returns the database cfg names, creating it when this node holds
// no record of it. It is how a node provisions the databases its
// configuration lists at boot -- every node of a cluster lists the same ones.
//
// A database created here gets the SHARED (empty) incarnation, not a fresh
// one: the database catalog is node-local, so every node provisions the same
// name independently, and the only incarnation they can all agree on without
// a replicated catalog is the empty one. The marker is cleared from the
// dropped tombstone to absent, which is live for the empty incarnation; a
// marker holding a live incarnation -- the name created through the API on
// some node -- refuses the provisioning with *AlreadyExistsError.
//
// A provisioned database records no owner node (ownerFor): every node
// holds it from its own configuration and serves it. In raft mode
// (SetLocalNode) a provisioned object-storage database is held by the node
// whose provisioning recorded it; on every other node Provision answers
// *placement.NotAReplicaError naming that owner, and opens nothing.
//
// An object-storage database is the exception: it is one lifetime's. It gets
// a fresh incarnation like a created one, recorded in this node's catalog,
// so a restart's Provision reaches Open and keeps the same namespace owner,
// and a successor of the same tenant and name never shares a dropped one's
// owner (releaseDatabaseNamespace). Another node that provisions the same
// namespace is refused with the namespace owner error.
func (m *Manager) Provision(ctx context.Context, cfg DatabaseConfig) (*Database, error) {
	// A provisioned database is created on every node independently, so a
	// raft one would need a shard ID every node agrees on without a claim,
	// and nodes issuing on their own do not agree. No shipped path provisions
	// one; refuse it.
	if cfg.Raft != nil {
		return nil, &ProvisionRaftError{Name: cfg.Name}
	}
	if db, ok := m.databases.Load(keyFor(cfg.TenantID, cfg.Name)); ok {
		return asDatabase(db)
	}
	// Another node, or an earlier run of this one, may have recorded it.
	db, err := m.Open(ctx, cfg.TenantID, cfg.Name)
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		return db, err
	}
	db, err = m.create(ctx, cfg, seal.Credentials{}, true)
	var exists *AlreadyExistsError
	if errors.As(err, &exists) {
		// Another node recorded it between the read above and this create.
		if db, openErr := m.Open(ctx, cfg.TenantID, cfg.Name); !errors.As(openErr, &notFound) {
			return db, openErr
		}
	}
	return db, err
}

// RefuseEtcdWithoutRaft refuses a database config that enables the etcd
// wire protocol on a backend other than raft: the etcd revision counter
// needs a replicated log. Manager.create applies it once the node's
// defaults have filled the backend; qrdbd applies it to every configured
// database before it provisions any of them, so a refused entry leaves
// none written.
func RefuseEtcdWithoutRaft(cfg DatabaseConfig) error {
	if cfg.Protocol.Etcd != nil && cfg.Protocol.Etcd.Enabled && cfg.Backend != BackendRaft {
		return &EtcdRequiresRaftBackendError{Name: cfg.Name, Backend: cfg.Backend}
	}
	return nil
}

// create is CreateWithCredentials and Provision. shared selects the empty,
// node-shared incarnation (see Provision), except for an object-storage
// database, which always gets its own.
func (m *Manager) create(ctx context.Context, cfg DatabaseConfig, creds seal.Credentials, shared bool) (*Database, error) {
	// Held to the end of the create, so FenceCreates waits for it.
	m.createFence.RLock()
	defer m.createFence.RUnlock()
	if m.createsFenced {
		return nil, &CreatesFencedError{Name: cfg.Name, TenantID: cfg.TenantID}
	}
	// The node's defaults are filled in once, here, and recorded with the
	// rest of the config; opening the database never consults them again.
	// Boot provisioning (shared) never synthesizes a raft block: see fillFor.
	m.defaults.fillFor(&cfg, !shared)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// A Shamir barrier needs the node's share-holder custody. Without it no
	// retry can succeed, so it is refused here, after the M-of-N Validate
	// checked and before a directory, a shard ID or the catalog is touched.
	if m.barrierMgr != nil && cfg.Barrier != nil && cfg.Barrier.Enabled && isShamir(cfg.Barrier) {
		if _, err := m.barrierMgr.holderCustody(cfg.Name); err != nil {
			return nil, err
		}
	}
	// The etcd revision counter needs a replicated log: enabling etcd on a
	// non-raft database is refused here exactly as UpdateEtcd refuses it,
	// before the catalog or a directory is written.
	if err := RefuseEtcdWithoutRaft(cfg); err != nil {
		return nil, err
	}
	// Whatever the backend, an Objstore block is recorded in the catalog,
	// so its settings pass the factory's validator (an inline credential is
	// refused) before any catalog write.
	if err := validateObjectStorage(m.factory, cfg); err != nil {
		return nil, err
	}
	cat, err := m.catalog("create database")
	if err != nil {
		return nil, err
	}
	// An explicit data directory that already exists is adopted, not owned:
	// the store opens in a directory of its own the create makes inside it,
	// and that directory is what the catalog records and Drop removes
	// (resolveAdoptedRoot, removeStoreRoot). It is resolved before every
	// root check, so two databases adopting one directory are checked by
	// their own store directories inside it, never by the shared parent.
	// The adopted directory, and every entry put in it before or after,
	// stays.
	adopted := ""
	if cfg.DataDir != "" && !cfg.DataDirDefault {
		storeRoot, parent, err := resolveAdoptedRoot(cfg.Name, cfg.DataDir)
		if err != nil {
			return nil, &OpenError{Name: cfg.Name, Err: err}
		}
		cfg.DataDir, adopted = storeRoot, parent
	}
	// Held before any root check and through the rollback: a create whose
	// root overlaps an in-flight create of another name cannot pass its
	// checks before that create commits, nor lose its directories to that
	// create's rollback.
	release, err := m.reserveCreateRoots(cfg)
	if err != nil {
		return nil, err
	}
	defer release()
	if ownsObjectStorage(cfg) {
		// A namespace a dropped database still holds may be the one this
		// create names: give back every one whose release is due first.
		m.retryNamespaceReleases(ctx)
	}
	// An adopted directory is checked first, as a root is: a store root made
	// inside it is refused wherever the directory itself would be (the
	// manager's root, a tenant's home, another database's root), only
	// another database adopting the same directory is its sibling.
	if adopted != "" {
		if err := m.validateRoot(cfg.TenantID, cfg.Name, adopted, adopted); err != nil {
			return nil, err
		}
		if err := m.recordRootConflictBeside(ctx, keyFor(cfg.TenantID, cfg.Name), cfg.Name, adopted, adopted); err != nil {
			return nil, err
		}
	}
	if err := m.validateDataDir(cfg.TenantID, cfg.Name, cfg.DataDir); err != nil {
		return nil, err
	}
	if err := m.validateObjstoreRoots(cfg.TenantID, cfg.Name, cfg.Objstore); err != nil {
		return nil, err
	}
	// validateDataDir sees only the databases open here; the catalog holds
	// every tenant's, the unopened ones included.
	if err := m.recordRootConflict(ctx, keyFor(cfg.TenantID, cfg.Name), cfg.Name, cfg.DataDir); err != nil {
		return nil, err
	}
	// The root the factory resolves for this database, a raft group's included.
	if resolver, ok := m.factory.(RecordRootResolver); ok {
		root, rerr := resolver.RecordRoot(cfg)
		if rerr != nil {
			return nil, rerr
		}
		if root != cfg.DataDir {
			if err := m.recordRootConflict(ctx, keyFor(cfg.TenantID, cfg.Name), cfg.Name, root); err != nil {
				return nil, err
			}
		}
	}
	if cfg.Barrier != nil && cfg.Barrier.Enabled {
		if err := barrierDataPathError(cfg); err != nil {
			return nil, err
		}
	}
	// A sealed node refuses an objstore database with its own Objstore
	// block: that provider's objects lie outside the seal barrier. One
	// with no block lives in the node's provider, which the node opener
	// seals under the node barrier. The node's configuration, not a
	// missing opener, is the reason, so this check comes before the
	// opener's.
	if m.sealedNode && outsideSealBarrier(cfg) {
		return nil, &SealedNodeBackendError{Name: cfg.Name, Backend: cfg.Backend}
	}
	// An objstore database with no Objstore block of its own needs the
	// node's opener; without one it is refused here, before the catalog
	// or a directory is written.
	if cfg.Backend == BackendObjstore && cfg.Objstore == nil && m.objstore == nil {
		return nil, &ObjstoreOpenerRequiredError{Name: cfg.Name}
	}
	if err := m.singleWriterRefusal(cfg.Name, cfg.Backend, m.ownerFor(cfg, shared)); err != nil {
		return nil, err
	}
	// Shard IDs are issued by the cluster. A caller naming one could put a
	// database on another database's Raft group, or on a reserved shard such
	// as the system shard; nothing the caller supplies is checked against
	// what other nodes hold, so it is refused rather than validated.
	if cfg.Raft != nil && cfg.Raft.ShardID != 0 {
		return nil, &CallerShardIDError{Name: cfg.Name, ShardID: cfg.Raft.ShardID}
	}

	// Check for duplicates. An entry this node holds is a duplicate only
	// while the catalog still records it: a drop on another node leaves the
	// entry here, and it is released rather than refusing the name forever.
	key := keyFor(cfg.TenantID, cfg.Name)
	if value, loaded := m.databases.Load(key); loaded {
		db, err := asDatabase(value)
		if err != nil {
			return nil, err
		}
		obsolete, err := m.revalidate(ctx, key, db)
		if err != nil {
			return nil, err
		}
		if !obsolete {
			return nil, &AlreadyExistsError{Name: cfg.Name}
		}
	}

	// One create or open of a name at a time. Two concurrent creates would
	// each mark their own incarnation live in the store and only one could
	// win the catalog, leaving the loser's marker to refuse every write to
	// the winner; Open takes the same claim, so the catalog insert below
	// can never lose to it either.
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		return nil, &AlreadyExistsError{Name: cfg.Name}
	}
	defer unclaim()
	if _, loaded := m.databases.Load(key); loaded {
		return nil, &AlreadyExistsError{Name: cfg.Name}
	}

	// A name this node dropped left a tombstone in its store. Without a
	// reclaimer there is no way to replace it with a live incarnation, so
	// the database created here would refuse every write, forever. Refuse
	// the create instead; it succeeds once the data plane is attached.
	if m.reclaimer == nil {
		dropped, err := m.droppedHere(key.tenant, key.name)
		if err != nil {
			return nil, err
		}
		if dropped {
			return nil, &ReclaimerRequiredError{Name: cfg.Name}
		}
	}

	// The new database's incarnation: the value its writes will be guarded
	// by. With no reclaimer there is no store to mark it in, and the
	// database is live while its marker is absent (an empty incarnation);
	// a provisioned database shares the empty incarnation on purpose. An
	// object-storage database always gets one, reclaimer or not, provisioned
	// or created: its namespace's owner marker names it, so a dropped
	// incarnation's release can never reclaim a successor of the same name
	// (releaseDatabaseNamespace).
	incarnation := ""
	if (m.reclaimer != nil && !shared) || cfg.Backend == BackendObjstore {
		var err error
		if incarnation, err = NewIncarnation(); err != nil {
			return nil, err
		}
	}

	dbDir := m.dbDir(cfg.TenantID, cfg.Name)
	dataDir := filepath.Join(dbDir, dataSubDir)
	if cfg.DataDir != "" {
		dataDir = cfg.DataDir
	}

	// Everything this call creates on disk, in the catalog and in the
	// barrier manager, so a failure at any later step removes exactly that
	// and nothing else: a directory that existed before the call belongs to
	// someone else.
	undo := &createUndo{m: m, key: key, tenantID: cfg.TenantID, name: cfg.Name}
	if err := undo.mkdirAll(dbDir); err != nil {
		return nil, &OpenError{Name: cfg.Name, Err: err}
	}
	// The adoption resolved above is recorded once the create has passed
	// its checks.
	if err := m.recordAdoptedRoot(dbDir, dataDir, adopted); err != nil {
		return nil, undo.run(ctx, &OpenError{Name: cfg.Name, Err: err})
	}

	// Default mode for backward compat.
	if cfg.Mode == "" {
		cfg.Mode = ModeEmbedded
	}

	// A raft database's shard ID is issued here, never chosen by the caller
	// (refused above). It is written into the config so it is persisted in
	// the catalog record and survives restarts.
	if cfg.Raft != nil {
		id, err := m.issueShardID(ctx)
		if err != nil {
			return nil, undo.run(ctx, err)
		}
		cfg.Raft.ShardID = id
	}

	// Record it in the catalog. A freshly created database is never already
	// dropping. The record is created only where none exists, so of two
	// nodes creating one name, one is refused here.
	meta := metaFromConfig(cfg, false, incarnation)
	meta.OwnerNode = m.ownerFor(cfg, shared)
	if err := cat.Create(ctx, meta); err != nil {
		// A write that may have committed is settled first: rolling back
		// around a record it left would orphan the name. A record that
		// could not be settled keeps the directories for the drop that
		// removes it.
		if createOutcomeUnknown(err) {
			if serr := undo.settleCatalog(ctx, cat, incarnation, err); serr != nil {
				return nil, serr
			}
			// Settled: no record of this create survives, so the root
			// claim the catalog kept for it is released.
			if rel, ok := cat.(createClaimReleaser); ok {
				relCtx, cancel := DropRollbackContext(ctx)
				rerr := rel.ReleaseCreateClaim(relCtx, meta)
				cancel()
				if rerr != nil {
					return nil, errors.Join(err, rerr)
				}
			}
		}
		return nil, undo.run(ctx, err)
	}
	undo.catalog, undo.incarnation = cat, incarnation
	// The catalog numbered this create (DatabaseMeta.Generation); read the
	// record back for it. The store roots are recorded under that number,
	// and a record with none is never cleared by a later create of the
	// name (forgetEarlierRoots), so a create whose number is not verified
	// is undone rather than made with generation 0 (round 8 finding 7 of
	// go-qrdb#923).
	recorded, gerr := cat.Get(ctx, meta.TenantID, meta.Name)
	if gerr == nil && recorded.Incarnation != meta.Incarnation {
		gerr = fmt.Errorf("catalog holds incarnation %q, want %q", recorded.Incarnation, meta.Incarnation)
	}
	if gerr != nil {
		return nil, undo.run(ctx, &OpenError{Name: cfg.Name, Err: fmt.Errorf("read back the database's generation: %w", gerr)})
	}
	meta.Generation = recorded.Generation
	undo.generation = recorded.Generation

	// The store root is made only now, once the catalog has durably
	// numbered this create (invariant D3, docs/plans/923.md): a root never
	// exists that no generation accounts for, so a name created again after
	// a drop never opens a directory an earlier generation left.
	// Only the create's own Mkdir is evidence the root is the create's: its
	// record, with the directory's identity, is written after it
	// (makeStoreRoot).
	// The roots an earlier create of the name recorded, its drop cut off
	// after the catalog record went, are forgotten first
	// (forgetEarlierRoots).
	if err := m.forgetEarlierRoots(dbDir, undo.generation, true); err != nil {
		return nil, undo.run(ctx, &OpenError{Name: cfg.Name, Err: err})
	}
	if err := m.makeStoreRoot(undo, dbDir, dataDir); err != nil {
		return nil, undo.run(ctx, &OpenError{Name: cfg.Name, Err: err})
	}

	// A database materialized in a store of its own opens it at its binding
	// root, and maybe an external write-ahead log, outside dbDir; both are
	// made here so a failure at any later step removes them. A root that
	// existed before the call is kept (mkdirAll records only what it made).
	if err := m.recordBindingDirs(undo, cfg); err != nil {
		return nil, undo.run(ctx, err)
	}

	// An object-storage database claims its namespace cluster-wide before
	// its provider is opened: the provider's owner marker is a check and a
	// write with no conditional put, so two members creating databases on
	// one bucket could both find it unowned. The claim is taken after the
	// record, so a claim whose holder has no record is a stale one.
	nsClaim, err := m.claimNamespace(ctx, cat, cfg, incarnation)
	if err != nil {
		return nil, undo.run(ctx, err)
	}
	undo.nsClaim = nsClaim

	// Open storage backend via factory, as the new incarnation.
	cfg.Incarnation = incarnation
	backend, err := m.factory.Create(cfg, dataDir)
	if err != nil {
		// An open that wrote its owner marker and failed after it gives
		// the claim back itself; when that undo failed too the namespace
		// stays reserved for this incarnation, which no backend survives
		// to release, so the release is recorded for retryNamespaceReleases.
		var unreleased claimUndoFailed
		if errors.As(err, &unreleased) && unreleased.NamespaceClaimUndoFailed() {
			undo.releasePending = true
			if _, lerr := m.recordRelease(key, cfg, incarnation); lerr != nil {
				undo.unrecordedRelease(err, lerr)
			}
		}
		return nil, undo.run(ctx, err)
	}
	undo.backends = append(undo.backends, backend)
	undo.cfg = cfg
	if cfg.Backend == BackendObjstore && cfg.Objstore == nil && m.objstore != nil {
		// The store's bucket objects outlive its directory: a later
		// failure destroys them after the backend is closed.
		store := objstoreStoreFor(cfg, dataDir)
		undo.objstore = &store
	}
	if err := m.backendRootConflict(keyFor(cfg.TenantID, cfg.Name), cfg.Name, backend); err != nil {
		return nil, undo.run(ctx, err)
	}
	if err := m.ownedRecordRootConflict(ctx, keyFor(cfg.TenantID, cfg.Name), cfg.Name, backend); err != nil {
		return nil, undo.run(ctx, err)
	}
	// The root the store opened is recorded by identity and marked, so a
	// drop removes it only while it is still this directory and a move's
	// copy carries the evidence with it (invariant D4): the root a backend
	// owns (DataRootOwner) and the data directory the create made, a
	// default store's included (noteStoreRoot marks only a root the
	// create's own Mkdir made).
	roots := []string{dataDir}
	if owner, ok := backend.(DataRootOwner); ok {
		roots = []string{owner.DataRoot(), dataDir}
	}
	for i, root := range roots {
		if i > 0 && filepath.Clean(root) == filepath.Clean(roots[0]) {
			continue
		}
		if err := m.noteStoreRoot(dbDir, root); err != nil {
			return nil, undo.run(ctx, &OpenError{Name: cfg.Name, Err: err})
		}
	}

	// Register a dedicated per-database barrier when enabled, and wrap the
	// data-plane backend so every value it stores is encrypted under the
	// barrier's DEK (see BarrierBackend). The barrier's own bootstrap key
	// material lives in a separate dedicated metadata backend
	// (openBarrierMetaBackend), never in the data-plane backend itself.
	dataBackend := backend
	var barrierMetaBackend Backend
	if cfg.Barrier != nil && cfg.Barrier.Enabled && m.barrierMgr != nil {
		barrierMetaBackend, err = m.openBarrierMetaBackend(dbDir, cfg.Name)
		if err != nil {
			return nil, undo.run(ctx, err)
		}
		undo.backends = append(undo.backends, barrierMetaBackend)
		storageAdapter := NewBackendStorageAdapter(barrierMetaBackend)
		if err := m.barrierMgr.EnsureBarrier(ctx, cfg.Name, cfg.TenantID, cfg.Barrier, storageAdapter, creds); err != nil {
			return nil, undo.run(ctx, err)
		}
		undo.barrier = true
		encryptor := m.barrierMgr.GetBarrier(cfg.Name, cfg.TenantID)
		if encryptor == nil {
			return nil, undo.run(ctx, &BarrierEncryptorUnavailableError{Name: cfg.Name})
		}
		dataBackend = layerDatabaseBarrier(backend, encryptor)
	}

	db := NewDatabase(cfg, dataBackend, dataDir)
	if barrierMetaBackend != nil {
		db.setBarrierMetaBackend(barrierMetaBackend)
	}

	if cfg.Barrier != nil && cfg.Barrier.Enabled && m.barrierMgr != nil {
		db.SetBarrierEnabled(true)
		// A Shamir barrier holds no key until its holders' custody is
		// initialized: the database is sealed, not open, until then.
		if isShamir(cfg.Barrier) {
			db.SetStatus(StatusSealed)
		}
	}
	db.incarnation = incarnation
	db.ownerNode = meta.OwnerNode
	db.binding = m.describeBinding(meta)
	db.bindingNodes = m.bindingNodesFor(meta, db.binding)

	// Mark the new incarnation live in the store holding the database's
	// data. This is the LAST fallible step before the database becomes
	// resolvable, and it is what makes the name writable: until it lands,
	// the store still holds whatever a previous database of this name left
	// -- its tombstone -- and every write is refused. Marking it earlier
	// would unfence the store for a create that could still fail, leaving a
	// name with no database writable to a previous incarnation's handles.
	// The mark succeeds only over an absent marker or a tombstone: a marker
	// holding another live incarnation is a database of this name created
	// on another node, and this create is refused rather than taking it
	// over.
	if m.reclaimer != nil {
		if err := m.reclaimer.UnfenceDatabaseKeyspace(ctx, cfg.TenantID, cfg.Name, incarnation, ""); err != nil {
			var exists *AlreadyExistsError
			if errors.As(err, &exists) {
				return nil, undo.run(ctx, exists)
			}
			return nil, undo.run(ctx, &KeyspaceFenceError{Name: cfg.Name, TenantID: cfg.TenantID, Err: err})
		}
		if err := m.forgetDrop(key.tenant, key.name); err != nil {
			m.logger.Warn("failed to clear the record of an earlier drop of a re-created database",
				slog.String("name", cfg.Name), slog.Any("error", err))
		}
	}

	// Creates and opens of one name are serialized (see inFlight), so the
	// map cannot already hold it.
	m.databases.Store(key, db)

	m.logger.Info("database created",
		slog.String("name", cfg.Name),
		slog.String("backend", string(cfg.Backend)))

	m.observeEtcdEnabled(db)
	return db, nil
}

// Open opens tenantID's database name on this node from its catalog record,
// initializing its storage backend. It returns *NotFoundError when the
// catalog holds no such record, and the database itself when it is already
// open here.
func (m *Manager) Open(ctx context.Context, tenantID, name string) (*Database, error) {
	key := keyFor(tenantID, name)
	// Already open?
	if db, ok, err := m.loadOpen(key); ok {
		return db, err
	}
	cat, err := m.catalog("open database")
	if err != nil {
		return nil, err
	}
	meta, err := cat.Get(ctx, tenantID, name)
	if err != nil {
		return nil, err
	}
	return m.openRecord(ctx, key, meta)
}

// openRecord opens the database meta records under key, unless this node
// has it open already. Concurrent openers of one key do not both build a
// backend: the later one waits for the earlier and returns the database it
// opened. Only a claim held past catalogTimeout answers *AlreadyExistsError.
func (m *Manager) openRecord(ctx context.Context, key dbKey, meta DatabaseMeta) (*Database, error) {
	if refusal, held := m.ownerRefusal(key, meta); held {
		return nil, refusal
	}
	if db, ok, err := m.loadOpen(key); ok {
		return db, err
	}
	// Another create, open, release or drop of the name holds its claim:
	// boot's own open of a database and the catalog watch's follow of its
	// record, above all, which run concurrently. Neither is refused for the
	// other: this one waits for the holder, then serves what it stored, or
	// opens the record itself when the holder stored nothing. The wait is
	// bounded so a claim that is never given back still refuses the open.
	unclaim, err := m.awaitOpenClaim(ctx, key)
	if err != nil {
		return nil, err
	}
	defer unclaim()
	if db, ok, err := m.loadOpen(key); ok {
		return db, err
	}
	// meta was read before the claim: a drop that held the claim in
	// between may have deleted the record and released its namespace
	// since. Opening it then would bring back a dropped incarnation and,
	// on object storage, write an owner marker no record holds, refusing
	// every later create on that namespace. Under the claim no drop of
	// this name can finish, so the catalog read here is current.
	// The record read here is the one opened: a drop may have fenced it
	// (Dropping) without changing its incarnation since meta was read, and
	// the database must carry that fence and its current ownership.
	current, err := m.currentRecord(key, meta)
	if err != nil {
		return nil, err
	}
	if refusal, held := m.ownerRefusal(key, current); held {
		return nil, refusal
	}
	return m.openMeta(key, current)
}

// currentRecord returns the catalog's record under key, or *NotFoundError
// unless it is still meta's incarnation. The caller holds key's claim.
func (m *Manager) currentRecord(key dbKey, meta DatabaseMeta) (DatabaseMeta, error) {
	cat, err := m.catalog("open database")
	if err != nil {
		return DatabaseMeta{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), catalogTimeout)
	defer cancel()
	current, err := cat.Get(ctx, meta.TenantID, meta.Name)
	if err != nil {
		return DatabaseMeta{}, err
	}
	if current.Incarnation != meta.Incarnation {
		return DatabaseMeta{}, &NotFoundError{Name: key.name}
	}
	return current, nil
}

// loadOpen returns the entry this node holds open for key, and whether it
// holds one. An entry reconcile found obsolete and release could not yet
// remove is refused with *StaleDatabaseError and never returned.
func (m *Manager) loadOpen(key dbKey) (*Database, bool, error) {
	val, ok := m.databases.Load(key)
	if !ok {
		return nil, false, nil
	}
	db, err := asDatabase(val)
	if err != nil {
		return nil, true, err
	}
	if db.obsolete.Load() {
		return nil, true, &StaleDatabaseError{Name: key.name, TenantID: key.tenant}
	}
	return db, true, nil
}

// openMeta opens the database meta records on this node and adds it to the
// open-database map under key. The caller holds key's inFlight claim.
func (m *Manager) openMeta(key dbKey, meta DatabaseMeta) (*Database, error) {
	name := key.name
	dbDir := m.dbDir(key.tenant, name)

	dataDir := filepath.Join(dbDir, dataSubDir)
	if meta.DataDir != "" {
		dataDir = meta.DataDir
	}

	// A missing mode defaults to embedded (configFromMeta).
	cfg := configFromMeta(meta)
	if meta.Barrier != nil && meta.Barrier.Enabled && !cfg.HasDedicatedStore() {
		return nil, &SharedStoreBarrierUnsupportedError{Name: name, Backend: cfg.Backend}
	}
	if meta.Barrier != nil && meta.Barrier.Enabled && !cfg.BarrierOnDataPath() {
		// A record written before creation refused a barrier off the data
		// path. It still opens -- sealed, like every barrier-enabled
		// database -- because the request resolver refuses every data-plane
		// request to a sealed database. Refusing to open it would drop it
		// from the catalog, and a raft-isolated tenant's database is served
		// from its placement record without a catalog entry at all, so the
		// refusal would unprotect it rather than protect it.
		//
		// A volume- or raft-isolated tenant's record is warned for by
		// service.WarnBarriersOffDataPath at boot: the tenant's isolation is
		// not visible here.
		m.logger.Warn(BarrierOffDataPathWarning,
			slog.String("name", name),
			slog.String("backend", string(cfg.Backend)))
	}
	if err := m.validateDataDir(key.tenant, name, meta.DataDir); err != nil {
		return nil, err
	}
	if err := m.validateObjstoreRoots(key.tenant, name, meta.Objstore); err != nil {
		return nil, err
	}
	// The store roots an earlier create of the name recorded are not this
	// database's: a drop that stopped after deleting the catalog record
	// left them, and a later create of the name, on this member or
	// another, owes nothing to them (forgetEarlierRoots). A record a drop
	// fenced still opens when they cannot be read: its drop's retry
	// refuses the roots file itself, as before.
	if err := m.forgetEarlierRoots(dbDir, meta.Generation, false); err != nil && !meta.Dropping {
		return nil, &OpenError{Name: name, Err: err}
	}
	// A sealed node refuses a store outside the seal barrier when it reopens
	// a record as when it creates one (create): a record written before the
	// node was sealed, or by another node, must not open an unencrypted-at-
	// rest store here. It is registered refused, not skipped, so it is
	// listed and droppable like any record this node does not serve.
	if m.sealedNode && outsideSealBarrier(cfg) {
		return m.registerRefused(key, cfg, dataDir, meta, &SealedNodeBackendError{Name: name, Backend: cfg.Backend}), nil
	}
	// A record this node does not serve -- an object-storage database with
	// no owning node, on a clustered node -- is registered without opening
	// its store, so it is listed and stays droppable, and every request to
	// it is refused (registerRefused). Returning the refusal instead would
	// leave a record no node lists or drops, and its objects with it.
	if refusal := m.singleWriterRefusal(name, cfg.Backend, meta.OwnerNode); refusal != nil {
		return m.registerRefused(key, cfg, dataDir, meta, refusal), nil
	}

	// Open storage backend via factory. A record a drop fenced may hold a
	// store the drop had started removing, which no longer opens: it opens
	// as a remnant (dropRemnant) that serves nothing, so the drop can be
	// retried to completion (invariant D2, docs/plans/923.md).
	// The root the create marked is checked first, by its marker or its
	// identity (invariant D4): a directory someone else put at its path is
	// neither opened nor marked, and a lost root is never made again
	// (prepareStoreRoot): a drop's retry opens it as a remnant, or
	// unopened, with nothing left to remove. An identity refusal keeps
	// the record droppable, and the drop refuses the root before it
	// destroys anything (requireOwnStoreRoots).
	var backend Backend
	err := m.prepareStoreRoot(dbDir, dataDir, meta.Generation)
	if err == nil {
		err = m.prepareBindingRoot(dbDir, dataDir, cfg, meta.Generation)
	}
	if err == nil {
		backend, err = m.factory.Create(cfg, dataDir)
		// The factory opened the root by its path: that path must still
		// name the directory prepareStoreRoot proved, or the backend may
		// serve another directory's files (invariant D4).
		if err == nil {
			if cerr := checkStoreRoot(dbDir, dataDir); cerr != nil {
				err = errors.Join(cerr, backend.Close())
				backend = nil
			}
		}
	}
	remnant := false
	if err != nil {
		if !meta.Dropping {
			return nil, err
		}
		// An object-storage store a drop fenced registers unopened
		// (registerUnopenedDrop); every other opens as a remnant.
		if cfg.Backend == BackendObjstore {
			return m.registerUnopenedDrop(key, cfg, dataDir, meta, err), nil
		}
		backend, err = m.newDropRemnant(cfg, err)
		if err != nil {
			return nil, err
		}
		remnant = true
	}
	if err := m.backendRootConflict(key, name, backend); err != nil {
		return nil, errors.Join(err, backend.Close())
	}
	// Register the per-database barrier when enabled and wrap the
	// data-plane backend so it decrypts (once unsealed) rather than serving
	// ciphertext to callers. The barrier starts sealed -- Get/Put/etc. fail
	// closed with SealedError -- and must be explicitly unsealed via
	// UnsealDatabase. See CreateWithCredentials for why the barrier's own
	// bootstrap metadata lives in a separate dedicated backend.
	dataBackend := backend
	var barrierMetaBackend Backend
	if !remnant && meta.Barrier != nil && meta.Barrier.Enabled && m.barrierMgr != nil {
		barrierMetaBackend, err = m.openBarrierMetaBackend(dbDir, name)
		if err != nil {
			_ = backend.Close()
			return nil, err
		}
		storageAdapter := NewBackendStorageAdapter(barrierMetaBackend)
		if err := m.barrierMgr.RegisterBarrier(name, meta.TenantID, meta.Barrier, storageAdapter); err != nil {
			_ = backend.Close()
			_ = barrierMetaBackend.Close()
			return nil, err
		}
		encryptor := m.barrierMgr.GetBarrier(name, meta.TenantID)
		if encryptor == nil {
			_ = backend.Close()
			_ = barrierMetaBackend.Close()
			return nil, &BarrierEncryptorUnavailableError{Name: name}
		}
		dataBackend = layerDatabaseBarrier(backend, encryptor)
	}

	db := NewDatabase(cfg, dataBackend, dataDir)
	if barrierMetaBackend != nil {
		db.setBarrierMetaBackend(barrierMetaBackend)
	}

	// Mark barrier-enabled databases as sealed until explicitly unsealed.
	if !remnant && meta.Barrier != nil && meta.Barrier.Enabled && m.barrierMgr != nil {
		db.SetBarrierEnabled(true)
		db.SetStatus(StatusSealed)
	}
	// A remnant has no open store: the drop's retry has nothing to close.
	if remnant {
		db.SetStatus(StatusClosed)
	}

	// A node that opens a record with a Drop's fence still set
	// (see Drop step 0) reopens the database fenced, in ADDITION to
	// whichever status above applies: a crash between the fence and the
	// catalog record's removal must not silently drop the fence and let a
	// write land in a keyspace whose reclamation may be incomplete
	// (go-qrdb#482). This is independent of Status precisely so the owning
	// tenant can retry the drop to completion afterward -- Drop's step 2
	// needs Status to still say whether there is an open backend to close.
	if meta.Dropping {
		db.SetDropping(true)
	}
	db.incarnation = meta.Incarnation
	db.ownerNode = meta.OwnerNode
	db.binding = m.describeBinding(meta)
	db.bindingNodes = m.bindingNodesFor(meta, db.binding)

	if actual, loaded := m.databases.LoadOrStore(key, db); loaded {
		// Another goroutine opened it concurrently.
		_ = db.Backend().Close()
		if barrierMetaBackend != nil {
			_ = barrierMetaBackend.Close()
		}
		return asDatabase(actual)
	}

	m.logger.Info("database opened",
		slog.String("name", name),
		slog.String("backend", string(meta.Backend)))

	if !meta.Dropping {
		m.observeEtcdEnabled(db)
	}
	return db, nil
}

// registerUnopenedDrop registers a record a Drop fenced (meta.Dropping) whose
// object-storage namespace does not open now -- its provider does not answer
// (go-qrdb#1599). Refusing the open would leave the record off this node, so
// the drop that fenced it could not be retried here until the provider came
// back and the node restarted. The database is registered fenced and closed,
// with its incarnation and owner node and no backend: every data call is
// refused (unopenedBackend), Close at shutdown and a lookup's release leave a
// closed database alone, and a retried drop reclaims the namespace by
// reopening it through the factory (reclaimDatabaseObjects), as it does for
// any closed object-storage database. No barrier is registered: there is no
// backend for it to wrap.
func (m *Manager) registerUnopenedDrop(key dbKey, cfg DatabaseConfig, dataDir string, meta DatabaseMeta, openErr error) *Database {
	db := NewDatabase(cfg, unopenedBackend{name: key.name}, dataDir)
	db.SetStatus(StatusClosed)
	db.SetDropping(true)
	db.incarnation = meta.Incarnation
	db.ownerNode = meta.OwnerNode
	if actual, loaded := m.databases.LoadOrStore(key, db); loaded {
		return mustDatabase(actual)
	}
	m.logger.Warn("fenced database registered without its object storage, which did not open; a retried drop reopens it",
		slog.String("name", key.name),
		slog.String("error", openErr.Error()))
	return db
}

// registerRefused registers a catalog record whose backend this node does not
// serve, with refusal, without opening its store: no provider or file of the
// database is touched. The database is listed with StatusError and
// Database.OpenRefusal, every call on its backend returns the refusal, and
// the server's request resolver refuses it before any store is resolved. It
// stays droppable: Drop reclaims its objects by opening the store through the
// factory (reclaimDatabaseObjects), as for any object-storage database whose
// backend is not open, and releases its namespace through the release ledger
// (recordRelease, ReleaseOwner, forgetRelease). A record fenced by a drop
// stays fenced, so only a retry of that drop follows it.
func (m *Manager) registerRefused(key dbKey, cfg DatabaseConfig, dataDir string, meta DatabaseMeta, refusal error) *Database {
	db := NewDatabase(cfg, unopenedBackend{name: key.name, refusal: refusal}, dataDir)
	db.openRefusal = refusal
	db.SetStatus(StatusError)
	if meta.Dropping {
		db.SetDropping(true)
	}
	db.incarnation = meta.Incarnation
	db.ownerNode = meta.OwnerNode
	if actual, loaded := m.databases.LoadOrStore(key, db); loaded {
		return mustDatabase(actual)
	}
	m.logger.Warn("database registered without its store: this node does not serve its backend; requests are refused and it can be dropped",
		slog.String("tenant", key.tenant),
		slog.String("name", key.name),
		slog.String("error", refusal.Error()))
	return db
}

// unopenedBackend is the backend of a database registered without one
// (registerUnopenedDrop, registerRefused): every call is refused -- with the
// refusal the database was registered with, or *NotOpenError -- and Close has
// nothing to release.
type unopenedBackend struct {
	name    string
	refusal error
}

func (b unopenedBackend) refuse() error {
	if b.refusal != nil {
		return b.refusal
	}
	return &NotOpenError{Name: b.name}
}

func (b unopenedBackend) Get(context.Context, []byte) ([]byte, error) { return nil, b.refuse() }
func (b unopenedBackend) Put(context.Context, []byte, []byte) error   { return b.refuse() }
func (b unopenedBackend) Delete(context.Context, []byte) error        { return b.refuse() }
func (b unopenedBackend) DeleteRange(context.Context, []byte, []byte) error {
	return b.refuse()
}
func (b unopenedBackend) List(context.Context, string) ([]string, error) { return nil, b.refuse() }
func (b unopenedBackend) Range(context.Context, []byte, []byte, int) ([]KeyValue, error) {
	return nil, b.refuse()
}
func (b unopenedBackend) Batch(context.Context, []BatchOp) error { return b.refuse() }
func (b unopenedBackend) Close() error                           { return nil }

// loadDatabase returns the open database named name (see lookupName),
// refusing with DroppingError while Manager.Drop is fencing it (see
// Database.Dropping) even though its catalog record is not removed until
// the drop completes. It is the resolution seam every write and read path uses --
// directly via Get, or via one of the Update* methods below, which resolve
// against m.databases the same way Get does rather than calling Get itself
// -- so refusing here is what stops a caller from reaching, or mutating the
// metadata of, a database whose keyspace is already being, or about to be,
// reclaimed (go-qrdb#482).
func (m *Manager) loadDatabase(name string) (*Database, error) {
	_, db, err := m.lookupName(name)
	if err != nil {
		return nil, err
	}
	if db.Dropping() {
		return nil, &DroppingError{Name: name, TenantID: db.TenantID()}
	}
	return db, nil
}

// lookupName returns the one database named name open on this node,
// whichever tenant owns it, and its key. A name more than one tenant holds
// here is refused with *AmbiguousNameError: a caller that has the tenant
// resolves the pair instead (GetOwned).
func (m *Manager) lookupName(name string) (dbKey, *Database, error) {
	var (
		key   dbKey
		db    *Database
		found int
	)
	m.databases.Range(func(k, value any) bool {
		dk, _ := k.(dbKey)
		if dk.name != name {
			return true
		}
		found++
		key, db = dk, mustDatabase(value)
		return found < 2
	})
	switch found {
	case 0:
		return dbKey{}, nil, &NotFoundError{Name: name}
	case 1:
		return key, db, nil
	default:
		return dbKey{}, nil, &AmbiguousNameError{Name: name}
	}
}

// GetIgnoringFence returns an already-open database by name (see
// lookupName) WITHOUT the
// drop-fence refusal Get applies. It is for the drop itself -- the one
// caller that must reach a database its own fence refuses -- and nothing
// else: every data-plane resolution goes through Get.
func (m *Manager) GetIgnoringFence(name string) (*Database, error) {
	_, db, err := m.lookupName(name)
	return db, err
}

// Get returns an already-open database by name. See loadDatabase for the
// drop-fence refusal.
func (m *Manager) Get(name string) (*Database, error) {
	return m.loadDatabase(name)
}

// Drop fences the database against new operations, then closes and removes
// it: the data it owns in the shared store, its barrier, its data directory
// and finally its catalog entry.
//
// Ordering: FENCE FIRST, DEPENDENTS NEXT, THE RECORD THAT MAKES THE DATABASE
// RESOLVABLE LAST. The dependents-before-record half is the ordering
// pkg/sql/provider's Database.DropTable and CollectionService.DropCollection
// already use, and reversing it is exactly the defect go-qrdb#412 reports:
// until that change the catalog entry went first, so a shared-store
// database's keys were orphaned the instant the entry was gone. The fence
// (step 0) is go-qrdb#482: reclaiming first closed the #412 window only for
// a drop that runs alone. A write that resolved the database — still open,
// still in the catalog — after the keyspace scan but before the catalog
// entry was removed survived the reclamation, orphaned under a name the
// catalog no longer named. The fence has two halves, both set BEFORE the
// reclamation that follows can run:
//
//   - the LOCAL fence (Database.Dropping, persisted in the catalog record) makes the
//     database unresolvable to Manager.Get, the seam every new handle is
//     resolved through;
//   - the STORE fence (KeyspaceReclaimer.FenceDatabaseKeyspace) writes the
//     dropped tombstone into the marker key the Raft group holding the
//     database's data keeps for it. Every write to the database carries a
//     guard that the marker still names the database's own incarnation
//     (absent, for the empty incarnation and a dedicated store), evaluated
//     by the state machine in the same command as the write, so a write
//     resolved before the drop -- a handle already in hand, a proposal
//     already in the log -- is refused at apply time if it did not apply
//     before the fence. The local fence alone cannot do that: it is checked
//     before a write is proposed, and a write can wait in the log after the
//     check.
//
// The fence (Database.Dropping) is deliberately independent of Status: this
// step never calls db.SetStatus. That is what lets step 2 keep asking
// db.Status() the exact question it always has -- was there an open backend
// to release -- undisturbed by the fence, and what makes a fenced database
// that survives a crash and a restart (Open restores Dropping from the
// catalog record onto a freshly-StatusOpen database) still resolvable to a fresh
// Drop retry rather than stuck because Status reads as if a drop already
// closed it.
//
// The worst state an interrupted Drop can leave is therefore a FENCED, EMPTY
// database — unresolvable to ordinary operations, with some or all of its
// data already reclaimed. Re-issuing the drop completes it, because every
// step is idempotent and the name stays occupied until the last one. No
// state exists in which a later CREATE silently adopts a previous
// database's data, and no write can land in one being torn down.
//
// A fencing or reclamation failure fails the whole drop rather than being
// skipped: reporting success over data that is still there is the defect
// itself. It also clears both fences, so the surviving catalog entry is
// resolvable and writable again and the retry an operator issues is not
// permanently refused.
//
// The default database cannot be dropped (CheckDroppable).
// DatabaseLogReclaimer deletes every verifiable log a dropped database held.
// Drop runs it inside the fenced teardown, before the catalog record is
// deleted and the name released, so a database created again under the name
// never sees an old log and a failed reclamation leaves the database fenced
// and droppable on retry. incarnation is the dropped database's: the
// reclamation deletes only logs created under it, so a stale drop of an
// earlier incarnation leaves a successor's logs alone.
type DatabaseLogReclaimer interface {
	DropDatabaseLogs(ctx context.Context, tenantID, database, incarnation string) error
}

type logReclaimerRef struct{ r DatabaseLogReclaimer }

// SetLogReclaimer sets or replaces the DatabaseLogReclaimer Drop runs; nil
// removes it.
func (m *Manager) SetLogReclaimer(r DatabaseLogReclaimer) {
	if r == nil {
		m.logReclaimer.Store(nil)
		return
	}
	m.logReclaimer.Store(&logReclaimerRef{r: r})
}

// reclaimLogs runs the wired DatabaseLogReclaimer for db, if any. A database
// with no tenant is reclaimed too: the reclaimer resolves its tenant ("" is
// the system tenant's logs).
func (m *Manager) reclaimLogs(ctx context.Context, db *Database) error {
	ref := m.logReclaimer.Load()
	if ref == nil {
		return nil
	}
	return ref.r.DropDatabaseLogs(ctx, db.TenantID(), db.Name(), db.Incarnation())
}

func (m *Manager) Drop(ctx context.Context, name string) error {
	if err := CheckDroppable(name); err != nil {
		return err
	}
	key, db, err := m.lookupName(name)
	if err != nil {
		return err
	}
	return m.drop(ctx, key, db)
}

// drop drops the open database db, held under key. See Drop.
// reclaimDatabaseObjects deletes the data a dropped database keeps outside
// the node's data directory (Manager.drop, step 2), whatever its status. The
// database's own raw backend is used; it may be the per-database barrier
// wrapper, which forwards the reclaim to the engine it wraps, so the engine
// the database writes through is the one reclaimed. A backend that is closed or
// failed cannot reclaim: an object-storage database's store is then opened
// again from its configuration, reclaimed and closed, so its objects do not
// outlive it.
func (m *Manager) reclaimDatabaseObjects(key dbKey, db *Database) error {
	if r, ok := db.rawDataBackend().(backendReclaimer); ok {
		err := r.Reclaim()
		var closed *storage.ClosedError
		if !errors.As(err, &closed) {
			return err
		}
	}
	cfg := db.Config()
	if !ownsObjectStorage(cfg) {
		return nil
	}
	backend, err := m.factory.Create(cfg, m.dbDir(key.tenant, cfg.Name))
	if err != nil {
		return err
	}
	var reclaimErr error
	if r, ok := backend.(backendReclaimer); ok {
		reclaimErr = r.Reclaim()
	}
	return errors.Join(reclaimErr, backend.Close())
}

// releaseDatabaseNamespace gives up the provider namespace an
// object-storage database owned, once its catalog record is gone (drop,
// step 6). The database's backend is closed by then (step 2), so the
// namespace is opened again from the configuration, as its owner, and
// released (backendReleaser.ReleaseOwner): the owner marker goes only when
// it names this database and nothing foreign remains. Reclaim keeps the
// marker so a drop that fails before its catalog delete is retried by the
// same owner, and no other database claims the namespace meanwhile.
func (m *Manager) releaseDatabaseNamespace(key dbKey, cfg DatabaseConfig) error {
	if !ownsObjectStorage(cfg) {
		return nil
	}
	// Open only a namespace whose owner marker still names this
	// incarnation. After a completed ReleaseOwner (a crash before the
	// entry was forgotten) the namespace is unmarked: an open of it would
	// claim an empty one or be refused on a store now reusing it, and
	// neither is this incarnation's to reclaim. An absent marker, or another owner's, is a
	// release that is done.
	held, err := objectStorageMarkerHeld(m.factory, cfg)
	if err != nil {
		return err
	}
	if !held {
		return nil
	}
	backend, err := m.factory.Create(cfg, m.dbDir(key.tenant, cfg.Name))
	if err != nil {
		// The namespace is owned by another incarnation -- a successor of
		// the same tenant and name, created once this incarnation's owner
		// marker was gone. Nothing in it is this incarnation's: the release
		// is done and reclaims nothing.
		var owned namespaceOwnedByAnother
		if errors.As(err, &owned) && owned.NamespaceOwnedByAnother() {
			return nil
		}
		return err
	}
	var releaseErr error
	if r, ok := backend.(backendReleaser); ok {
		releaseErr = r.ReleaseOwner()
	}
	return errors.Join(releaseErr, backend.Close())
}

// namespaceOwnedByAnother is an open refused because the provider namespace
// is owned by another owner (objstore.NamespaceOwnedError).
type namespaceOwnedByAnother interface {
	NamespaceOwnedByAnother() bool
}

// claimUndoFailed is an open that wrote its owner marker, failed, and could
// not give the claim back (objstore.ClaimUndoError). The open claimed the
// namespace empty, so its release reclaims it whole.
type claimUndoFailed interface {
	NamespaceClaimUndoFailed() bool
}

func (m *Manager) drop(ctx context.Context, key dbKey, db *Database) error {
	name := key.name
	cat, err := m.catalog("drop database")
	if err != nil {
		return err
	}
	if _, inFlight := m.dropping.LoadOrStore(key, struct{}{}); inFlight {
		return &DropInProgressError{Name: name}
	}
	defer m.dropping.Delete(key)

	// A store root that equals or contains another registered database's
	// root is never removed: the drop is refused before anything is fenced
	// or deleted.
	if err := m.backendRootConflict(key, name, db.rawBackend); err != nil {
		return &DropError{Name: name, Err: err}
	}
	// The same against every catalog record, opened here or not: a tenant
	// whose databases this node has not opened still has its data there.
	if err := m.ownedRecordRootConflict(ctx, key, name, db.rawBackend); err != nil {
		return &DropError{Name: name, Err: err}
	}
	// A store root that is no longer the one the create made is refused
	// before anything is fenced or deleted (invariants D1 and D4): a
	// database whose open refused its root (prepareStoreRoot) and
	// registered it unopened is droppable, but its teardown never reaches
	// the directory someone else put there.
	if err := m.requireOwnStoreRoots(key, db); err != nil {
		return &DropError{Name: name, Err: err}
	}

	// 0. Fence: refuse every new caller before the data they would touch
	//    starts being reclaimed (go-qrdb#482). The IN-MEMORY flag is set
	//    FIRST, so loadDatabase -- the seam every Update*/Get resolution
	//    goes through -- refuses new callers before the durable write
	//    commits. A configuration update that already passed that check
	//    cannot clear the durable fence: rewriteMeta applies its one field
	//    to the record as the catalog holds it and refuses a record that is
	//    dropping, so it never writes a Dropping value of its own, from this
	//    node or another (go-qrdb#482 round 3, finding 10). A crash between
	//    the two writes still resumes fenced (Open restores Dropping from the
	//    catalog record), and a durable-write failure rolls the in-memory
	//    flag back rather than leaving the two disagreeing. The durable
	//    write carries this drop's claim, won in the catalog by one swap:
	//    a retry of an already-fenced database (after a crash or a failed
	//    reclamation, on any node) takes the claim over, and only the
	//    holder deletes the record in step 4 or rolls the fence back, so a
	//    drop that was taken over cannot remove the record of a database
	//    re-created under the name since (go-qrdb#893).
	claim, err := NewIncarnation()
	if err != nil {
		return &DropError{Name: name, Err: err}
	}
	// A resumed drop of an object-storage database -- its record already
	// fenced by an earlier attempt, on this node or another -- may have begun
	// reclaiming the namespace's objects in step 2, which no rollback can
	// restore. A failure in step 1 keeps it fenced (RolledBack false), so
	// only a retry, never a write, follows it (go-qrdb#1599). A first drop
	// has reclaimed nothing before step 2 and rolls the fence back.
	keepFence := db.Dropping() && db.Config().Backend == BackendObjstore
	rollback := func() bool {
		if keepFence {
			return false
		}
		return m.rollbackDropFence(ctx, name, db, claim)
	}
	// A failed claim restores the fence as it was: a retry of a drop that
	// already fenced (and may have partly reclaimed) the database keeps a
	// resolved handle refused, never reading incomplete data.
	wasDropping := db.Dropping()
	db.SetDropping(true)
	if err := m.claimDrop(ctx, db, claim); err != nil {
		db.SetDropping(wasDropping)
		return &LocalFenceError{Name: name, Err: err}
	}
	dropStep(dropStepFenced)

	// 1. The data the database owns in a store it shares with others. The
	//    store fence goes in first, in the same Raft group as that data, so
	//    no write the fence did not precede can land in the keyspace being
	//    reclaimed -- see the doc comment. Nothing below this line can reach
	//    the data, and everything below this line makes it unreachable.
	//
	//    The incarnation is the drop's fencing token where the data is
	//    deleted: the fence swaps the marker from this incarnation only, and
	//    every reclamation delete is refused by the state machine, in the
	//    same command, once the marker holds a successor's incarnation. A
	//    drop another drop took over and finished, resumed after the name was
	//    created again, gets *DropSupersededError and deletes nothing of the
	//    successor's (go-qrdb#893).
	if m.reclaimer != nil {
		if err := m.reclaimer.FenceDatabaseKeyspace(ctx, db.TenantID(), name, db.Incarnation(), claim); err != nil {
			rolledBack := rollback()
			return &KeyspaceFenceError{Name: name, TenantID: db.TenantID(), Err: err, RolledBack: rolledBack}
		}
		// The store now holds this name's tombstone; remember that here,
		// where a later create of the name with no reclaimer consults it.
		if err := m.recordDrop(key.tenant, key.name); err != nil {
			rolledBack := rollback()
			return &KeyspaceFenceError{Name: name, TenantID: db.TenantID(), Err: err, RolledBack: rolledBack}
		}
		m.runDropFenced(ctx, db.TenantID(), name)
		if err := m.reclaimer.ReclaimDatabaseKeyspace(ctx, db.TenantID(), name, db.Incarnation(), claim); err != nil {
			rolledBack := rollback()
			return &KeyspaceReclaimError{Name: name, TenantID: db.TenantID(), Err: err, RolledBack: rolledBack}
		}
	} else {
		// No shared store: the database's data is its own, and the
		// in-memory and catalog fences above are all there is.
		m.runDropFenced(ctx, db.TenantID(), name)
	}

	// 1b. The steps below act on this node by name, where no Raft guard
	//     reaches. They run only while this node still holds the database
	//     being dropped and the catalog still holds its incarnation: a
	//     record that is gone, or of another incarnation, is a drop another
	//     drop finished, and the name's barrier and directory may already be
	//     a successor's. They hold the name's claim, the one a create, an
	//     open and a lookup's release take, so neither check can go stale
	//     before the teardown it guards: no release of this entry and no
	//     open of a successor runs on this node until the drop is done
	//     (go-qrdb#893).
	unclaim, err := m.awaitClaim(ctx, key)
	if err != nil {
		return &DropError{Name: name, Err: err}
	}
	defer unclaim()
	if current, ok := m.databases.Load(key); !ok || current != db {
		return &DropSupersededError{Name: name, TenantID: db.TenantID()}
	}
	if err := m.requireIncarnation(ctx, cat, db); err != nil {
		return err
	}
	// Checked again under the name's claim, before the first step that
	// destroys anything on this node.
	if err := m.requireOwnStoreRoots(key, db); err != nil {
		return &DropError{Name: name, Err: err}
	}

	// 1c. The database's verifiable logs, while the record and the name are
	//     still this incarnation's: a failure leaves the database fenced, so
	//     a retry takes the claim over and reclaims again (the reclamation is
	//     idempotent), and no create can reuse the name in between.
	if err := m.reclaimLogs(ctx, db); err != nil {
		return &DropError{Name: name, Err: err}
	}

	return m.finishDrop(ctx, cat, key, db, claim)
}

// finishDrop is the end of a drop whose shared data is reclaimed: what the
// database keeps outside the shared store, then the catalog record, which
// goes only while it carries claim. The caller holds key's claim
// (awaitClaim) and checked under it that the record is still the drop's.
func (m *Manager) finishDrop(ctx context.Context, cat Catalog, key dbKey, db *Database, claim string) error {
	name := key.name

	// 2. Close the database's own backend, so a dedicated store releases its
	//    files before the directory holding them is removed. Status is
	//    exactly what it was before step 0 -- the fence never touches it --
	//    so a database that was already closed (a retry of a drop that got
	//    this far before failing or crashing) is correctly left alone rather
	//    than closed twice.
	//    A store whose data lives outside the node's data directory -- an
	//    object-storage database's objects, with its provider -- is reclaimed
	//    first, while it is still open: removing the directory in step 4
	//    would leave every object behind. A failed reclaim keeps the record
	//    fenced, so a retry reclaims what is left. The reclaim does not
	//    depend on the status: a database whose backend is closed or failed
	//    still owns its objects (reclaimDatabaseObjects).
	if err := m.reclaimDatabaseObjects(key, db); err != nil {
		return &DropError{Name: name, Err: err}
	}
	if db.Status() == StatusOpen || db.Status() == StatusSealed {
		if err := db.Close(); err != nil {
			return &DropError{Name: name, Err: err}
		}
	}

	// 2b. An objstore database's bucket objects and local state, once its
	//     store is closed and before its directory and record go: they are
	//     not under the directory step 4 removes. A failure leaves the
	//     database fenced and its record in place, so a retry destroys
	//     again (Destroy is idempotent) rather than orphaning objects.
	//     The store's local state is under its data directory: the root is
	//     checked again at the destroy, which removes it.
	if err := m.requireOwnStoreRoots(key, db); err != nil {
		return &DropError{Name: name, Err: err}
	}
	if err := m.destroyObjstore(ctx, key, db); err != nil {
		return &DropError{Name: name, Err: err}
	}

	// 3. Remove barrier if it was enabled.
	if db.BarrierEnabled() && m.barrierMgr != nil {
		_ = m.barrierMgr.RemoveBarrier(name, db.TenantID())
	}

	// 4. A dedicated store's data, then the durable catalog record. The
	//    record goes last: while it remains, a retry finds the database
	//    fenced and completes the drop. The delete swaps out exactly this
	//    incarnation's record under this drop's claim, so a drop another
	//    drop took over removes nothing (go-qrdb#893). A record of another
	//    incarnation is a successor created since the check in step 1b:
	//    what this drop removed above was still its own, because the
	//    successor cannot open here while the drop holds the name's claim,
	//    and its entry goes with it. An object-storage database's namespace
	//    release is recorded first (releasingDir), so a release that fails
	//    in step 6, or never runs because the node stops after the delete,
	//    is retried (retryNamespaceReleases). The invariant: no catalog
	//    delete of an object-storage database without a durable release
	//    entry before it (recordRelease, its directories synced by
	//    syncLedgerDir), and no entry removed (forgetRelease, step 6) before
	//    ReleaseOwner has succeeded -- so a namespace is always named by the
	//    record, by an entry, or by neither only once it is released.
	//    A backend that owns a store directory of its own (a materialized
	//    binding's root) has it removed too, so a recreate starts empty.
	//
	//    Invariant D2 (docs/plans/923.md): a restart, from any point below,
	//    completes the drop or leaves the database whole, and never removes
	//    a file the database did not create. Two rules keep it:
	//    - The record of what an adopted root held before the create
	//      (adoptedRootsFile in dbDir) is the last thing removed, after the
	//      catalog record: while the catalog still holds the database, a
	//      retry reads it and removes only the store's own entries. Removed
	//      earlier, a retry would find no record and remove the whole root.
	//    - Every removal is made durable (its parent directory fsynced)
	//      before the next step, so a power loss cannot bring back a step
	//      that a later, durable step relied on.
	dbDir := m.dbDir(key.tenant, name)
	if owner, ok := db.storeBackend().(DataRootOwner); ok {
		if root := owner.DataRoot(); root != "" {
			// Re-checked here, at the removal: a record created since the
			// check before the fence may have its root inside this one.
			if err := m.recordRootConflict(ctx, key, name, root); err != nil {
				return &DropError{Name: name, Err: err}
			}
			if err := m.removableRoot(key.tenant, name, root); err != nil {
				return &DropError{Name: name, Err: err}
			}
			// Only the store's own entries: an explicit directory the
			// create adopted keeps what it held before (removeStoreRoot).
			if err := removeStoreRoot(dbDir, root); err != nil {
				return &DropError{Name: name, Err: err}
			}
		}
	}
	dropStep(dropStepStoreRoot)
	//    A store's own files outside its root (an external write-ahead
	//    log) go after the root: a crash in between leaves a log with no
	//    store, which the binding discards when it opens again.
	if owner, ok := db.storeBackend().(ExternalDirOwner); ok {
		for _, dir := range owner.ExternalDirs() {
			if strings.TrimSpace(dir) == "" {
				continue
			}
			resolvedDir, err := resolveDataDir(dir)
			if err != nil {
				return &DropError{Name: name, Err: &InvalidDataDirError{Name: name, DataDir: dir, Err: err}}
			}
			if err := m.tenantHomeConflict(key.tenant, name, dir, resolvedDir); err != nil {
				return &DropError{Name: name, Err: err}
			}
			if err := removeDurably(dir); err != nil {
				return &DropError{Name: name, Err: err}
			}
		}
	}
	dropStep(dropStepExternalDirs)
	//    The catalog directory's own files (metadata, a barrier's keys),
	//    all but the adopted-roots record, before the catalog record: a
	//    retry finds them gone, and nothing of this incarnation is left for
	//    a later create of the name to pick up.
	//    The release entry of an object-storage database's namespace is
	//    written durably before the catalog record goes (see above).
	releaseFile := ""
	if ownsObjectStorage(db.Config()) {
		var err error
		if releaseFile, err = m.recordRelease(key, db.Config(), db.Incarnation()); err != nil {
			return &DropError{Name: name, Err: err}
		}
	}
	cleared, err := clearDBDir(dbDir)
	if err != nil {
		return &DropError{Name: name, Err: err}
	}
	dropStep(dropStepDBDirCleared)
	if err := cat.Delete(ctx, db.TenantID(), name, db.Incarnation(), claim); err != nil {
		var notFound *NotFoundError
		if !errors.As(err, &notFound) {
			return &DropError{Name: name, Err: err}
		}
		// Another drop removed this incarnation's record, and the name may
		// be created again. Everything this drop removed above was still its
		// own (the successor cannot open here while the drop holds the
		// name's claim), and the directory now holds only the record of this
		// incarnation's roots, which no retry of this drop will read. It
		// goes as in the success path below: left in place, its record of a
		// root made and now removed would refuse the successor's open on
		// this node (prepareStoreRoot, *StoreRootMissingError).
		superseded := &DropSupersededError{Name: name, TenantID: db.TenantID()}
		if err := retireDBDir(dbDir, cleared); err != nil {
			return errors.Join(superseded, &DropError{Name: name, Err: fmt.Errorf("remove the superseded drop's directory %q: %w", dbDir, err)})
		}
		if m.databases.CompareAndDelete(key, db) {
			m.observeEtcd(db.TenantID(), name, nil)
		}
		return superseded
	}
	dropStep(dropStepCatalogDeleted)
	//    The record goes last. A crash before this removal leaves a catalog
	//    directory holding only the record, of a database the catalog no
	//    longer has; a create of the name merges into it (noteAdoptedRoot),
	//    so it can only keep more, never remove more. Only what clearDBDir
	//    left of this incarnation goes, through the directory it cleared:
	//    a successor's directory put at the path since keeps what it holds
	//    (retireDBDir).
	if err := retireDBDir(dbDir, cleared); err != nil {
		return &DropError{Name: name, Err: err}
	}

	// 5. The in-memory mirror of the record removed in step 4. Last, and
	//    adjacent to it, so the window in which the two disagree is as narrow
	//    as it can be made without a persisted marker (go-qrdb#425).
	if m.databases.CompareAndDelete(key, db) {
		m.observeEtcd(db.TenantID(), name, nil)
	}

	// 6. The provider namespace an object-storage database owned. Only now,
	//    with the record gone, does the owner marker go: until the record
	//    is deleted a retry of this drop reopens the namespace as its owner,
	//    and no other database may claim it. The drop is complete whatever
	//    the release returns; a release that fails keeps its entry from
	//    step 4, is logged, and is retried at the next boot or object-storage
	//    create (retryNamespaceReleases).
	if err := m.releaseDatabaseNamespace(key, db.Config()); err != nil {
		m.logger.Warn("database dropped; object-storage namespace not released",
			slog.String("name", name), slog.String("error", err.Error()))
	} else if err := m.releaseNamespaceClaim(ctx, cat, db.Config()); err != nil {
		// The ledger entry stays, so the claim is given back at the retry.
		m.warnNamespaceClaimKept(db.Config(), err)
	} else if err := m.forgetRelease(key.tenant, key.name, releaseFile); err != nil {
		m.logger.Warn("database dropped; failed to forget its namespace release entry",
			slog.String("name", name), slog.String("error", err.Error()))
	}

	m.logger.Info("database dropped", slog.String("name", name))
	return nil
}

// DropClaimed drops incarnation of tenantID's database name under claim, a
// token its caller holds: a cleanup that took an abandoned tenant import over
// drops each database the import left with the claim of its cleanup. Unlike
// Drop, it never puts a database back: what it began is finished by the next
// DropClaimed, under the same claim or a later one.
//
// The database is found by name and incarnation. When the name holds another
// incarnation, or none, it is *NotFoundError and nothing is touched. A
// database this node does not have open is opened first.
//
// claim replaces the drop claim DropClaimed finds on the catalog record, so a
// drop a stopped holder left half done is taken over and finished. From then
// on no write of the holder replaced takes effect, however late it arrives:
// each one compares the claim inside the write itself -- the catalog record's
// on the record, the ones in the database's store on the fence marker, which
// is stamped with the claim -- and what is removed on this node is removed
// under the name's local claim, after the record is read again. The holder
// replaced gets *DropSupersededError.
//
// A store that cannot compare inside a write, and a Manager with no
// KeyspaceReclaimer, refuse the drop with
// *tenant.ProvisionFenceUnavailableError before the first write. The database
// then stays as it is.
//
// DropClaimed checks no permission: the caller authorises the access first.
// Whether the caller still holds its cleanup is also the caller's to check
// before each call, because a claim presented anew takes the drop over again.
func (m *Manager) DropClaimed(ctx context.Context, tenantID, name, incarnation, claim string) error {
	if err := CheckDroppable(name); err != nil {
		return err
	}
	if claim == "" {
		return &DropError{Name: name, Err: &emptyDropClaimError{}}
	}
	cat, err := m.catalog("drop database")
	if err != nil {
		return err
	}
	meta, err := cat.Get(ctx, tenantID, name)
	if err != nil {
		return err
	}
	if meta.Incarnation != incarnation {
		return &NotFoundError{Name: name}
	}
	if err := m.claimedDropSupported(ctx, cat, tenantID); err != nil {
		return err
	}
	db, err := m.Open(ctx, tenantID, name)
	if err != nil {
		return err
	}
	if db.Incarnation() != incarnation {
		return &StaleDatabaseError{Name: name, TenantID: tenantID}
	}
	key := keyFor(tenantID, name)
	if _, inFlight := m.dropping.LoadOrStore(key, struct{}{}); inFlight {
		return &DropInProgressError{Name: name}
	}
	defer m.dropping.Delete(key)

	hold := &dropHold{cat: cat, db: db, replaces: meta.DropClaim, claim: claim}
	wasDropping := db.Dropping()
	db.SetDropping(true)
	if err := m.reclaimClaimed(ctx, key, hold); err != nil {
		if !hold.asked {
			db.SetDropping(wasDropping)
		}
		return err
	}

	// The rest acts on this node by name, as in drop (step 1b), and here the
	// claim is read again as well: this node may have been paused since its
	// last write, and a successor finished the drop meanwhile.
	unclaim, err := m.awaitClaim(ctx, key)
	if err != nil {
		return &DropError{Name: name, Err: err}
	}
	defer unclaim()
	superseded := &DropSupersededError{Name: name, TenantID: db.TenantID()}
	if current, ok := m.databases.Load(key); !ok || current != db {
		return superseded
	}
	if err := hold.require(ctx); err != nil {
		return err
	}
	err = m.finishDrop(ctx, cat, key, db, claim)
	if _, replaced := errors.AsType[*DropInProgressError](err); replaced {
		return superseded
	}
	return err
}

// claimedDropSupported refuses a claimed drop this Manager cannot make under
// a compare: one with no shared store to fence the database in, or with a
// catalog store that has no guarded batch.
func (m *Manager) claimedDropSupported(ctx context.Context, cat Catalog, tenantID string) error {
	if m.reclaimer == nil {
		return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	kv, ok := cat.(*KVCatalog)
	if !ok {
		return nil // Catalog.Update and Delete compare by contract
	}
	store, err := kv.store(ctx, tenantID)
	if err != nil {
		return err
	}
	_, err = catalogBatch(store, tenantID)
	return err
}

// reclaimClaimed fences and reclaims the shared data of hold's database: step
// 1 of drop, under the caller's claim and with no way back. The reclaimer
// takes the claim itself, once it knows that every store it writes to can
// compare inside a write, and reclaims the logs while its fence is on them.
func (m *Manager) reclaimClaimed(ctx context.Context, key dbKey, hold *dropHold) error {
	db, name, tenantID := hold.db, key.name, hold.db.TenantID()
	ctx = context.WithValue(ctx, (*KeyspaceReclaimer)(nil), hold.take)
	if err := m.reclaimer.FenceDatabaseKeyspace(ctx, tenantID, name, db.Incarnation(), hold.claim); err != nil {
		return &KeyspaceFenceError{Name: name, TenantID: tenantID, Err: err, RolledBack: !hold.asked}
	}
	if !hold.asked {
		return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	if err := m.recordDrop(key.tenant, name); err != nil {
		return &KeyspaceFenceError{Name: name, TenantID: tenantID, Err: err}
	}
	m.runDropFenced(ctx, tenantID, name)
	logsReclaimed := false
	ctx = context.WithValue(ctx, (*DatabaseLogReclaimer)(nil), func(ctx context.Context) error {
		logsReclaimed = true
		return m.reclaimLogs(ctx, db)
	})
	if err := m.reclaimer.ReclaimDatabaseKeyspace(ctx, tenantID, name, db.Incarnation(), hold.claim); err != nil {
		return &KeyspaceReclaimError{Name: name, TenantID: tenantID, Err: err}
	}
	if !logsReclaimed {
		return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	return nil
}

// dropHold is the claim of one DropClaimed on its database's catalog record.
type dropHold struct {
	cat      Catalog
	db       *Database
	replaces string // the drop claim on the record when the drop began
	claim    string

	asked bool // the record may carry claim
	taken bool // the record was seen to carry claim
}

// take puts the claim on the record, in place of the one found when the drop
// began and of no other, and from then on requires that it is still there.
func (h *dropHold) take(ctx context.Context) error {
	if h.taken {
		return h.require(ctx)
	}
	h.asked = true
	superseded := &DropSupersededError{Name: h.db.Name(), TenantID: h.db.TenantID()}
	err := h.cat.Update(ctx, h.db.TenantID(), h.db.Name(), h.db.Incarnation(), func(meta *DatabaseMeta) error {
		if meta.DropClaim != h.replaces && meta.DropClaim != h.claim {
			return superseded
		}
		meta.Dropping = true
		meta.DropClaim = h.claim
		return nil
	})
	if _, gone := errors.AsType[*NotFoundError](err); gone {
		return superseded
	}
	h.taken = err == nil
	return err
}

// require returns *DropSupersededError unless the record is still of the
// database's incarnation and carries the claim.
func (h *dropHold) require(ctx context.Context) error {
	meta, err := h.cat.Get(ctx, h.db.TenantID(), h.db.Name())
	_, gone := errors.AsType[*NotFoundError](err)
	if err != nil && !gone {
		return &DropError{Name: h.db.Name(), Err: err}
	}
	if gone || meta.Incarnation != h.db.Incarnation() || meta.DropClaim != h.claim {
		return &DropSupersededError{Name: h.db.Name(), TenantID: h.db.TenantID()}
	}
	return nil
}

// emptyDropClaimError refuses a claimed drop without a claim: the empty claim
// is what a record carries when no drop holds it.
type emptyDropClaimError struct{}

func (e *emptyDropClaimError) Error() string { return "the drop claim is empty" }

// ownsObjectStorage reports whether cfg is an object-storage database with
// an Objstore block of its own (row #1566): its provider namespace is
// claimed, reclaimed and released through the owner marker and the release
// ledger. An objstore database with no block lives under its own prefix of
// the node's provider and is destroyed through the ObjstoreOpener instead
// (row #1862, destroyObjstore).
func ownsObjectStorage(cfg DatabaseConfig) bool {
	return cfg.Backend == BackendObjstore && cfg.Objstore != nil
}

// destroyObjstore deletes the store of db when its backend is "objstore":
// its bucket objects and its local state. The store must already be closed.
// A node with no opener refuses rather than dropping the record and
// orphaning the objects. The opener acts only through the data directory
// opened once its ownership is proved (openOwnStoreRoot, invariants D1 and
// D4). A database with its own Objstore block is not
// this opener's: its namespace is reclaimed and released by the drop's
// object-storage release (reclaimDatabaseObjects, the release ledger).
func (m *Manager) destroyObjstore(ctx context.Context, key dbKey, db *Database) error {
	cfg := db.Config()
	if cfg.Backend != BackendObjstore || cfg.Objstore != nil {
		return nil
	}
	if m.objstore == nil {
		return &ObjstoreOpenerRequiredError{Name: cfg.Name}
	}
	store := objstoreStoreFor(cfg, db.DataDir())
	if strings.TrimSpace(store.DataDir) == "" {
		return m.objstore.Destroy(ctx, store)
	}
	dir, err := openOwnStoreRoot(m.dbDir(key.tenant, key.name), store.DataDir)
	if err != nil || dir == nil {
		// A directory that is gone holds neither the marker naming the
		// store's prefix nor local state: nothing is left to destroy.
		return err
	}
	defer func() { _ = dir.Close() }()
	store.Root = dir
	return m.objstore.Destroy(ctx, store)
}

// requireOwnStoreRoots refuses (*StoreRootSwappedError) the drop of a
// database whose store roots -- its data directory and the root a store of
// its own opened at -- are no longer the ones its create made
// (checkStoreRoot, invariants D1 and D4).
func (m *Manager) requireOwnStoreRoots(key dbKey, db *Database) error {
	dbDir := m.dbDir(key.tenant, key.name)
	if err := checkStoreRoot(dbDir, db.DataDir()); err != nil {
		return err
	}
	if owner, ok := db.storeBackend().(DataRootOwner); ok {
		return checkStoreRoot(dbDir, owner.DataRoot())
	}
	return nil
}

// rollbackDropFence clears the fences a failed drop set, so the database it
// failed to drop is resolvable and writable again.
//
// The store fence is ALWAYS cleared, whether or not writing it reported
// success: a proposal can commit and still return an error (a timeout, a
// lost leader), so "the fence write failed" does not mean "there is no
// fence". Clearing is idempotent, and it runs under DropRollbackContext
// because the drop most often failed on the request's own cancellation.
//
// The local fence is cleared only once the store fence is: a database the
// store still refuses writes to must not look live. If the store cannot be
// reached the database stays fenced -- refused with DroppingError, honestly
// -- until the drop is retried. Neither failure is returned: the drop
// already failed and that is what the caller reports. The result says
// whether the drop was rolled back completely, which is what decides whether
// a caller may roll back fences of its own (DropRolledBack).
//
// Only the drop holding the record's claim rolls back: a drop whose claim
// another drop has since taken over (a retry, on any node) leaves both
// fences to it. The store enforces it: the unfence clears only a fence
// stamped with this drop's claim, so a takeover that lands between the
// claim check and the unfence -- on another node, where no lock here
// reaches -- keeps its fence, and one that lands after the unfence fences
// again before it reclaims.
func (m *Manager) rollbackDropFence(ctx context.Context, name string, db *Database, claim string) bool {
	rollbackCtx, cancel := DropRollbackContext(ctx)
	defer cancel()
	cat, err := m.catalog("roll back drop fence")
	if err != nil {
		return false
	}
	if meta, err := cat.Get(rollbackCtx, db.TenantID(), name); err != nil ||
		meta.Incarnation != db.Incarnation() || meta.DropClaim != claim {
		m.logger.Warn("not clearing the drop fence after a failed drop: another drop holds it, or the catalog could not be read",
			slog.String("name", name),
			slog.Any("error", err))
		return false
	}
	// The read above is advisory: another drop can take the claim over
	// before the unfence lands. The unfence itself is conditional on this
	// drop's claim, in the store's state machine: a takeover re-stamps the
	// fence with its own claim before it reclaims anything, so an unfence
	// ordered after it is refused, and a takeover ordered after the unfence
	// fences again itself (go-qrdb#893).
	if err := m.reclaimer.UnfenceDatabaseKeyspace(rollbackCtx, db.TenantID(), name, db.Incarnation(), claim); err != nil {
		m.logger.Warn("failed to clear the store drop fence after a failed drop; the database stays fenced until the drop is retried",
			slog.String("name", name),
			slog.Any("error", err))
		return false
	}
	if err := m.releaseDropClaim(rollbackCtx, db, claim); err != nil {
		var taken *DropInProgressError
		if errors.As(err, &taken) {
			// Another drop claimed the record after the unfence: it fences
			// the store itself before it reclaims anything.
			return false
		}
		m.logger.Warn("failed to clear the drop fence after a failed drop",
			slog.String("name", name),
			slog.Any("error", err))
	}
	db.SetDropping(false)
	return true
}

// UpdateProtocol updates the MySQL and PostgreSQL wire protocol settings of a
// database, in the in-memory config and the catalog record. It leaves the etcd
// setting and its listener as they are: protocol.Etcd is ignored, and
// UpdateEtcd is the verb that changes it.
func (m *Manager) UpdateProtocol(name string, protocol ProtocolConfig) error {
	db, err := m.loadDatabase(name)
	if err != nil {
		return err
	}
	return m.updateProtocol(db, protocol)
}

// updateProtocol is UpdateProtocol on a resolved database.
func (m *Manager) updateProtocol(db *Database, protocol ProtocolConfig) error {
	if err := m.updateSettings(db,
		func() { db.UpdateProtocol(protocol) },
		func(meta *DatabaseMeta) { meta.Protocol = meta.Protocol.withSQLProtocols(protocol) }); err != nil {
		return err
	}

	m.logger.Info("database protocol config updated",
		slog.String("name", db.Name()),
		slog.Bool("mysql", protocol.MySQL),
		slog.Bool("postgresql", protocol.PostgreSQL))
	return nil
}

// UpdateEtcd updates the etcd wire protocol configuration for a database.
// It updates both the in-memory config and the catalog record, and leaves the
// MySQL and PostgreSQL settings as they are.
func (m *Manager) UpdateEtcd(name string, etcd *EtcdConfig) error {
	db, err := m.loadDatabase(name)
	if err != nil {
		return err
	}
	return m.updateEtcd(db, etcd)
}

// updateEtcd is UpdateEtcd on a resolved database.
func (m *Manager) updateEtcd(db *Database, etcd *EtcdConfig) error {
	if etcd != nil {
		if err := etcd.Validate(); err != nil {
			return err
		}
		// The etcd revision counter needs a replicated log: enabling etcd on a
		// non-raft database is refused here exactly as ResolveBinding refuses
		// it at create.
		if etcd.Enabled && db.BackendType() != BackendRaft {
			return &EtcdRequiresRaftBackendError{Name: db.Name(), Backend: db.BackendType()}
		}
	}
	if err := m.updateSettings(db,
		func() { db.UpdateEtcd(etcd) },
		func(meta *DatabaseMeta) { meta.Protocol.Etcd = etcd }); err != nil {
		return err
	}
	if !sameEtcd(db.ProtocolConfig().Etcd, etcd) {
		// A newer setting has replaced this one already, and the observer
		// is told that one by whatever set it.
		return nil
	}
	// Every update reaches the observer, whichever transport carried it:
	// enabling starts (or moves) the listener and disabling stops it. A
	// listener that cannot follow is the caller's error: the setting is
	// recorded, and applying it again retries the listener.
	return m.notifyEtcd(db.TenantID(), db.Name(), etcd)
}

// UpdateRaft updates the Raft consensus configuration for a database.
// It updates both the in-memory config and the catalog record.
//
// The shard ID is not part of what an update sets: it is the database's
// identity, issued at create. An update that leaves it unset keeps the issued
// one, and an update naming a different one is refused with
// *CallerShardIDError.
func (m *Manager) UpdateRaft(name string, raft *DatabaseRaftConfig) error {
	db, err := m.loadDatabase(name)
	if err != nil {
		return err
	}
	return m.updateRaft(db, raft)
}

// updateRaft is UpdateRaft on a resolved database.
func (m *Manager) updateRaft(db *Database, raft *DatabaseRaftConfig) error {
	name := db.Name()
	if raft == nil {
		// A raft-backend database's Raft configuration carries its issued
		// shard ID, its identity: no update clears it.
		if db.BackendType() == BackendRaft {
			return &RaftConfigRequiredError{Name: name}
		}
		db.updateRaft(nil)
		return m.rewriteMeta(db, func(meta *DatabaseMeta) { meta.Raft = nil })
	}
	// A Raft configuration means nothing to a database on another backend:
	// it is refused here exactly as ResolveBinding refuses raft-only options
	// at create, before memory or the catalog changes.
	if db.BackendType() != BackendRaft {
		return &RaftOptionsRequireRaftBackendError{Name: name, Backend: db.BackendType(), Option: "raft"}
	}
	issued := db.ShardID()
	if raft.ShardID != 0 && raft.ShardID != issued {
		return &CallerShardIDError{Name: name, ShardID: raft.ShardID}
	}
	kept := *raft
	kept.ShardID = issued
	// The Raft state storage is recorded at create and opens the database
	// from then on: an update that omits it keeps the recorded one, and one
	// naming another is refused.
	var recorded BackendType
	if prev := db.config.Load().Raft; prev != nil {
		recorded = prev.StateStorage
	}
	if raft.StateStorage != "" && raft.StateStorage != recorded {
		return &StateStorageUpdateError{Name: name, Recorded: recorded, Requested: raft.StateStorage}
	}
	kept.StateStorage = recorded
	if err := keepStoredSecrets(&kept, db.Config().Raft); err != nil {
		return err
	}
	if err := kept.Validate(); err != nil {
		return err
	}
	db.updateRaft(&kept)

	return m.rewriteMeta(db, func(meta *DatabaseMeta) { meta.Raft = &kept })
}

// keepStoredSecrets fills each discovery secret an update left empty from the
// stored configuration. Secrets are write-only -- no response returns them --
// so a client that reads a database's Raft settings and writes them back
// cannot send them; an omitted secret therefore means "unchanged", not
// "cleared". Sending a secret rotates it. A discovery block the update leaves
// out is removed, secret and all: that is how a secret is removed. update's
// blocks are copied before they are filled, so the caller's request is never
// written to.
//
// A kept secret stays bound to what it authenticates: the static peer set
// (staticDestination), the multicast group and interface, the token endpoint.
// Destinations compare literally. An update that
// changes that destination without sending the secret is refused with
// *DiscoverySecretRebindError -- keeping it would hand a secret the caller
// never knew to a destination the caller chose.
func keepStoredSecrets(update, stored *DatabaseRaftConfig) error {
	if stored == nil {
		return nil
	}
	if update.Static != nil && update.Static.SharedSecret == "" && stored.Static != nil && stored.Static.SharedSecret != "" {
		if !sameAddresses(staticDestination(update), staticDestination(stored)) {
			return &DiscoverySecretRebindError{Method: string(DiscoveryStatic), Field: "peers"}
		}
		s := *update.Static
		s.SharedSecret = stored.Static.SharedSecret
		update.Static = &s
	}
	if update.Multicast != nil && update.Multicast.SharedSecret == "" && stored.Multicast != nil && stored.Multicast.SharedSecret != "" {
		if update.Multicast.MulticastGroup != stored.Multicast.MulticastGroup {
			return &DiscoverySecretRebindError{Method: string(DiscoveryMulticast), Field: "multicastGroup"}
		}
		if update.Multicast.Interface != stored.Multicast.Interface {
			return &DiscoverySecretRebindError{Method: string(DiscoveryMulticast), Field: "interface"}
		}
		mc := *update.Multicast
		mc.SharedSecret = stored.Multicast.SharedSecret
		update.Multicast = &mc
	}
	if update.Token != nil && update.Token.Token == "" && stored.Token != nil && stored.Token.Token != "" {
		if update.Token.Endpoint != stored.Token.Endpoint {
			return &DiscoverySecretRebindError{Method: string(DiscoveryToken), Field: "endpoint"}
		}
		tk := *update.Token
		tk.Token = stored.Token.Token
		update.Token = &tk
	}
	return nil
}

// staticDestination returns the addresses the static discovery secret is sent
// to: the static block's peers and, when discovery is static or unset (which
// Validate reads as static), the top-level peers too.
func staticDestination(r *DatabaseRaftConfig) map[string]struct{} {
	dest := make(map[string]struct{}, len(r.Static.Peers)+len(r.Peers))
	for _, p := range r.Static.Peers {
		dest[p] = struct{}{}
	}
	if r.Discovery == DiscoveryStatic || r.Discovery == "" {
		for _, p := range r.Peers {
			dest[p] = struct{}{}
		}
	}
	return dest
}

// sameAddresses reports whether two address sets are equal. Addresses compare
// literally: no name is resolved and no form is normalised, so the same host
// written two ways is two destinations.
func sameAddresses(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for p := range a {
		if _, ok := b[p]; !ok {
			return false
		}
	}
	return true
}

// UpdateReplicasForTenant updates the replication factor recorded for the
// context tenant's database name, resolved by tenant and name: two tenants
// may hold the same name, and a name alone is ambiguous. It
// updates both the in-memory config and the catalog record so
// DatabaseInfo.Replicas (reported by Get/GetForTenant/List) and the
// restart-time manager-derived fallback (managerRaftInfoSource) stay
// consistent with the replicated placement table after
// DatabaseService.ScaleForTenant adds or removes voting replicas. It does not
// itself change cluster membership or placement -- callers update those
// first and call UpdateReplicasForTenant last, once the new replica count is durable.
func (m *Manager) UpdateReplicasForTenant(ctx context.Context, name string, replicas int) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	db.updateReplicas(replicas)

	return m.rewriteMeta(db, func(meta *DatabaseMeta) { meta.Replicas = replicas })
}

// UpdateBarrier updates the encryption barrier configuration for a database.
// It updates both the in-memory config and the catalog record.
//
// Enabling or disabling barrier encryption is a data migration, not a
// metadata toggle: flipping Enabled from false to true on a database that
// may already hold plaintext data would leave every existing value
// unencrypted while new writes are protected (a false sense of security);
// flipping it from true to false on an actively barrier-wrapped database
// would leave already-encrypted ciphertext on disk while reads stop
// decrypting it (corrupting, not removing, protection). This method
// performs neither re-encryption nor decryption, so both real transitions
// are rejected with *BarrierMigrationNotSupportedError: a database's
// barrier state is fixed at creation time (CreateWithCredentials). Calls
// that do not change the active state -- disabled staying disabled, or
// enabled staying enabled (e.g. to refresh non-secret bookkeeping such as
// Mode/SharesRequired/SharesTotal ahead of a future Shamir strategy) --
// are the only ones this method actually performs.
func (m *Manager) UpdateBarrier(name string, barrier *DatabaseBarrierConfig) error {
	db, err := m.loadDatabase(name)
	if err != nil {
		return err
	}
	return m.updateBarrier(db, barrier)
}

// UpdateConnection updates the connection configuration of a remote-mode
// database and persists it in the catalog record.
func (m *Manager) UpdateConnection(name string, conn *DatabaseConnectionConfig) error {
	db, err := m.loadDatabase(name)
	if err != nil {
		return err
	}
	return m.updateConnection(db, conn)
}

func (m *Manager) updateConnection(db *Database, conn *DatabaseConnectionConfig) error {
	if conn != nil {
		if err := conn.Validate(); err != nil {
			return err
		}
	}
	db.updateConnection(conn)

	return m.rewriteMeta(db, func(meta *DatabaseMeta) { meta.Connection = conn })
}

// updateBarrier is UpdateBarrier on a resolved database.
func (m *Manager) updateBarrier(db *Database, barrier *DatabaseBarrierConfig) error {
	name := db.Name()
	wantEnabled := barrier != nil && barrier.Enabled
	activeNow := db.BarrierEnabled()

	if wantEnabled {
		cfg := db.Config()
		if err := barrierDataPathError(cfg); err != nil {
			return err
		}
		if !m.barrierModeSupported(barrier.Mode) {
			return &UnsupportedBarrierStrategyError{Mode: barrier.Mode}
		}
		if !activeNow {
			return &BarrierMigrationNotSupportedError{Name: name, Direction: "enable"}
		}
		// Switching an active barrier's strategy, or a Shamir barrier's
		// M-of-N, re-keys it; that is a quorum rekey, never a configuration
		// write. Only bookkeeping that leaves both unchanged is performed.
		if barrierMode(barrier) != barrierMode(cfg.Barrier) {
			return &BarrierMigrationNotSupportedError{Name: name, Direction: "change the strategy of"}
		}
		if isShamir(barrier) && (barrier.SharesRequired != cfg.Barrier.SharesRequired || barrier.SharesTotal != cfg.Barrier.SharesTotal) {
			return &BarrierMigrationNotSupportedError{Name: name, Direction: "change the M-of-N of"}
		}
	} else if activeNow {
		return &BarrierMigrationNotSupportedError{Name: name, Direction: "disable"}
	}

	db.updateBarrier(barrier)

	return m.rewriteMeta(db, func(meta *DatabaseMeta) { meta.Barrier = barrier })
}

// barrierMode is cfg's strategy, with the empty mode meaning passphrase.
func barrierMode(cfg *DatabaseBarrierConfig) string {
	if cfg == nil || cfg.Mode == "" {
		return BarrierModePassphrase
	}
	return cfg.Mode
}

// RecordShamirScheme records the M-of-N a completed rekey left db's Shamir
// barrier at, so the database reopens with the scheme its holders hold. db is
// the database the caller resolved and authorized, never looked up again by
// name: two tenants may each hold a database of that name. Its record is
// written only while it is db's own incarnation, so a database dropped since
// gets *NotFoundError.
func (m *Manager) RecordShamirScheme(db *Database, threshold, total int) error {
	cfg := db.Config()
	if !isShamir(cfg.Barrier) {
		return &NotShamirBarrierError{Name: db.Name()}
	}
	next := *cfg.Barrier
	next.SharesRequired = threshold
	next.SharesTotal = total
	db.updateBarrier(&next)
	return m.rewriteMeta(db, func(meta *DatabaseMeta) { meta.Barrier = &next })
}

// UpdateSQL replaces the SQL settings of a database, in memory and in its
// catalog record. A nil sqlCfg restores the defaults.
func (m *Manager) UpdateSQL(name string, sqlCfg *SQLConfig) error {
	db, err := m.loadDatabase(name)
	if err != nil {
		return err
	}
	return m.updateSQL(db, sqlCfg)
}

// updateSQL is UpdateSQL on a resolved database.
func (m *Manager) updateSQL(db *Database, sqlCfg *SQLConfig) error {
	if sqlCfg != nil {
		if err := sqlCfg.Validate(); err != nil {
			return err
		}
	}
	if err := m.updateSettings(db,
		func() { db.updateSQL(sqlCfg) },
		func(meta *DatabaseMeta) { meta.SQL = sqlCfg }); err != nil {
		return err
	}
	m.logger.Info("database sql config updated",
		slog.String("name", db.Name()),
		slog.String("concurrency", string(sqlCfg.EffectiveConcurrency())))
	return nil
}

// updateSettings makes a protocol or SQL settings change on this node: apply
// sets it on db, and set writes it to db's catalog record, after the update
// in progress on db, if any; each is bounded by its own catalog write. Until
// the record is written no reconcile adopts it (Database.settingsUpdates). Once it is,
// the record is read back and adopted, for what a reconcile meanwhile had to
// leave: a setting another node wrote, whose change was already delivered
// here and is not delivered again. The error is that of the write alone: a
// record that cannot be read back leaves db on the setting just written, and
// the next access reconciles it.
func (m *Manager) updateSettings(db *Database, apply func(), set func(*DatabaseMeta)) error {
	err := func() error {
		db.settingsMu.Lock()
		defer db.settingsMu.Unlock()
		db.settingsUpdates.Add(1)
		defer db.settingsUpdates.Add(-1)
		apply()
		return m.rewriteMeta(db, set)
	}()

	cat, cerr := m.catalog("read back database settings")
	if cerr != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), catalogTimeout)
	defer cancel()
	key := keyFor(db.TenantID(), db.Name())
	read, _, etcdChanged, rerr := m.adoptRecord(ctx, cat, key, db, DatabaseMeta{})
	if rerr != nil {
		m.logger.Warn("database settings not read back after an update; the next access reads them",
			slog.String("tenant", db.TenantID()), slog.String("name", db.Name()),
			slog.String("error", rerr.Error()))
	}
	if etcdChanged && !read.Dropping {
		m.observeEtcd(key.tenant, key.name, read.Protocol.Etcd)
	}
	return err
}

// metaFromConfig builds the DatabaseMeta the catalog records for cfg.
// dropping is threaded through explicitly, rather than always false, so a
// caller that rewrites the record for an unrelated reason (a configuration
// update) while Drop's fence happens to be set does not silently clear it.
func metaFromConfig(cfg DatabaseConfig, dropping bool, incarnation string) DatabaseMeta {
	return DatabaseMeta{
		TenantID:       cfg.TenantID,
		Name:           cfg.Name,
		Backend:        cfg.Backend,
		Protocol:       cfg.Protocol,
		DataDir:        cfg.DataDir,
		DataDirDefault: cfg.DataDirDefault,
		Mode:           cfg.Mode,
		StorageCodec:   cfg.StorageCodec,
		Replicas:       cfg.Replicas,
		DedicatedWAL:   cfg.DedicatedWAL,
		Raft:           cfg.Raft,
		Barrier:        cfg.Barrier,
		Connection:     cfg.Connection,
		SQL:            cfg.SQL,
		Objstore:       cfg.Objstore,
		Dropping:       dropping,
		Incarnation:    incarnation,
	}
}

// rewriteMeta writes a configuration change to db's catalog record: set
// applies the change to the record as the catalog holds it, so a field set
// does not touch keeps its recorded value, whichever node wrote it, and the
// drop fence is never written from db's copy of it. A record that is
// dropping refuses the change with *DroppingError and fences db here too.
func (m *Manager) rewriteMeta(db *Database, set func(*DatabaseMeta)) error {
	ctx, cancel := context.WithTimeout(context.Background(), catalogTimeout)
	defer cancel()
	return m.updateMeta(ctx, db, func(meta *DatabaseMeta) error {
		if meta.Dropping {
			db.SetDropping(true)
			return &DroppingError{Name: db.Name(), TenantID: db.TenantID()}
		}
		set(meta)
		return nil
	})
}

// claimDrop persists the drop fence to db's catalog record with claim as its
// owner, which is what lets a restart mid-drop (see Open) tell a fenced
// database apart from an ordinary open one across a crash. The claim is won
// in the catalog: the swap takes over a fence an earlier drop left (a retry,
// on this node or another, after a crash or a failed reclamation), and from
// then on only this drop deletes the record or clears the fence. It does not touch db's in-memory
// status -- Drop sets that itself, separately, so a failed reclamation can
// restore the exact prior status (open or sealed) instead of always
// falling back to StatusOpen.
// tryClaim takes key's claim on this node's resources for the name -- its
// entry, barrier and directory -- if no create, open, release or drop
// teardown holds it, and returns the function that releases it.
func (m *Manager) tryClaim(key dbKey) (func(), bool) {
	done := make(chan struct{})
	if _, held := m.inFlight.LoadOrStore(key, done); held {
		return nil, false
	}
	return func() {
		m.inFlight.CompareAndDelete(key, done)
		close(done)
	}, true
}

// awaitClaim takes key's claim, waiting for the holder to release it. A
// drop waits rather than failing as a create or open does: the claims it
// waits on are a create's, an open's or a release's, all bounded by their
// own work, and a drop refused for a concurrent lookup would leave the
// database fenced for no reason the caller could act on.
func (m *Manager) awaitClaim(ctx context.Context, key dbKey) (func(), error) {
	for {
		if unclaim, ok := m.tryClaim(key); ok {
			return unclaim, nil
		}
		held, ok := m.inFlight.Load(key)
		if !ok {
			continue
		}
		done, ok := held.(chan struct{})
		if !ok {
			return nil, fmt.Errorf("database: in-flight claim holds %T, not chan struct{}", held)
		}
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// awaitOpenClaim takes key's claim for an open, waiting at most
// catalogTimeout for its holder. A wait that runs out answers
// *AlreadyExistsError, as a busy name always did; one whose caller gave up
// answers the caller's error.
func (m *Manager) awaitOpenClaim(ctx context.Context, key dbKey) (func(), error) {
	wctx, cancel := context.WithTimeout(ctx, catalogTimeout)
	defer cancel()
	unclaim, err := m.awaitClaim(wctx, key)
	if err == nil {
		return unclaim, nil
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, cerr
	}
	return nil, &AlreadyExistsError{Name: key.name}
}

func (m *Manager) claimDrop(ctx context.Context, db *Database, claim string) error {
	return m.updateMeta(ctx, db, func(meta *DatabaseMeta) error {
		meta.Dropping = true
		meta.DropClaim = claim
		return nil
	})
}

// releaseDropClaim clears the durable fence claim set, in one swap that
// fails with *DropInProgressError when another drop has taken the claim
// over since: the fence is then that drop's, and only it may clear it.
func (m *Manager) releaseDropClaim(ctx context.Context, db *Database, claim string) error {
	return m.updateMeta(ctx, db, func(meta *DatabaseMeta) error {
		if meta.DropClaim != claim {
			return &DropInProgressError{Name: db.Name()}
		}
		meta.Dropping = false
		meta.DropClaim = ""
		return nil
	})
}

// requireIncarnation returns *DropSupersededError unless the catalog record
// of db's name is still of db's incarnation. A drop that another drop took
// over keeps the record of its own incarnation while the other runs; once
// that drop has removed the record -- and the name may have been created
// again -- the database this drop holds is gone, and what the name now
// resolves to on this node is not its to remove.
func (m *Manager) requireIncarnation(ctx context.Context, cat Catalog, db *Database) error {
	meta, err := cat.Get(ctx, db.TenantID(), db.Name())
	var notFound *NotFoundError
	if errors.As(err, &notFound) || (err == nil && meta.Incarnation != db.Incarnation()) {
		return &DropSupersededError{Name: db.Name(), TenantID: db.TenantID()}
	}
	if err != nil {
		return &DropError{Name: db.Name(), Err: err}
	}
	return nil
}

// updateMeta applies mutate to db's catalog record, only while the record
// is of db's incarnation (Catalog.Update): a handle another node's drop left
// stale gets *NotFoundError, and neither resurrects the dropped database nor
// overwrites a database since created under its name.
func (m *Manager) updateMeta(ctx context.Context, db *Database, mutate func(*DatabaseMeta) error) error {
	cat, err := m.catalog("update database")
	if err != nil {
		return err
	}
	return cat.Update(ctx, db.TenantID(), db.Name(), db.Incarnation(), mutate)
}

// ListRecords returns every database record the catalog holds, open on
// this node or not: the system store's, and an isolated tenant's in its
// home store. Records being dropped are left out (an encryption migration
// enumerates them too, through listRecords: a half-dropped database still
// owns its store). Background maintenance
// enumerates these, not List, so a database nothing has opened since a
// restart is still reached. A tenant whose home is sealed here is
// skipped (*TenantsSkippedError): maintenance cannot reach its stores
// anyway, and every other tenant's databases are still listed.
func (m *Manager) ListRecords(ctx context.Context) ([]DatabaseMeta, error) {
	return m.listRecords(ctx, false)
}

// listRecords is ListRecords; keepDropping also returns the records whose
// drop has not finished.
func (m *Manager) listRecords(ctx context.Context, keepDropping bool) ([]DatabaseMeta, error) {
	cat, err := m.catalog("list database records")
	if err != nil {
		return nil, err
	}
	var metas []DatabaseMeta
	if all, ok := cat.(AllTenantsCatalog); ok {
		metas, err = all.ListAll(ctx)
	} else {
		metas, err = cat.List(ctx)
	}
	var skipped *TenantsSkippedError
	if err != nil && !errors.As(err, &skipped) {
		return nil, err
	}
	out := metas[:0]
	for _, meta := range metas {
		if meta.Dropping && !keepDropping {
			continue
		}
		out = append(out, meta)
	}
	return out, nil
}

// List returns information about all open databases, sorted by name.
func (m *Manager) List() []DatabaseInfo {
	var infos []DatabaseInfo
	m.databases.Range(func(_, value any) bool {
		db := mustDatabase(value)
		infos = append(infos, db.Info())
		return true
	})
	sortInfos(infos)
	return infos
}

// sortInfos orders infos by name, then by tenant: the order List and
// ListForTenant report in.
func sortInfos(infos []DatabaseInfo) {
	sort.Slice(infos, func(i, j int) bool {
		if infos[i].Name != infos[j].Name {
			return infos[i].Name < infos[j].Name
		}
		return infos[i].TenantID < infos[j].TenantID
	})
}

// SealBarrierDatabases is the database half of a whole-node seal: it seals
// every database barrier on this node, wiping each root key and DEK
// (DatabaseBarrierManager.SealAll), then marks every open database with
// barrier encryption sealed. The mark is what refuses a database whose store
// does not refuse by itself, and it holds until the database's owner -- or,
// for a Shamir barrier, its holder quorum -- unseals it: no database barrier
// is system-managed today, so the node's own unseal reopens none. Every
// database is marked even when a barrier fails to seal; the first error is
// returned.
func (m *Manager) SealBarrierDatabases() error {
	var err error
	if bm := m.BarrierManager(); bm != nil {
		err = bm.SealAll()
	}
	m.databases.Range(func(_, value any) bool {
		db := mustDatabase(value)
		if db.BarrierEnabled() && db.Status() == StatusOpen {
			db.SetStatus(StatusSealed)
		}
		return true
	})
	return err
}

// Close shuts down all open databases and the backend factory. It first
// seals every database barrier its barrier manager holds, wiping each root
// key and DEK, so no close -- a shutdown, a failed boot, a data-plane
// teardown -- leaves a database key in memory: the manager's close is the one
// owner of that wipe, and every path that drops the manager closes it.
func (m *Manager) Close() error {
	var firstErr error
	if bm := m.BarrierManager(); bm != nil {
		firstErr = bm.SealAll()
	}
	m.databases.Range(func(key, value any) bool {
		db := mustDatabase(value)
		status := db.Status()
		if status == StatusOpen || status == StatusSealed {
			if err := db.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		m.databases.Delete(key)
		return true
	})
	if err := m.factory.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// CloseTenant closes every open database of tenantID and drops it from the
// open-database map, releasing its store's locks; the next access opens it
// again (Get, Open), through the factory's current encryptor. A tenant's
// encryption migration calls it before re-encrypting the tenant's database
// stores. The first close error is returned; every database is dropped but
// one held in a memory store of its own (holdsInMemoryStore), which stays
// open so its contents survive the barrier change.
func (m *Manager) CloseTenant(tenantID string) error {
	var firstErr error
	m.databases.Range(func(key, value any) bool {
		if key.(dbKey).tenant != tenantID { //nolint:errcheck // type assertion on a key this container only ever holds
			return true
		}
		db := value.(*Database) //nolint:errcheck // type assertion on a value this container only ever holds
		// A database the factory materializes in a memory store of its
		// own holds its contents nowhere else: closing it would lose them.
		// It stays open across the barrier change; its seal gate resolves
		// the tenant's barrier on every operation, so it serves again under
		// the barrier the migration installs.
		// A binding that cannot be resolved may be such a store: it stays
		// open too, and the failure is reported so the caller does not
		// proceed as if the tenant were closed.
		memory, err := m.holdsInMemoryStore(db.Config())
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			return true
		}
		if memory {
			return true
		}
		if status := db.Status(); status == StatusOpen || status == StatusSealed {
			if err := db.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		m.databases.Delete(key)
		return true
	})
	return firstErr
}

// OpenAll opens on this node every database the catalog lists in the system
// store: the system tenant's and every shared tenant's. An isolated tenant's
// databases are recorded in its home store and are opened on first access,
// once that home is reachable (GetOwnedIgnoringFence, ListForTenant). It
// issues nothing: shard IDs come from the replicated claimer alone, so there
// is no node-local counter to restore.
func (m *Manager) OpenAll(ctx context.Context) error {
	cat, err := m.catalog("open databases")
	if err != nil {
		return err
	}
	// Records written before the catalog would otherwise vanish without a
	// trace: the catalog does not hold them, so their databases would be
	// neither listed nor resolvable while their data stayed on disk.
	records, err := m.unmigratedRecords()
	if err != nil {
		return err
	}
	if len(records) > 0 {
		return &UnmigratedDatabasesError{Records: records}
	}
	metas, err := cat.List(ctx)
	if err != nil {
		return err
	}
	for _, meta := range metas {
		key := keyFor(meta.TenantID, meta.Name)
		// Another node holds it: that node opens it, and this one forwards.
		if _, held := m.ownerRefusal(key, meta); held {
			continue
		}
		if _, openErr := m.openRecord(ctx, key, meta); openErr != nil {
			m.logger.Warn("failed to open database",
				slog.String("tenant", meta.TenantID),
				slog.String("name", meta.Name),
				slog.String("error", openErr.Error()))
			// Continue opening other databases.
			continue
		}
	}
	// Namespaces of databases dropped here whose release failed, or never
	// ran because the node stopped mid-drop.
	m.retryNamespaceReleases(ctx)
	return nil
}

// unmigratedRecords returns, sorted, the path of every legacyMetaFile in a
// database directory under this node's data directory: the system tenant's
// databases/<name>/ and every tenant's databases/tenants.d/<tenant>/<name>/.
// A data directory that holds no databases yet has none.
func (m *Manager) unmigratedRecords() ([]string, error) {
	root := filepath.Join(m.dataDir, databasesDir)
	dirs, err := subdirs(root)
	if err != nil {
		return nil, err
	}
	var candidates []string
	for _, dir := range dirs {
		if filepath.Base(dir) != tenantDatabasesDir {
			candidates = append(candidates, dir)
			continue
		}
		tenants, err := subdirs(dir)
		if err != nil {
			return nil, err
		}
		for _, tenantDir := range tenants {
			names, err := subdirs(tenantDir)
			if err != nil {
				return nil, err
			}
			candidates = append(candidates, names...)
		}
	}
	var records []string
	for _, dir := range candidates {
		path := filepath.Join(dir, legacyMetaFile)
		_, err := os.Lstat(path)
		switch {
		case err == nil:
			records = append(records, path)
		case !errors.Is(err, os.ErrNotExist):
			return nil, &OpenError{Name: filepath.Base(dir), Err: err}
		}
	}
	sort.Strings(records)
	return records, nil
}

// subdirs returns the paths of the directories directly under dir, none when
// dir does not exist.
func subdirs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, &OpenError{Name: filepath.Base(dir), Err: err}
	}
	var dirs []string
	for _, entry := range entries {
		if entry.IsDir() {
			dirs = append(dirs, filepath.Join(dir, entry.Name()))
		}
	}
	return dirs, nil
}

// DataDir returns the root data directory for all databases.
func (m *Manager) DataDir() string {
	return m.dataDir
}

// barrierDataPathError returns the typed refusal for a per-database barrier
// on cfg, or nil when the barrier would wrap the store the database's data is
// served from. A database with no store of its own is refused with
// SharedStoreBarrierUnsupportedError; a database whose own store is not its
// data path (backend: raft) with BarrierOffDataPathError.
func barrierDataPathError(cfg DatabaseConfig) error {
	if !cfg.HasDedicatedStore() {
		return &SharedStoreBarrierUnsupportedError{Name: cfg.Name, Backend: cfg.Backend}
	}
	if !cfg.BarrierOnDataPath() {
		return &BarrierOffDataPathError{Name: cfg.Name, ServedBy: ServedByRaftGroup}
	}
	return nil
}

// dbDir returns the directory of tenantID's database name: a dedicated
// store's default data and the barrier metadata store. The system tenant's
// databases are directly under the databases directory; every other
// tenant's are under tenantDatabasesDir, in a directory named by the
// SHA-256 of the tenant ID, so a tenant ID is never a path element and two
// tenants' databases of one name never share a directory.
func (m *Manager) dbDir(tenantID, name string) string {
	return tenantScopedPath(filepath.Join(m.dataDir, databasesDir), tenantID, name)
}

// tenantScopedPath is where root keeps the entry for tenantID's database name:
// root/name for the system tenant, root/tenants.d/<sha256(tenant)>/name for any
// other. Two tenants' entries for one name are therefore never the same path,
// and the tenant ID, which may hold any character, never becomes a path
// segment of its own.
func tenantScopedPath(root, tenantID, name string) string {
	if tenantid.IsSystem(tenantID) {
		return filepath.Join(root, name)
	}
	sum := sha256.Sum256([]byte(tenantID))
	return filepath.Join(root, tenantDatabasesDir, hex.EncodeToString(sum[:]), name)
}

// openBarrierMetaBackend opens (creating if necessary) the dedicated
// backend that persists a database barrier's own key-wrapping metadata --
// its wrapped root key and epoch bookkeeping -- at dbDir/barrier. This is
// entirely separate from the database's data-plane backend (dataDir):
// mixing the two would let a List/Range over application data also
// enumerate the barrier's own bootstrap key material, and would tie the
// barrier's reachability to whatever (possibly remote/tenant-owned)
// DataDir the caller chose for application data. A lightweight file-backed
// store is used regardless of the database's own configured Backend type,
// since this metadata must persist across restarts even for an in-memory
// database.
func (m *Manager) openBarrierMetaBackend(dbDir, name string) (Backend, error) {
	dir := filepath.Join(dbDir, barrierMetaSubDir)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, &OpenError{Name: name, Err: err}
	}
	store, err := file.New(dir)
	if err != nil {
		return nil, &StorageCreateError{Name: name, Backend: "file", Err: err}
	}
	return NewStandaloneBackend(store), nil
}

// resolveDataDir canonicalizes dataDir to a cleaned absolute path and
// resolves symlinks along its longest existing ancestor, so a pre-planted
// symlink cannot be used to defeat validateDataDir's checks even though the
// directory itself may not exist yet (Create makes it afterward via
// os.MkdirAll).
func resolveDataDir(dataDir string) (string, error) {
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)

	dir := abs
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(dir)
		if err == nil {
			full := resolved
			for i := len(suffix) - 1; i >= 0; i-- {
				full = filepath.Join(full, suffix[i])
			}
			return filepath.Clean(full), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			// Reached the filesystem root without finding an existing
			// ancestor; nothing left to resolve.
			return abs, nil
		}
		suffix = append(suffix, filepath.Base(dir))
		dir = parent
	}
}

// pathContains reports whether candidate is equal to base or nested within
// it. Both arguments must already be cleaned, comparable paths (as returned
// by resolveDataDir).
// ownedRootConflict reports a *DataDirConflictError when resolved (the
// resolved data_dir or store root of the database self, called name) equals,
// contains or lies inside the store root of any OTHER registered database:
// its materialized binding root (DataRootOwner) or its data directory. A
// binding root is where Drop removes a database's store, so two databases
// whose roots nest would let one's drop delete the other's data.
func (m *Manager) ownedRootConflict(self dbKey, name, dataDir, resolved, adopted string) error {
	var conflict error
	m.databases.Range(func(key, value any) bool {
		other, _ := key.(dbKey)
		if other == self {
			return true
		}
		db, _ := value.(*Database)
		if db == nil {
			return true
		}
		roots := []string{db.DataDir()}
		if owner, ok := db.storeBackend().(DataRootOwner); ok {
			roots = append(roots, owner.DataRoot())
		}
		for _, r := range roots {
			if strings.TrimSpace(r) == "" {
				continue
			}
			otherRoot, err := resolveDataDir(r)
			if err != nil || adoptedSibling(adopted, otherRoot) {
				continue
			}
			if pathContains(resolved, otherRoot) || pathContains(otherRoot, resolved) {
				conflict = &DataDirConflictError{Name: name, DataDir: dataDir, With: conflictWith(self, other.tenant, other.name)}
				return false
			}
		}
		return true
	})
	return conflict
}

// backendRootConflict checks the store root a backend owns (DataRootOwner)
// against every other registered database's roots, the way validateDataDir
// checks an explicit data_dir: before a newly opened database is registered,
// and before Drop removes the root. A backend that owns no root passes.
func (m *Manager) backendRootConflict(self dbKey, name string, backend Backend) error {
	owner, ok := backend.(DataRootOwner)
	if !ok {
		return nil
	}
	root := owner.DataRoot()
	if strings.TrimSpace(root) == "" {
		return nil
	}
	resolved, err := resolveDataDir(root)
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: root, Err: err}
	}
	return m.ownedRootConflict(self, name, root, resolved, "")
}

// RecordRootResolver is implemented by a BackendFactory whose backends own a
// store directory of their own (DataRootOwner). RecordRoot names the
// directory Create would open for the database cfg describes, without
// opening it, so a database that is recorded in the catalog but not open on
// this node (OpenAll does not open every record) still has its root checked
// before a create claims it or a drop removes it. An empty root owns nothing
// on disk.
type RecordRootResolver interface {
	RecordRoot(cfg DatabaseConfig) (string, error)
}

// RecordBindingResolver is implemented by a BackendFactory that
// materializes some databases in a store of their own. RecordBinding is
// the binding Create would open for the database cfg describes, without
// opening it, or nil for a database it serves from the fallback store.
type RecordBindingResolver interface {
	RecordBinding(cfg DatabaseConfig) (*Binding, error)
}

// recordBindingDirs makes, through undo, the binding root of the store of
// its own cfg's database opens and the external write-ahead log directory
// beside it (BindingWALDirResolver), so a create that fails after the
// factory opened the store removes them. A factory that is no
// RecordBindingResolver, or a database it serves from the fallback store,
// makes nothing.
func (m *Manager) recordBindingDirs(undo *createUndo, cfg DatabaseConfig) error {
	resolver, ok := m.factory.(RecordBindingResolver)
	if !ok {
		return nil
	}
	b, err := resolver.RecordBinding(cfg)
	if err != nil {
		return err
	}
	if b == nil || b.DataRoot == "" {
		return nil
	}
	if err := m.makeStoreRoot(undo, m.dbDir(undo.tenantID, undo.name), b.DataRoot); err != nil {
		return &OpenError{Name: cfg.Name, Err: err}
	}
	if wr, ok := m.factory.(BindingWALDirResolver); ok {
		if walDir := wr.BindingWALDir(b); walDir != "" {
			if err := undo.mkdirAll(walDir); err != nil {
				return &OpenError{Name: cfg.Name, Err: err}
			}
		}
	}
	return nil
}

// prepareBindingRoot answers, at an open, the root a database materialized
// in a store of its own opens at (RecordBinding), as the create's
// makeStoreRoot does: a root whose record is a tombstone an earlier
// generation left is refused while it holds entries, and otherwise made
// generation's before the factory opens it (claimClearedRoot, review
// finding 3 of PR #2793, round 9). A root that is dataDir was answered
// with it (prepareStoreRoot); any other record is the factory's to check.
func (m *Manager) prepareBindingRoot(dbDir, dataDir string, cfg DatabaseConfig, generation uint64) error {
	resolver, ok := m.factory.(RecordBindingResolver)
	if !ok {
		return nil
	}
	b, err := resolver.RecordBinding(cfg)
	if err != nil {
		return err
	}
	if b == nil || strings.TrimSpace(b.DataRoot) == "" {
		return nil
	}
	root := filepath.Clean(b.DataRoot)
	if strings.TrimSpace(dataDir) != "" && root == filepath.Clean(dataDir) {
		return nil
	}
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	if !records[root].Cleared {
		return nil
	}
	return m.claimClearedRoot(dbDir, root, generation, mkdirStoreRoot)
}

// newDropRemnant stands in for the store of a database a drop fenced whose
// store no longer opens -- the drop crashed part way through removing it. The
// remnant names the store root and external directories the factory resolves
// for the record, so the retried drop removes what is left of them (honouring
// an adopted root's foreign entries); it serves no reads or writes. A factory
// that resolves no root for the record leaves the remnant root in place: it is
// reported, never guessed at.
func (m *Manager) newDropRemnant(cfg DatabaseConfig, openErr error) (Backend, error) {
	r := &dropRemnant{name: cfg.Name, tenantID: cfg.TenantID}
	if rr, ok := m.factory.(RecordRootResolver); ok {
		root, err := rr.RecordRoot(cfg)
		if err != nil {
			return nil, errors.Join(openErr, err)
		}
		r.root = root
	}
	if br, ok := m.factory.(RecordBindingResolver); ok {
		b, err := br.RecordBinding(cfg)
		if err != nil {
			return nil, errors.Join(openErr, err)
		}
		if wr, ok := m.factory.(BindingWALDirResolver); ok && b != nil {
			if walDir := wr.BindingWALDir(b); walDir != "" {
				r.external = []string{walDir}
			}
		}
	}
	m.logger.Warn("database: a dropped database's store does not open; it opens fenced so the drop can be retried",
		"database", cfg.Name, "tenant", cfg.TenantID, "root", r.root, "error", openErr)
	return r, nil
}

// dropRemnant is the Backend of a fenced database whose store no longer
// opens (newDropRemnant). Every operation fails with DroppingError.
type dropRemnant struct {
	name, tenantID string
	root           string
	external       []string
}

func (r *dropRemnant) fenced() error { return &DroppingError{Name: r.name, TenantID: r.tenantID} }

func (r *dropRemnant) Get(context.Context, []byte) ([]byte, error)       { return nil, r.fenced() }
func (r *dropRemnant) Put(context.Context, []byte, []byte) error         { return r.fenced() }
func (r *dropRemnant) Delete(context.Context, []byte) error              { return r.fenced() }
func (r *dropRemnant) DeleteRange(context.Context, []byte, []byte) error { return r.fenced() }
func (r *dropRemnant) List(context.Context, string) ([]string, error)    { return nil, r.fenced() }
func (r *dropRemnant) Range(context.Context, []byte, []byte, int) ([]KeyValue, error) {
	return nil, r.fenced()
}
func (r *dropRemnant) Batch(context.Context, []BatchOp) error { return r.fenced() }
func (r *dropRemnant) Close() error                           { return nil }

// DataRoot reports the store root the drop removes (DataRootOwner).
func (r *dropRemnant) DataRoot() string { return r.root }

// ExternalDirs reports the store's directories outside its root
// (ExternalDirOwner).
func (r *dropRemnant) ExternalDirs() []string { return r.external }

// BindingDescriber is implemented by a BackendFactory that can say what
// ResolveBinding decides for any database cfg describes, whether the
// factory materializes it in a store of its own or serves it from the
// fallback store. DescribeBinding opens nothing.
type BindingDescriber interface {
	DescribeBinding(cfg DatabaseConfig) (*Binding, error)
}

// describeBinding is the read-only binding block database info reports for
// meta: nil when the backend factory describes no bindings or the binding
// cannot be resolved. Info never fails over the block.
func (m *Manager) describeBinding(meta DatabaseMeta) *DatabaseBinding {
	describer, ok := m.factory.(BindingDescriber)
	if !ok {
		return nil
	}
	b, err := describer.DescribeBinding(configFromMeta(meta))
	if err != nil {
		m.logger.Debug("database binding not described",
			slog.String("tenant", meta.TenantID),
			slog.String("name", meta.Name),
			slog.String("error", err.Error()))
		return nil
	}
	if b.Kind == BindingRaft && b.Raft != nil && len(b.Raft.Nodes) == 0 {
		b.Raft.Nodes = m.raftReplicaNodes(meta.TenantID, meta.Name)
	}
	return b.Describe(meta.OwnerNode, meta.Generation)
}

// raftReplicaNodes names the replica nodes of tenantID/db's own Raft group
// through the installed reader, or none without one.
func (m *Manager) raftReplicaNodes(tenantID, db string) []string {
	nodes := m.raftReplicas.Load()
	if nodes == nil {
		return nil
	}
	return (*nodes)(tenantID, db)
}

// bindingNodesFor is the reader Info names a raft binding's replicas with,
// or nil for any other binding.
func (m *Manager) bindingNodesFor(meta DatabaseMeta, b *DatabaseBinding) func() []string {
	if b == nil || b.Kind != BindingRaft {
		return nil
	}
	tenantID, name := meta.TenantID, meta.Name
	return func() []string { return m.raftReplicaNodes(tenantID, name) }
}

// RaftReplicaNodes names the replica nodes of the Raft group a backend:
// raft database runs on, or none when it is not placed.
type RaftReplicaNodes func(tenantID, db string) []string

// SetRaftReplicaNodes installs the reader the binding block of a backend:
// raft database takes its replica nodes from (the replicated placement
// table on a raft-mode node). A nil reader removes it.
func (m *Manager) SetRaftReplicaNodes(nodes RaftReplicaNodes) {
	if nodes == nil {
		m.raftReplicas.Store(nil)
		return
	}
	m.raftReplicas.Store(&nodes)
}

// RecordBindings returns the binding of every catalog record (ListRecords)
// that the backend factory materializes in a store of its own, opened on
// this node or not. A factory that materializes nothing returns none. A
// record whose binding cannot be resolved fails the listing: a caller
// that rewrites every database's store must not miss one. Records being
// dropped are left out; an encryption migration lists them too
// (recordBindings with keepDropping).
func (m *Manager) RecordBindings(ctx context.Context) ([]*Binding, error) {
	return m.recordBindings(ctx, false, nil)
}

// recordBindings is RecordBindings; keepDropping also resolves the records
// whose drop has not finished.
func (m *Manager) recordBindings(ctx context.Context, keepDropping bool, scope func(DatabaseMeta) bool) ([]*Binding, error) {
	resolver, ok := m.factory.(RecordBindingResolver)
	if !ok {
		return nil, nil
	}
	metas, err := m.listRecords(ctx, keepDropping)
	if err != nil {
		return nil, err
	}
	var out []*Binding
	for _, meta := range metas {
		// A record out of the caller's scope is not resolved at all: its
		// paths are not this caller's to inspect, and a record that cannot
		// resolve here must not refuse a listing it is not part of.
		if scope != nil && !scope(meta) {
			continue
		}
		b, err := resolver.RecordBinding(configFromMeta(meta))
		if err != nil {
			return nil, &RecordRootUnresolvedError{Name: meta.Name, TenantID: meta.TenantID, With: meta.Name, Err: err}
		}
		if b != nil {
			out = append(out, b)
		}
	}
	return out, nil
}

// RecordRootUnresolvedError is returned when the store root of a recorded
// database -- TenantID's With -- cannot be resolved while Name's root is
// checked against it. The check fails closed: the create is refused, and a
// drop removes nothing.
type RecordRootUnresolvedError struct {
	Name     string
	TenantID string
	With     string
	Err      error
}

func (e *RecordRootUnresolvedError) Error() string {
	if e.With == "" {
		return fmt.Sprintf("database %q: the catalog records' store roots cannot be checked: %v", e.Name, e.Err)
	}
	return fmt.Sprintf("database %q: the store root of database %q (tenant %q) cannot be resolved: %v", e.Name, e.With, e.TenantID, e.Err)
}

func (e *RecordRootUnresolvedError) Unwrap() error { return e.Err }

// configFromMeta is the DatabaseConfig a catalog record opens with.
func configFromMeta(meta DatabaseMeta) DatabaseConfig {
	mode := meta.Mode
	if mode == "" {
		mode = ModeEmbedded
	}
	return DatabaseConfig{
		TenantID:       meta.TenantID,
		Name:           meta.Name,
		Backend:        meta.Backend,
		Protocol:       meta.Protocol,
		DataDir:        meta.DataDir,
		DataDirDefault: meta.DataDirDefault,
		Mode:           mode,
		StorageCodec:   meta.StorageCodec,
		Replicas:       meta.Replicas,
		DedicatedWAL:   meta.DedicatedWAL,
		Raft:           meta.Raft,
		Barrier:        meta.Barrier,
		Connection:     meta.Connection,
		SQL:            meta.SQL,
		Objstore:       meta.Objstore,
		Incarnation:    meta.Incarnation,
	}
}

// recordRootConflict checks root -- a data_dir being created or a store root
// being created or removed -- against the roots of every OTHER database in
// the catalog, of every tenant, whether or not this node has it open: its
// explicit data_dir and the store root the factory resolves for it
// (RecordRootResolver), the way the open path would. A root that equals,
// contains or lies inside one of them is a *DataDirConflictError. A root
// that cannot be resolved, or a catalog that cannot be listed, fails closed
// with *RecordRootUnresolvedError. An empty root owns nothing and passes.
func (m *Manager) recordRootConflict(ctx context.Context, self dbKey, name, root string) error {
	return m.recordRootConflictBeside(ctx, self, name, root, "")
}

// recordRootConflictBeside is recordRootConflict; a non-empty adopted is the
// resolved directory root is when it is the create's adopted directory, and
// a record whose root was adopted in it too is its sibling (validateRoot).
func (m *Manager) recordRootConflictBeside(ctx context.Context, self dbKey, name, root, adopted string) error {
	if strings.TrimSpace(root) == "" {
		return nil
	}
	resolved, err := resolveDataDir(root)
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: root, Err: err}
	}
	if adopted != "" {
		adopted = resolved
	}
	cat, err := m.catalog("check store roots")
	if err != nil {
		return err
	}
	// Every tenant's records, an isolated tenant's in its home store
	// included, opened on this node or not: List sees the system store only.
	// A sealed tenant's roots come from its root claims in the system
	// store, so a sealed tenant neither blocks this check nor escapes it.
	var metas []DatabaseMeta
	if roots, ok := cat.(RootListingCatalog); ok {
		metas, err = roots.ListRoots(ctx)
	} else if all, ok := cat.(AllTenantsCatalog); ok {
		metas, err = all.ListAll(ctx)
	} else {
		metas, err = cat.List(ctx)
	}
	if err != nil {
		return &RecordRootUnresolvedError{Name: name, Err: m.foreignCatalogErr(self, err)}
	}
	resolver, _ := m.factory.(RecordRootResolver)
	for _, meta := range metas {
		if keyFor(meta.TenantID, meta.Name) == self {
			continue
		}
		roots := []string{meta.DataDir}
		if resolver != nil {
			r, rerr := resolver.RecordRoot(configFromMeta(meta))
			if rerr != nil {
				return &RecordRootUnresolvedError{Name: name, TenantID: meta.TenantID, With: conflictWith(self, meta.TenantID, meta.Name), Err: m.foreignRootErr(self, meta.TenantID, rerr)}
			}
			roots = append(roots, r)
		}
		for _, r := range roots {
			if strings.TrimSpace(r) == "" {
				continue
			}
			otherRoot, rerr := resolveDataDir(r)
			if rerr != nil {
				return &RecordRootUnresolvedError{Name: name, TenantID: meta.TenantID, With: conflictWith(self, meta.TenantID, meta.Name), Err: m.foreignRootErr(self, meta.TenantID, rerr)}
			}
			if adoptedSibling(adopted, otherRoot) {
				continue
			}
			if pathContains(resolved, otherRoot) || pathContains(otherRoot, resolved) {
				return &DataDirConflictError{Name: name, DataDir: root, With: conflictWith(self, meta.TenantID, meta.Name)}
			}
		}
	}
	// No database may claim a root under another tenant's tenants/<id>/
	// subtree, whether or not a record of that tenant is listed: a drop of
	// a database that owns its root removes it.
	return m.foreignTenantRootConflict(self, name, root, resolved)
}

// conflictWith is what a refusal of self's root calls the database it
// collides with: its name within self's own tenant, and only its tenant for
// any other, whose database names are not self's to learn. A root read from
// a sealed tenant's claims has no name at all (RootClaimKeyPrefix).
func conflictWith(self dbKey, tenantID, name string) string {
	if tenantid.Normalize(tenantID) == tenantid.Normalize(self.tenant) {
		return name
	}
	return "tenant " + tenantid.Normalize(tenantID)
}

// foreignRecordError is a failure to read or resolve a record of another
// tenant, whose text would name that tenant's database or its directory. It
// unwraps to the cause, which the node logs.
type foreignRecordError struct{ Err error }

func (e *foreignRecordError) Error() string {
	return "a database record of another tenant cannot be checked"
}

func (e *foreignRecordError) Unwrap() error { return e.Err }

// foreignRootErr returns err, met on a record of tenantID while self's root
// is checked: as it is within self's own tenant, and otherwise logged and
// withheld from self's caller (foreignRecordError).
func (m *Manager) foreignRootErr(self dbKey, tenantID string, err error) error {
	if tenantid.Normalize(tenantID) == tenantid.Normalize(self.tenant) {
		return err
	}
	m.logger.Error("a database record of another tenant failed a store root check",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("error", err.Error()))
	return &foreignRecordError{Err: err}
}

// foreignCatalogErr is foreignRootErr for err, a failed listing of every
// tenant's records: one that names a record key of another tenant is
// withheld.
func (m *Manager) foreignCatalogErr(self dbKey, err error) error {
	var keys []string
	var read *CatalogReadError
	for cause := err; errors.As(cause, &read); cause = read.Err {
		keys = append(keys, read.Key)
	}
	var write *CatalogWriteError
	for cause := err; errors.As(cause, &write); cause = write.Err {
		keys = append(keys, write.Key)
	}
	for _, key := range keys {
		for _, prefix := range []string{CatalogKeyPrefix, catalogRevisionPrefix, catalogGenerationPrefix, catalogExtensionPrefix} {
			record, ok := strings.CutPrefix(key, prefix)
			if !ok {
				continue
			}
			if owner, _, named := strings.Cut(record, "/"); named {
				return m.foreignRootErr(self, owner, err)
			}
		}
	}
	return err
}

// foreignTenantRootConflict refuses resolved, the root name claims, when it
// lies under another tenant's <dataDir>/tenants/<id>/ subtree: the default
// home of that tenant's stores, which a record listing may not show (an
// isolated tenant's records are in its home store, sealed or not opened
// here).
func (m *Manager) foreignTenantRootConflict(self dbKey, name, root, resolved string) error {
	if strings.TrimSpace(m.dataDir) == "" {
		return nil
	}
	tenantsDir, err := resolveDataDir(filepath.Join(m.dataDir, "tenants"))
	if err != nil {
		return &RecordRootUnresolvedError{Name: name, Err: err}
	}
	rel, err := filepath.Rel(tenantsDir, resolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil
	}
	owner := strings.SplitN(rel, string(filepath.Separator), 2)[0]
	if tenantid.Normalize(owner) == tenantid.Normalize(self.tenant) {
		return nil
	}
	return &DataDirConflictError{Name: name, DataDir: root, With: "tenant " + owner}
}

// ownedRecordRootConflict is recordRootConflict for the store root backend
// owns (DataRootOwner); a backend that owns none passes.
func (m *Manager) ownedRecordRootConflict(ctx context.Context, self dbKey, name string, backend Backend) error {
	owner, ok := backend.(DataRootOwner)
	if !ok {
		return nil
	}
	return m.recordRootConflict(ctx, self, name, owner.DataRoot())
}

func pathContains(base, candidate string) bool {
	if base == candidate {
		return true
	}
	rel, err := filepath.Rel(base, candidate)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// createRootsFor returns the canonical data roots a create of cfg claims:
// its catalog directory, its data directory (the explicit data_dir or the
// default under the catalog directory) and the root the factory resolves
// for it. A root the factory cannot resolve is left to create's own check,
// which returns that error.
func (m *Manager) createRootsFor(cfg DatabaseConfig) ([]string, error) {
	dbDir := m.dbDir(cfg.TenantID, cfg.Name)
	candidates := []string{dbDir, filepath.Join(dbDir, dataSubDir)}
	if strings.TrimSpace(cfg.DataDir) != "" {
		candidates = append(candidates, cfg.DataDir)
	}
	if resolver, ok := m.factory.(RecordRootResolver); ok {
		if root, err := resolver.RecordRoot(cfg); err == nil && strings.TrimSpace(root) != "" {
			candidates = append(candidates, root)
		}
	}
	roots := make([]string, 0, len(candidates))
	for _, c := range candidates {
		resolved, err := resolveDataDir(c)
		if err != nil {
			return nil, &InvalidDataDirError{Name: cfg.Name, DataDir: c, Err: err}
		}
		roots = append(roots, resolved)
	}
	return roots, nil
}

// reserveCreateRoots reserves cfg's data roots for the whole create,
// rollback included: a create of another name whose root equals, contains
// or is contained by a held root is refused with *DataDirConflictError
// until release runs. A create of the same name is admitted here; the name
// claim (tryClaim) serializes it.
func (m *Manager) reserveCreateRoots(cfg DatabaseConfig) (release func(), err error) {
	roots, err := m.createRootsFor(cfg)
	if err != nil {
		return nil, err
	}
	key := keyFor(cfg.TenantID, cfg.Name)
	m.createRootsMu.Lock()
	defer m.createRootsMu.Unlock()
	for held := range m.createRoots {
		if held.key == key {
			continue
		}
		for _, h := range held.roots {
			for _, r := range roots {
				if pathContains(h, r) || pathContains(r, h) {
					dataDir := cfg.DataDir
					if dataDir == "" {
						dataDir = r
					}
					return nil, &DataDirConflictError{Name: cfg.Name, DataDir: dataDir, With: conflictWith(key, held.key.tenant, held.key.name)}
				}
			}
		}
	}
	res := &createRootReservation{key: key, roots: roots}
	if m.createRoots == nil {
		m.createRoots = make(map[*createRootReservation]struct{})
	}
	m.createRoots[res] = struct{}{}
	return func() {
		m.createRootsMu.Lock()
		delete(m.createRoots, res)
		m.createRootsMu.Unlock()
	}, nil
}

// heldByOtherCreate reports whether dir is, or holds, a root reserved by an
// in-flight create of a name other than self.
func (m *Manager) heldByOtherCreate(self dbKey, dir string) bool {
	resolved, err := resolveDataDir(dir)
	if err != nil {
		return true
	}
	m.createRootsMu.Lock()
	defer m.createRootsMu.Unlock()
	for held := range m.createRoots {
		if held.key == self {
			continue
		}
		for _, h := range held.roots {
			if pathContains(resolved, h) {
				return true
			}
		}
	}
	return false
}

// ownedByAnother reports whether removing dir would remove a store another
// database owns: a root an in-flight create of another name holds, another
// registered database's catalog or data directory, or a root another
// catalog record names. A failed create's rollback keeps such a directory,
// and one whose ownership could not be established: any failure of the
// check reports it owned.
func (m *Manager) ownedByAnother(ctx context.Context, self dbKey, dir string) bool {
	if m.heldByOtherCreate(self, dir) {
		return true
	}
	resolved, err := resolveDataDir(dir)
	if err != nil {
		return true
	}
	owned := false
	m.databases.Range(func(key, value any) bool {
		other, _ := key.(dbKey)
		if other == self {
			return true
		}
		db := value.(*Database) //nolint:errcheck // type assertion on a value this container only ever holds
		for _, r := range []string{m.dbDir(other.tenant, other.name), db.DataDir()} {
			if otherRoot, rerr := resolveDataDir(r); rerr == nil && pathContains(resolved, otherRoot) {
				owned = true
				return false
			}
		}
		return true
	})
	if owned {
		return true
	}
	// A check that did not complete (an unreadable catalog, an ended
	// context, a record whose root cannot be resolved) has not shown the
	// directory is this create's alone: it is kept.
	return m.recordRootConflict(ctx, self, self.name, dir) != nil
}

// validateDataDir enforces that a caller-supplied per-database DataDir
// cannot be used to escape into another database's storage, the manager's
// own reserved subtrees, or the manager's shared catalog root. An empty
// dataDir is always valid; it selects the package-computed default path
// under the manager's own catalog directory.
//
// This is deliberately NOT restricted to paths nested under the manager's
// own data root: legitimate per-tenant DataRoots (IsolationVolume /
// IsolationRaft) are allocated from an independent volume pool and may live
// entirely outside it (see pkg/tenant.TenantInfo.DataRoot), and are
// computed server-side rather than taken from caller input. What IS always
// enforced, regardless of where the resolved path lives, is that it cannot
// collide with -- or reach into -- storage the manager or another database
// already owns.
func (m *Manager) validateDataDir(tenantID, name, dataDir string) error {
	return m.validateRoot(tenantID, name, dataDir, "")
}

// validateRoot is validateDataDir. A non-empty adopted names the resolved
// directory dataDir is when it is the adopted directory of the create's store
// root (resolveAdoptedRoot): another database's store root adopted in that
// same directory is a sibling, not a conflict, since each drop removes only
// its own root inside it (invariant D1, docs/plans/923.md). Every other
// check holds for the adopted directory as for a root.
func (m *Manager) validateRoot(tenantID, name, dataDir, adopted string) error {
	if strings.TrimSpace(dataDir) == "" {
		return nil
	}
	resolved, err := resolveDataDir(dataDir)
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
	}
	root, err := resolveDataDir(m.dataDir)
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
	}

	// Never equal to, inside or above another registered database's store
	// root, its materialized binding root included (the root Drop removes).
	if adopted != "" {
		adopted = resolved
	}
	if err := m.ownedRootConflict(keyFor(tenantID, name), name, dataDir, resolved, adopted); err != nil {
		return err
	}

	if err := m.reservedPathConflict(name, dataDir, resolved, root); err != nil {
		return err
	}
	// Never a tenant's home, an ancestor of one, or inside another
	// tenant's home, whether or not that tenant has databases.
	if err := m.tenantHomeConflict(tenantID, name, dataDir, resolved); err != nil {
		return err
	}

	// Never inside -- or the parent of -- this database's own catalog
	// directory (the barrier metadata store): a DataDir reaching into dbDir
	// would let application data collide with barrier bootstrap key
	// material.
	ownDBDir, err := resolveDataDir(m.dbDir(tenantID, name))
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
	}
	if pathContains(resolved, ownDBDir) || pathContains(ownDBDir, resolved) {
		return &DataDirReservedPathError{Name: name, DataDir: dataDir, Reserved: ownDBDir}
	}

	// Never collide -- by equality, ancestry, or descendance -- with any
	// OTHER already-registered database's own catalog directory or data
	// directory.
	var conflict error
	m.databases.Range(func(key, value any) bool {
		other, _ := key.(dbKey)
		if other == keyFor(tenantID, name) {
			return true
		}
		otherName := other.name
		db := mustDatabase(value)

		if otherDBDir, derr := resolveDataDir(m.dbDir(other.tenant, otherName)); derr == nil {
			if pathContains(resolved, otherDBDir) || pathContains(otherDBDir, resolved) {
				conflict = &DataDirConflictError{Name: name, DataDir: dataDir, With: conflictWith(keyFor(tenantID, name), other.tenant, otherName)}
				return false
			}
		}
		if otherDataDir, derr := resolveDataDir(db.DataDir()); derr == nil && !adoptedSibling(adopted, otherDataDir) {
			if pathContains(resolved, otherDataDir) || pathContains(otherDataDir, resolved) {
				conflict = &DataDirConflictError{Name: name, DataDir: dataDir, With: conflictWith(keyFor(tenantID, name), other.tenant, otherName)}
				return false
			}
		}
		// Nor with the trees another database's local object store occupies.
		for _, otherRoot := range objstoreLocalRoots(db.Config().Objstore, other.tenant, otherName) {
			if r, derr := resolveDataDir(otherRoot); derr == nil {
				if pathContains(resolved, r) || pathContains(r, resolved) {
					conflict = &DataDirConflictError{Name: name, DataDir: dataDir, With: conflictWith(keyFor(tenantID, name), other.tenant, otherName)}
					return false
				}
			}
		}
		return true
	})
	return conflict
}

// reservedPathConflict refuses a resolved path that overlaps a node store:
// the manager's data root or an ancestor of it, the shared catalog
// directory, a node-internal reserved subtree (reservedDataSubdirs, the
// control-plane engine stores included) in either nesting direction, or a
// store the backend factory reports outside the root (ReservedRootsReporter).
// root is the resolved manager data root.
func (m *Manager) reservedPathConflict(name, dataDir, resolved, root string) error {
	// Never the manager's own data root, and never an ancestor of it: both
	// would fold every other database's barrier metadata and default
	// storage inside this one database's view.
	if pathContains(resolved, root) {
		return &DataDirReservedPathError{Name: name, DataDir: dataDir, Reserved: root}
	}

	// Never the shared catalog directory itself. The catalog and every
	// built-in reserved subtree are resolved as the requested directory is,
	// so a symlinked node store (root/pebble -> /mnt/control) is compared
	// at its target, not at its link.
	catalog, err := resolveDataDir(filepath.Join(root, databasesDir))
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
	}
	if resolved == catalog {
		return &DataDirReservedPathError{Name: name, DataDir: dataDir, Reserved: catalog}
	}

	reserved := make([]string, 0, len(reservedDataSubdirs))
	for _, sub := range reservedDataSubdirs {
		rp, err := resolveDataDir(filepath.Join(root, sub))
		if err != nil {
			return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
		}
		reserved = append(reserved, rp)
	}
	if r, ok := m.factory.(ReservedRootsReporter); ok {
		roots, err := r.ReservedRoots()
		if err != nil {
			// A node store whose location cannot be resolved cannot be
			// protected: refuse the data directory rather than risk it.
			return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
		}
		for _, p := range roots {
			if strings.TrimSpace(p) == "" {
				continue
			}
			rp, err := resolveDataDir(p)
			if err != nil {
				return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
			}
			reserved = append(reserved, rp)
		}
	}
	for _, rp := range reserved {
		if pathContains(rp, resolved) || pathContains(resolved, rp) {
			return &DataDirReservedPathError{Name: name, DataDir: dataDir, Reserved: rp}
		}
	}
	return nil
}

// removableRoot refuses to remove a database's owned store root that
// overlaps a node store (reservedPathConflict): a record written before a
// reservation existed must not take the control plane with it on drop.
func (m *Manager) removableRoot(tenantID, name, dataRoot string) error {
	resolved, err := resolveDataDir(dataRoot)
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataRoot, Err: err}
	}
	root, err := resolveDataDir(m.dataDir)
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataRoot, Err: err}
	}
	if err := m.reservedPathConflict(name, dataRoot, resolved, root); err != nil {
		return err
	}
	return m.tenantHomeConflict(tenantID, name, dataRoot, resolved)
}

// tenantHomeConflict refuses a data directory that equals or contains any
// tenant's home on this node, or lies inside the home of a tenant other than
// tenantID. The homes come from the backend factory (TenantHomeRootsReporter)
// on every call, so a tenant created since -- with no databases, sealed or
// not -- is protected at create and again at the removal of a drop. A home
// list that cannot be read refuses the directory.
func (m *Manager) tenantHomeConflict(tenantID, name, dataDir, resolved string) error {
	r, ok := m.factory.(TenantHomeRootsReporter)
	if !ok {
		return nil
	}
	homes, err := r.TenantHomeRoots()
	if err != nil {
		return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
	}
	self := tenantid.Normalize(tenantID)
	for _, h := range homes {
		if strings.TrimSpace(h.Root) == "" {
			continue
		}
		home, err := resolveDataDir(h.Root)
		if err != nil {
			return &InvalidDataDirError{Name: name, DataDir: dataDir, Err: err}
		}
		if pathContains(resolved, home) {
			return &DataDirReservedPathError{Name: name, DataDir: dataDir, Reserved: home}
		}
		if tenantid.Normalize(h.TenantID) != self && pathContains(home, resolved) {
			return &DataDirReservedPathError{Name: name, DataDir: dataDir, Reserved: home}
		}
	}
	return nil
}

// writeFileAtomic writes data to dir/name through a temp-file, fsync, rename
// sequence, so a crash mid-write never leaves the file truncated and two
// writers settle on "the later rename wins" rather than an interleaved file.
func writeFileAtomic(dir, name string, data []byte) error {
	path := filepath.Join(dir, name)
	tmp, err := os.CreateTemp(dir, "."+name+"-*.tmp")
	if err != nil {
		return &MetaWriteError{Path: path, Err: err}
	}
	tmpPath := tmp.Name()
	// Any return before the rename below must not leave the temp file
	// behind; the rename itself removes tmpPath by moving it onto path, so
	// this is a no-op on the success path (os.Remove on an already-renamed
	// path fails harmlessly and is discarded).
	defer func() { _ = os.Remove(tmpPath) }()

	// os.CreateTemp already creates tmp with mode 0o600 (before umask), the
	// permissions these files need, so there is nothing left to tighten.
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return &MetaWriteError{Path: path, Err: err}
	}
	// Synced through fsync.File, the seam a power-loss test records, so the
	// data the rename commits is a sync boundary like the rename itself.
	if err := fsync.File(tmp); err != nil {
		_ = tmp.Close()
		return &MetaWriteError{Path: path, Err: err}
	}
	if err := tmp.Close(); err != nil {
		return &MetaWriteError{Path: path, Err: err}
	}
	// The rename is the commit point, and it is durable only once dir is
	// fsynced: a write a caller acts on (an adopted root's record that a
	// drop later relies on) must not come back missing after a power loss.
	if err := fsync.Rename(tmpPath, path); err != nil {
		return &MetaWriteError{Path: path, Err: err}
	}
	return nil
}
