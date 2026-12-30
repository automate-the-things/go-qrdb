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

package lifecycle

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/util/filelock"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// local.go is the canonical raft-free storage/engine composition shared by
// every LocalBackend composition root: the qrdbd daemon's mode:standalone
// branch, sdk/go/node.NewStandaloneNode, and the SDK's embedded transport.
// Keeping it here (the same package that composes the service graph over
// the resulting engine) prevents the three roots from drifting.

// The directories under a node's data dir its local stores live in.
const (
	// fileStoreDir holds the file backend's store.
	fileStoreDir = "file"
	// pebbleStoreDir holds the pebble backend's store.
	pebbleStoreDir = "pebble"
	// objstoreLocalDir is the local object store provider's default path,
	// the remote the objstore backend's SSTables live in.
	objstoreLocalDir = "objstore"
	// VectorDir holds the vector store BuildServices opens beside the
	// primary engine's store.
	VectorDir = "vector"
)

// LocalStorageDirs returns the names of every directory under a node's data
// dir a local store of this package writes: each backend's store (with the
// objstore backend's local Pebble state and object cache), the vector store
// and the tenants' home stores. A non-empty one means the data dir already
// holds node state.
func LocalStorageDirs() []string {
	return []string{pebbleStoreDir, fileStoreDir, objstoreLocalDir, objstoreLSMDir, objstoreLSMCacheDir, VectorDir, localHomesDir}
}

// NewLocalStorage creates the node-local storage backend for a raft-free
// composition and returns its storage interface. No raw Pebble handle leaves the store:
// every read and write goes through the store's seal gate. enc is the at-rest encryption every on-disk backend writes
// through: the pebble backend installs its file system and the file backend
// does its record I/O through it, so both are encrypted under the same
// barrier by the same mechanism (the seal barrier's encfs). The objstore
// backend is the Pebble engine with its SSTables in the configured bucket
// and its WAL and MANIFEST under <dataDir>/objstore-lsm (object-storage-lsm):
// when enc is on, the local files go through the same encfs and every
// SSTable object is encrypted under the same barrier. A nil or disabled enc
// leaves them plaintext; the memory backend holds nothing on disk and
// ignores it. storageCfg is the node's storage configuration: the objstore
// backend reads its Objstore section, and the pebble and objstore backends
// take their block cache size, WAL directory and open-file limit from
// CacheSize, WALDir and MaxOpenFiles, a zero value keeping
// pebbleStorage.DefaultConfig's.
//
// Before it creates anything, the lock file included, NewLocalStorage runs
// read-only checks and refuses: a persistent backend with no data directory;
// a path the backend writes that is, or lies inside, another backend's store
// root under dataDir (storage.wal_dir for pebble and objstore, and the local
// object-store provider's settings.path for objstore), compared with existing
// symlink ancestors resolved; and a data directory that already holds a node
// store of another backend (*StoreBackendMismatchError, CheckNodeStoreBackend).
// A refused open leaves the directory as it was. It then takes the data
// directory's node store lock, checks the store roots again under it, and
// opens, so of two concurrent first opens of different backends exactly one
// creates its store. The lock file holds no data and names no backend, so it
// is not a store marker.
func NewLocalStorage(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error) {
	return newLocalStorage(backendType, dataDir, enc, storageCfg)
}

// newLocalStorage is NewLocalStorage with options for the Pebble store of a
// pebble backend.
func newLocalStorage(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig, opts ...pebbleStorage.Option) (storage.Storage, error) {
	switch backendType {
	case database.BackendMemory, database.BackendFile, database.BackendObjstore, database.BackendPebble:
	default:
		return nil, &UnsupportedLocalBackendError{Backend: backendType}
	}
	if dataDir == "" {
		if backendType != database.BackendMemory {
			return nil, &LocalStorageError{Backend: backendType, Err: &nodestore.NoDataDirError{Backend: backendType}}
		}
		return openLocalBackend(backendType, dataDir, enc, storageCfg, opts...)
	}
	for _, p := range localStorePaths(backendType, dataDir, storageCfg) {
		if err := nodestore.CheckPath(dataDir, backendType, p.setting, p.path); err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
	}
	if err := CheckNodeStoreBackend(dataDir, backendType); err != nil {
		return nil, err
	}
	// A sealed objstore open is refused before anything is created: the
	// refusal leaves a fresh path absent and reports the sealed barrier,
	// not a lock-creation error, on a read-only path.
	if backendType == database.BackendObjstore && enc.Enabled() && enc.Barrier().IsSealed() {
		return nil, &LocalStorageError{Backend: backendType, Err: &ObjstoreBarrierSealedError{}}
	}
	if err := mkdirAllDurable(dataDir); err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	lock, err := filelock.Open(filepath.Join(dataDir, nodestore.LockName))
	if err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	defer func() { _ = lock.Close() }()
	if err := lock.Lock(); err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	if err := CheckNodeStoreBackend(dataDir, backendType); err != nil {
		return nil, err
	}
	return openLocalBackend(backendType, dataDir, enc, storageCfg, opts...)
}

// mkdirAllDurable creates dir and every missing parent with mode 0o700 and
// fsyncs the parent of each component it creates, so a data path created
// by the first open survives a power loss once a write under it is
// acknowledged. It keeps the file engine's mkdirAllDurable contract: the
// engine stops recursing at an existing dataDir, so the ancestors this
// call creates are durable only if this call syncs them. An existing dir
// has its parent synced too, so a caller that lost the creation race
// returns only once the entry is durable.
func mkdirAllDurable(dir string) error {
	dir = filepath.Clean(dir)
	info, err := os.Stat(dir)
	switch {
	case err == nil:
		if !info.IsDir() {
			return &os.PathError{Op: "mkdir", Path: dir, Err: syscall.ENOTDIR}
		}
		// An existing directory's entry was synced when this function
		// created it; syncing its parent again on every open would need
		// read access to that parent, which a reopen never needed.
		return nil
	case !os.IsNotExist(err):
		return err
	}
	if parent := filepath.Dir(dir); parent != dir {
		if err := mkdirAllDurable(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	return fsync.Dir(filepath.Dir(dir))
}

// localStorePath is a configured path a backend writes its files to.
type localStorePath struct {
	setting string
	path    string
}

// localStorePaths lists the configured paths outside its own root that
// backendType writes to under dataDir: pebble's and objstore's WAL directory,
// and the local object-store provider's bucket. Each must stay out of every
// other backend's store root, or the next boot would find a store of that
// backend there and refuse its own.
func localStorePaths(backendType database.BackendType, dataDir string, storageCfg qrdbconfig.StorageConfig) []localStorePath {
	switch backendType {
	case database.BackendPebble:
		return []localStorePath{{setting: "storage.wal_dir", path: storageCfg.WALDir}}
	case database.BackendObjstore:
		paths := []localStorePath{{setting: "storage.wal_dir", path: storageCfg.WALDir}}
		if provider, settings := resolveObjstoreSettings(storageCfg.Objstore, dataDir); provider == "local" {
			paths = append(paths, localStorePath{setting: "storage.objstore.settings.path", path: settings["path"]})
		}
		return paths
	default:
		return nil
	}
}

// openLocalBackend opens backendType's node store under dataDir. Only
// NewLocalStorage calls it, after its checks.
func openLocalBackend(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig, opts ...pebbleStorage.Option) (storage.Storage, error) {
	switch backendType {
	case database.BackendMemory:
		return memory.NewStorage(), nil

	case database.BackendFile:
		stg, err := file.New(filepath.Join(dataDir, fileStoreDir), file.WithEncryptor(enc))
		if err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
		return stg, nil

	case database.BackendObjstore:
		stg, err := newObjstoreLSMStorage(dataDir, enc, storageCfg)
		if err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
		return stg, nil

	case database.BackendPebble:
		cfg := localPebbleConfig(filepath.Join(dataDir, pebbleStoreDir), enc, storageCfg)
		stg, err := pebbleStorage.New(cfg, opts...)
		if err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
		return stg, nil

	default:
		return nil, &UnsupportedLocalBackendError{Backend: backendType}
	}
}

// NodeStoreBackend names the objstore node store's backend, which its type
// (a Pebble store over a bucket) does not (nodestore.BackendOf).
func (s *objstoreLSMStorage) NodeStoreBackend() database.BackendType {
	return database.BackendObjstore
}

// CheckNodeStoreBackend refuses to serve the configured backend's node store
// over a data directory that already holds a node store of another backend.
// It reads the node store roots under dataDir (<dataDir>/pebble, /file,
// /objstore-lsm, and /objstore, the local object-store provider's default
// bucket): a root that exists and is not empty is a store; an absent or empty
// root is not. When a root of a backend other than configured holds a store,
// it returns *StoreBackendMismatchError. The memory backend refuses too: a
// memory store is a fresh store. An empty dataDir holds no store. It only
// reads: it writes no marker, migrates nothing and deletes nothing. A root it
// cannot read is returned as *LocalStorageError. Per-database store roots are
// not node stores and are not inspected.
func CheckNodeStoreBackend(dataDir string, configured database.BackendType) error {
	found, held, err := nodestore.FindOther(dataDir, configured)
	if err != nil {
		return &LocalStorageError{Backend: configured, Err: err}
	}
	if held {
		return &StoreBackendMismatchError{DataDir: dataDir, Found: found, Configured: configured}
	}
	return nil
}

// localPebbleConfig is the Pebble configuration of a node-local Pebble store
// in dir: the storage section's cache size, open-file limit and WAL directory,
// and the at-rest encrypting VFS when the barrier is on. The pebble backend
// and the objstore LSM opener (its local WAL and MANIFEST) share it.
func localPebbleConfig(dir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) *pebbleStorage.Config {
	cfg := pebbleStorage.DefaultConfig(dir)
	if storageCfg.CacheSize > 0 {
		cfg.CacheSize = storageCfg.CacheSize
	}
	if storageCfg.MaxOpenFiles > 0 {
		cfg.MaxOpenFiles = storageCfg.MaxOpenFiles
	}
	cfg.WALDir = storageCfg.WALDir
	if enc.Enabled() {
		cfg.FS = pebbleStorage.WrapVFS(nil, enc.Wrap)
	}
	return cfg
}

// resolveObjstoreSettings derives the go-objstore provider and settings for
// an objstore-backed node. An empty provider defaults to "local"; for the
// local provider an empty "path" is rooted at <dataDir>/objstore so the
// backend works out of the box. The caller's settings map is never mutated.
func resolveObjstoreSettings(objCfg qrdbconfig.ObjstoreConfig, dataDir string) (string, map[string]string) {
	provider := objCfg.Provider
	if provider == "" {
		provider = "local"
	}
	settings := make(map[string]string, len(objCfg.Settings)+1)
	for k, v := range objCfg.Settings {
		settings[k] = v
	}
	if provider == "local" && settings["path"] == "" {
		settings["path"] = filepath.Join(dataDir, objstoreLocalDir)
	}
	return provider, settings
}

// NewLocalEngine creates the store engine for a raft-free composition. Every
// backend -- memory, file, pebble and objstore alike -- composes the
// MVCC-capable engine: secondary indexes and time series are storage-backed
// (pkg/index.StoragePebbleIndex, pkg/timeseries.Storage), so they work
// identically over any storage.Storage and their writes land in the same
// apply batch as the rest of the entry's effect. The plain KV engine
// (pkg/engine/kv_engine.go) is no longer composed here.
//
// hub is the node's watch hub and MUST be the same instance handed to
// Infra.WatchHub: the engine is the only publisher of change events, so an
// engine built without the hub leaves the WatchService subscribed to a hub
// nothing ever writes to — watches then "work" but never deliver.
//
// lr is the node's lessor and MUST be the same instance the composer runs the
// expiry sweeper over (lease.Lessor.RunExpiry, see StartLocalLeaseExpiry):
// the engine rebuilds the durable leases into it on open, and an engine whose
// lessor nothing sweeps grants leases whose keys are never deleted.
//
// LocalEngineKeepsLeases reports whether the engine NewLocalEngine composes
// for backendType keeps leases. Every backend now composes the MVCC-capable
// engine, which always does; the predicate stays so the composers that gate
// lease-backed features on it -- the volume-pool health Reporter among them --
// do not need their own copy of this reasoning.
func LocalEngineKeepsLeases(_ database.BackendType) bool {
	return true
}

// The MVCC engine also always gets a fresh log registry, vlog.Chain, the
// replicated audit chain's instance among its logs (engine.WithMVCCLogs):
// unlike hub and lr, nothing outside the engine
// needs to share this instance, so one is constructed here rather than
// threaded in from the caller. It is attached unconditionally for the same
// reason the raft composition in cmd/qrdbd/start.go attaches one
// unconditionally to every mvcc/pebble state machine: a standalone node is a
// single replica, so there is no sibling to diverge from, but the opcode
// handler itself has no notion of "standalone" and would otherwise refuse
// every protocol.OpAuditAppend this composition root receives with
// *statemachine.ServiceNotConfiguredError.
func NewLocalEngine(_ database.BackendType, stg storage.Storage, hub *watch.Hub, lr *lease.Lessor) (backend.SMAdapter, error) {
	mvccOpts := []engine.MVCCOption{engine.WithMVCCLogs(vlog.NewChain())}
	if lr != nil {
		mvccOpts = append(mvccOpts, engine.WithMVCCLessor(lr))
	}
	if hub != nil {
		mvccOpts = append(mvccOpts, engine.WithMVCCWatchHub(hub))
	}

	// Time series rides the same storage.Storage the engine itself is built
	// over, on every backend -- not only pebble -- so its writes land in the
	// same apply batch as everything else the entry does.
	if tsStorage, err := timeseries.New(stg); err == nil {
		mvccOpts = append(mvccOpts, engine.WithMVCCTimeSeries(tsStorage))
	}

	eng, err := engine.NewMVCCEngine(stg, mvccOpts...)
	if err != nil {
		return nil, &LocalEngineError{Err: err}
	}
	return eng, nil
}

// StartLocalLeaseExpiry starts the lease-expiry sweeper of a raft-free
// composition. The sweeper also stops when ctx is cancelled.
//
// A standalone node is the only replica of its data, so it is always the one
// that sweeps: the leader gate RunExpiry consults in raft mode is constant
// here. The revoke still goes through leaseSvc -- the same apply path a raft
// leader's revoke takes -- so an expired lease deletes its keys, removes its
// durable records and notifies watchers exactly as in raft mode. Without the
// sweeper a lease's Done channel closes on time but nothing deletes the keys
// bound to it, which leaves a dead holder's lock held for good.
//
// The returned stop function cancels the sweeper and WAITS for it to exit.
// A composer calls it before closing the backend the sweeper revokes
// through: cancelling alone would leave a revoke in flight against a backend
// that is closing. It is safe to call more than once, and the sweeper also
// stops when ctx is cancelled.
//
// It starts nothing, and returns a no-op stop, when lr or leaseSvc is nil (a
// composition without leases).
func StartLocalLeaseExpiry(ctx context.Context, lr *lease.Lessor, leaseSvc service.LeaseServicer, logger *slog.Logger) (stop func()) {
	if lr == nil || leaseSvc == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		lr.RunExpiry(ctx, lease.DefaultExpiryInterval, alwaysSweeps, leaseSvc.Revoke, logger)
	}()
	return func() {
		cancel()
		<-done
	}
}

// alwaysSweeps is the leader gate of a node that is the only replica.
func alwaysSweeps() bool { return true }
